package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func timerWorkerCase(mode string) bool {
	return mode == "timer-worker" || mode == "timer-before" || mode == "timer-inflight"
}

func waitTimerFile(ctx context.Context, path string) error {
	for {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// Both workers use the same logical effect key. The append and exclusive
// create expose the difference between invocation count and deduplication.
func recordTimerEffect(ctx context.Context, dir, owner, mode string) (string, error) {
	info := activity.GetInfo(ctx)
	key := info.WorkflowExecution.RunID + "-timer"
	line := fmt.Sprintf("%s attempt=%d", owner, info.Attempt)
	if mode == "timer-inflight" && owner == "v1" {
		if err := os.WriteFile(filepath.Join(dir, "entered"), []byte(line), 0600); err != nil {
			return "", err
		}
		if err := waitTimerFile(ctx, filepath.Join(dir, "release")); err != nil {
			return "", err
		}
	}
	if err := recordWorkerEffect(dir, key, line); err != nil {
		return "", err
	}
	fmt.Printf("timer effect key=%s %s pid=%d\n", key, line, os.Getpid())
	if mode == "timer-worker" && owner == "v2" && info.Attempt == 1 {
		return "", errors.New("retry after effect")
	}
	return line, nil
}

func recordWorkerEffect(dir, key, line string) error {
	log, err := os.OpenFile(filepath.Join(dir, "calls"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(log, line)
	closeErr := errors.Join(log.Sync(), log.Close())
	if err != nil || closeErr != nil {
		return errors.Join(err, closeErr)
	}
	// Publish the complete value atomically, even if a worker exits after linking.
	claim, err := os.CreateTemp(dir, "claim-")
	if err != nil {
		return err
	}
	defer os.Remove(claim.Name())
	_, err = fmt.Fprintln(claim, line)
	if err := errors.Join(err, claim.Sync(), claim.Close()); err != nil {
		return err
	}
	if err := os.Link(claim.Name(), filepath.Join(dir, key)); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := errors.Join(parent.Sync(), parent.Close()); err != nil {
		return err
	}
	return nil
}

func timerWorkerWorkflow(dir, owner, mode string) func(workflow.Context) (string, error) {
	attempts := int32(1)
	if mode == "timer-worker" {
		attempts = 2
	}
	return func(ctx workflow.Context) (string, error) {
		if err := workflow.Sleep(ctx, 5*time.Second); err != nil {
			return "", err
		}
		ctx = workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{
			ScheduleToCloseTimeout: 15 * time.Second,
			RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 100 * time.Millisecond, MaximumAttempts: attempts},
		})
		var result string
		err := workflow.ExecuteLocalActivity(ctx, recordTimerEffect, dir, owner, mode).Get(ctx, &result)
		return result, err
	}
}

func runTimerEffectWorker(args []string) error {
	mode := os.Getenv("SNAPSHOT_TOKEN_CASE")
	if len(args) != 4 || !timerWorkerCase(mode) || os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		return fmt.Errorf("requires isolated timer worker fixture")
	}
	dir, owner, name, queue := args[0], args[1], args[2], args[3]
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	options := client.Options{HostPort: "127.0.0.1:8233", Namespace: name}
	if owner == "v1" {
		options.HostPort = "127.0.0.1:7233"
		observe := func(call context.Context, method string, request, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			if done, ok := request.(*wf.RespondWorkflowTaskCompletedRequest); ok {
				for _, cmd := range done.Commands {
					if cmd.CommandType != enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION {
						continue
					}
					data, err := proto.Marshal(done)
					if err != nil {
						return err
					}
					if err := os.WriteFile(filepath.Join(dir, "completion"), data, 0600); err != nil {
						return err
					}
					if err := waitTimerFile(call, filepath.Join(dir, "release")); err != nil {
						return err
					}
					err = invoke(metadata.AppendToOutgoingContext(call, "xdc-redirection", "false"), method, request, reply, cc, opts...)
					if writeErr := os.WriteFile(filepath.Join(dir, "status"), []byte(status.Code(err).String()), 0600); writeErr != nil {
						return writeErr
					}
					return err
				}
			}
			return invoke(call, method, request, reply, cc, opts...)
		}
		options.ConnectionOptions.DialOptions = []grpc.DialOption{grpc.WithChainUnaryInterceptor(observe)}
	}
	c, err := client.DialContext(ctx, options)
	if err != nil {
		return err
	}
	defer c.Close()
	w := worker.New(c, queue, worker.Options{Identity: "timer-" + owner, LocalActivityWorkerOnly: true})
	w.RegisterWorkflowWithOptions(timerWorkerWorkflow(dir, owner, mode), workflow.RegisterOptions{Name: "TimerWorkerRace"})
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	return waitTimerFile(ctx, filepath.Join(dir, owner+"-stop"))
}

func timerWorkerRace(ctx context.Context, active, standby *restoreCluster, clients []hs.HistoryServiceClient, name, ns string) error {
	dir, err := os.MkdirTemp("", "timer-effects-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(ns, "timer-worker-")
	req.WorkflowType.Name = "TimerWorkerRace"
	mode := os.Getenv("SNAPSHOT_TOKEN_CASE")
	ctx, cancel := context.WithTimeout(ctx, 100*time.Second)
	defer cancel()
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	launch := func(owner string) (*exec.Cmd, error) {
		cmd := exec.CommandContext(ctx, exe, "timer-effect-worker", dir, owner, name, req.TaskQueue.Name)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			return nil, err
		}
		fmt.Printf("timer worker %s pid=%d\n", owner, cmd.Process.Pid)
		return cmd, nil
	}
	stop := func(cmd *exec.Cmd, owner string) error {
		if err := os.WriteFile(filepath.Join(dir, owner+"-stop"), nil, 0600); err != nil {
			return err
		}
		return cmd.Wait()
	}
	probe := smokeStartRequest(name)
	probe.WorkflowId = shardOnePrefixed(ns, "timer-undispatched-")
	untouched, err := active.workflow.StartWorkflowExecution(ctx, probe)
	if err != nil {
		return err
	}
	start, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: start.RunId}
	stream := &adminRound{ctx: ctx, workflow: req.WorkflowId, forward: run.RunId, version: 2, timerClose: 11, ready: make(chan struct{}), done: make(chan error, 1)}
	stream.tip.Store(5)
	select {
	case standby.adminRounds <- stream:
	case <-time.After(30 * time.Second):
		return fmt.Errorf("missing timer worker stream")
	}
	select {
	case <-stream.ready:
	case <-time.After(30 * time.Second):
		return fmt.Errorf("timer worker stream not ready")
	}
	old, err := launch("v1")
	if err != nil {
		return err
	}
	barrier := "completion"
	if mode == "timer-inflight" {
		barrier = "entered"
	}
	if err := waitTimerFile(ctx, filepath.Join(dir, barrier)); err != nil {
		return fmt.Errorf("old callback barrier: %w", err)
	}
	h, err := fullLocalHistory(ctx, active.workflow, name, run)
	if err != nil || len(h.GetEvents()) != 8 || h.Events[5].GetTimerFiredEventAttributes().GetStartedEventId() != 5 || h.Events[7].GetWorkflowTaskStartedEventAttributes().GetIdentity() != "timer-v1" {
		return fmt.Errorf("timer worker old history: %v %v", h, err)
	}
	for _, batch := range [][]*history.HistoryEvent{h.Events[:2], h.Events[2:3], h.Events[3:5]} {
		if err := deliverOwnerBatch(ctx, clients[1], ns, run, batch, nil); err != nil {
			return err
		}
	}
	if err := promoteValidity(ctx, active, standby, clients, name, ns, req.WorkflowId); err != nil {
		return err
	}
	if mode == "timer-inflight" {
		if _, err := os.Stat(filepath.Join(dir, "calls")); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("effect preceded demotion: %v", err)
		}
	}
	fmt.Printf("demotion confirmed old worker barrier=%s\n", barrier)
	if err := os.WriteFile(filepath.Join(dir, "release"), nil, 0600); err != nil {
		return err
	}
	if err := waitTimerFile(ctx, filepath.Join(dir, "status")); err != nil {
		return err
	}
	if err := stop(old, "v1"); err != nil {
		return err
	}
	code, err := os.ReadFile(filepath.Join(dir, "status"))
	if err != nil || string(code) != codes.FailedPrecondition.String() {
		return fmt.Errorf("former SDK worker completion: %s %v", code, err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "completion"))
	stale := &wf.RespondWorkflowTaskCompletedRequest{}
	if err != nil || proto.Unmarshal(data, stale) != nil {
		return fmt.Errorf("invalid former completion: %v", err)
	}
	if _, err := clients[0].RespondWorkflowTaskCompleted(ctx, &hs.RespondWorkflowTaskCompletedRequest{NamespaceId: ns, CompleteRequest: stale}); status.Code(err) != codes.FailedPrecondition {
		return fmt.Errorf("former worker retry: %v", err)
	}
	unstarted := &common.WorkflowExecution{WorkflowId: probe.WorkflowId, RunId: untouched.RunId}
	_, err = clients[0].RecordWorkflowTaskStarted(ctx, &hs.RecordWorkflowTaskStartedRequest{
		NamespaceId: ns, WorkflowExecution: unstarted, ScheduledEventId: 2, RequestId: uuid.NewString(),
		PollRequest: &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: probe.TaskQueue, Identity: "demoted-probe"},
	})
	if status.Code(err) != codes.FailedPrecondition {
		return fmt.Errorf("demoted fresh start: %v", err)
	}
	original, err := fullLocalHistory(ctx, active.workflow, name, unstarted)
	if err != nil || len(original.GetEvents()) != 2 {
		return fmt.Errorf("demoted probe mutated: %v %v", original, err)
	}
	fmt.Println("demoted fresh start rejected, no additional task start")
	claimPath := filepath.Join(dir, run.RunId+"-timer")
	before, err := os.Stat(claimPath)
	if err != nil {
		return err
	}
	next, err := launch("v2")
	if err != nil {
		return err
	}
	var winner *history.History
	if err := awaitRestoreFor(ctx, 45*time.Second, "automatic timer worker convergence", func(call context.Context) error {
		winner, err = fullLocalHistory(call, standby.workflow, name, run)
		if err != nil || len(winner.GetEvents()) != 11 || stream.tip.Load() != 11 || stream.last.Load() <= 0 || stream.ack.Load() <= stream.last.Load() {
			return fmt.Errorf("worker history=%v stream=%d ack=%d: %v", winner, stream.tip.Load(), stream.ack.Load(), err)
		}
		got, err := fullLocalHistory(call, active.workflow, name, run)
		if err != nil || !proto.Equal(got, winner) {
			return fmt.Errorf("former worker history: %v %v", got, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := stop(next, "v2"); err != nil {
		return err
	}
	after, err := os.Stat(claimPath)
	if err != nil || !os.SameFile(before, after) {
		return fmt.Errorf("keyed effect replaced: %v", err)
	}
	want := "v2 attempt=1"
	ledger := "v1 attempt=1\nv2 attempt=1\n"
	if mode == "timer-worker" {
		want = "v2 attempt=2"
		ledger += "v2 attempt=2\n"
	}
	events := winner.Events
	var result string
	if !proto.Equal(&history.History{Events: events[:5]}, &history.History{Events: h.Events[:5]}) ||
		!proto.Equal(events[5].GetTimerFiredEventAttributes(), h.Events[5].GetTimerFiredEventAttributes()) ||
		events[7].GetWorkflowTaskStartedEventAttributes().GetIdentity() != "timer-v2" ||
		events[9].GetMarkerRecordedEventAttributes().GetMarkerName() != "LocalActivity" ||
		converter.GetDefaultDataConverter().FromPayloads(events[10].GetWorkflowExecutionCompletedEventAttributes().GetResult(), &result) != nil || result != want {
		return fmt.Errorf("winning worker history: %v", winner)
	}
	replay := worker.NewWorkflowReplayer()
	replay.RegisterWorkflowWithOptions(timerWorkerWorkflow(dir, "replay", mode), workflow.RegisterOptions{Name: req.WorkflowType.Name})
	if err := replay.ReplayWorkflowHistory(nil, winner); err != nil {
		return err
	}
	calls, err := os.ReadFile(filepath.Join(dir, "calls"))
	if err != nil || string(calls) != ledger {
		return fmt.Errorf("unexpected worker calls %q: %v", calls, err)
	}
	claim, err := os.ReadFile(filepath.Join(dir, run.RunId+"-timer"))
	if err != nil || string(claim) != "v1 attempt=1\n" {
		return fmt.Errorf("unexpected keyed effect %q: %v", claim, err)
	}
	fmt.Printf("verified one winning timer, one durable keyed effect, no replay callback and calls=%q\n", calls)
	return nil
}
