package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
)

func lossWorkflow(ctx workflow.Context) ([]string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second, ScheduleToCloseTimeout: time.Minute,
		RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	options := &workflow.SessionOptions{CreationTimeout: time.Minute, ExecutionTimeout: 3 * time.Minute, HeartbeatTimeout: 9 * time.Second}
	old, err := workflow.CreateSession(ctx, options)
	if err != nil {
		return nil, err
	}
	oldID := workflow.GetSessionInfo(old).SessionID
	for _, effect := range []string{"first", "second"} {
		if err := workflow.ExecuteActivity(old, "SessionEffect", effect).Get(old, nil); err != nil {
			return nil, err
		}
	}
	if err := workflow.Await(ctx, func() bool { return workflow.GetSessionInfo(old).SessionState == workflow.SessionStateFailed }); err != nil {
		return nil, err
	}
	if err := workflow.ExecuteActivity(old, "SessionEffect", "stale").Get(ctx, nil); !errors.Is(err, workflow.ErrSessionFailed) {
		return nil, fmt.Errorf("failed session accepted work: %v", err)
	}
	workflow.GetSignalChannel(ctx, "new-owner").Receive(ctx, nil)
	fresh, err := workflow.CreateSession(ctx, options)
	if err != nil {
		return nil, err
	}
	defer workflow.CompleteSession(fresh)
	if err := workflow.ExecuteActivity(fresh, "SessionEffect", "third").Get(fresh, nil); err != nil {
		return nil, err
	}
	return []string{oldID, workflow.GetSessionInfo(fresh).SessionID}, nil
}

func lossActivities(c client.Client, name, dir, owner string) worker.Worker {
	w := worker.New(c, name, worker.Options{DisableWorkflowWorker: true, EnableSessionWorker: true, DisableRegistrationAliasing: true})
	w.RegisterActivityWithOptions(func(ctx context.Context, effect string) error {
		info := activity.GetInfo(ctx)
		return recordWorkerEffect(dir, effect, fmt.Sprintf("%s %s %d %s", owner, effect, info.Attempt, info.TaskQueue))
	}, activity.RegisterOptions{Name: "SessionEffect"})
	return w
}

// Only this activity-only child can be stopped abruptly. The workflow worker
// and its sticky cache remain alive until the workflow finishes.
func sessionLossWorker(args []string) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("EVALS_SESSION_LOSS") != "true" || len(args) != 4 ||
		(args[0] != cluster.FrontendAddress && args[0] != signalRustAddress) || !strings.HasPrefix(args[1], "sws-") ||
		!strings.HasPrefix(args[2], "loss-") || filepath.Dir(args[3]) != os.Getenv("RUNNER_TEMP") || !strings.HasPrefix(filepath.Base(args[3]), "session-loss-") {
		return fmt.Errorf("expected isolated session worker")
	}
	c, err := client.Dial(client.Options{HostPort: args[0], Namespace: args[1], Identity: "old-" + args[2]})
	if err != nil {
		return err
	}
	defer c.Close()
	return lossActivities(c, args[2], args[3], "old").Run(worker.InterruptCh())
}

func sessionLossPair(ctx context.Context, ns, addr, target string, first, peer wf.WorkflowServiceClient, restart, swap func() error) error {
	if os.Getenv("EVALS_DRAIN_DEADLINES") == "true" {
		return drainDeadlines(ctx, ns, first, peer, restart, swap)
	}
	for _, stall := range []bool{false, true} {
		if err := lossCase(ctx, ns, addr, target, first, peer, stall); err != nil {
			return fmt.Errorf("session loss stall=%t: %w", stall, err)
		}
	}
	return replaceDuringDrain(ctx, ns, first, peer, restart, swap)
}

func lossCase(ctx context.Context, ns, addr, target string, first, peer wf.WorkflowServiceClient, stall bool) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	dir, err := os.MkdirTemp(os.Getenv("RUNNER_TEMP"), "session-loss-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	name := "loss-" + uuid.NewString()
	sdk, err := client.DialContext(ctx, client.Options{HostPort: addr, Namespace: ns, Identity: "workflow-" + name})
	if err != nil {
		return err
	}
	defer sdk.Close()
	w := worker.New(sdk, name, worker.Options{LocalActivityWorkerOnly: true, DisableRegistrationAliasing: true})
	w.RegisterWorkflowWithOptions(lossWorkflow, workflow.RegisterOptions{Name: "SessionLoss"})
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	bin, err := os.Executable()
	if err != nil {
		return err
	}
	child := exec.CommandContext(ctx, bin, "session-loss-worker", addr, ns, name, dir)
	child.Stdout, child.Stderr = os.Stdout, os.Stderr
	if err := child.Start(); err != nil {
		return err
	}
	defer func() {
		if child.ProcessState == nil {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	}()
	reap := func() error {
		if err := child.Process.Kill(); err != nil {
			return err
		}
		err := child.Wait()
		if child.ProcessState == nil || child.ProcessState.Pid() != child.Process.Pid || child.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			return fmt.Errorf("unexpected activity worker exit: %v", err)
		}
		fmt.Printf("Session worker reaped stall=%t pid=%d\n", stall, child.Process.Pid)
		return nil
	}
	run, err := sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: name, WorkflowExecutionTimeout: 3 * time.Minute}, "SessionLoss")
	if err != nil {
		return err
	}
	ex := &common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	// Require two completed effects and a recorded heartbeat while still open.
	if err := awaitRestoreFor(ctx, 45*time.Second, "Session heartbeat observed", func(call context.Context) error {
		r, err := peer.DescribeWorkflowExecution(call, &wf.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: ex})
		a := r.GetPendingActivities()
		if err != nil || len(a) != 1 || a[0].GetActivityType().GetName() != "internalSessionCreationActivity" || a[0].GetLastHeartbeatTime() == nil {
			return fmt.Errorf("session pending %v: %v", a, err)
		}
		_, err = os.Stat(filepath.Join(dir, "second"))
		return err
	}); err != nil {
		return err
	}
	if stall {
		if err := child.Process.Signal(syscall.SIGSTOP); err != nil {
			return err
		}
	} else if err := reap(); err != nil {
		return err
	}
	if err := awaitRestoreFor(ctx, 30*time.Second, "Session heartbeat expired", func(call context.Context) error {
		h, err := fullLocalHistory(call, peer, ns, ex)
		if err != nil {
			return err
		}
		for _, e := range h.Events {
			if e.GetActivityTaskTimedOutEventAttributes().GetFailure().GetTimeoutFailureInfo().GetTimeoutType() == enums.TIMEOUT_TYPE_HEARTBEAT {
				return nil
			}
		}
		return fmt.Errorf("missing heartbeat timeout events=%d", len(h.Events))
	}); err != nil {
		return err
	}
	if stall {
		if err := reap(); err != nil {
			return err
		}
	}
	next, err := client.DialContext(ctx, client.Options{HostPort: target, Namespace: ns, Identity: "new-" + name})
	if err != nil {
		return err
	}
	defer next.Close()
	replacement := lossActivities(next, name, dir, "new")
	if err := replacement.Start(); err != nil {
		return err
	}
	defer replacement.Stop()
	if err := next.SignalWorkflow(ctx, ex.WorkflowId, ex.RunId, "new-owner", true); err != nil {
		return err
	}
	var ids []string
	if err := run.Get(ctx, &ids); err != nil || len(ids) != 2 || ids[0] == "" || ids[1] == "" || ids[0] == ids[1] {
		return fmt.Errorf("replacement session %v: %v", ids, err)
	}
	log, err := os.ReadFile(filepath.Join(dir, "calls"))
	lines := strings.Split(strings.TrimSpace(string(log)), "\n")
	if err != nil || len(lines) != 3 {
		return fmt.Errorf("session calls %q: %v", log, err)
	}
	var queues []string
	for i, effect := range []string{"first", "second", "third"} {
		data, err := os.ReadFile(filepath.Join(dir, effect))
		fields := strings.Fields(lines[i])
		if err != nil || string(data) != lines[i]+"\n" || len(fields) != 4 || fields[1] != effect || fields[2] != "1" || fields[0] != []string{"old", "old", "new"}[i] {
			return fmt.Errorf("unexpected effect %s: %q %v", effect, data, err)
		}
		queues = append(queues, fields[3])
	}
	if queues[0] == name || queues[0] != queues[1] || queues[2] == name || queues[2] == queues[0] {
		return fmt.Errorf("session affinity %v", queues)
	}
	h, err := fullLocalHistory(ctx, first, ns, ex)
	if err != nil {
		return err
	}
	other, err := fullLocalHistory(ctx, peer, ns, ex)
	if err != nil || !proto.Equal(h, other) {
		return fmt.Errorf("session history mismatch: %v", err)
	}
	var creation, expired, completed int
	effects := map[int64]bool{}
	for _, e := range h.Events {
		a := e.GetActivityTaskScheduledEventAttributes()
		switch a.GetActivityType().GetName() {
		case "internalSessionCreationActivity":
			creation++
		case "SessionEffect":
			if len(effects) >= 3 || a.TaskQueue.Name != queues[len(effects)] {
				return fmt.Errorf("unexpected schedule %v", e)
			}
			effects[e.EventId] = true
		}
		if t := e.GetActivityTaskTimedOutEventAttributes(); t != nil {
			expired++
		}
		if c := e.GetActivityTaskCompletedEventAttributes(); c != nil && effects[c.ScheduledEventId] {
			effects[c.ScheduledEventId] = false
			completed++
		}
	}
	if creation != 2 || expired != 1 || len(effects) != 3 || completed != 3 {
		return fmt.Errorf("creation=%d expired=%d effects=%v completed=%d", creation, expired, effects, completed)
	}
	fmt.Printf("Session loss verified stall=%t run=%s effects=3 timeouts=1\n", stall, ex.RunId)
	return nil
}
