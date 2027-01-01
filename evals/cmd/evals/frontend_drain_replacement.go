package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	session "go.temporal.io/api/session/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	workerpb "go.temporal.io/api/worker/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	serverqueue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// One queue holds one signaled task for each run. The disposable 1/s limit
// lets us observe partial progress before stopping each service.
func replaceDuringDrain(ctx context.Context, ns string, first, peer wf.WorkflowServiceClient, restart, swap func() error) error {
	const count = 16
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	ac, err := grpc.NewClient("passthrough:///127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer ac.Close()
	g := new(drainGroup)
	if err := g.prepare(ctx, ns, first, peer, count, 4*time.Minute); err != nil {
		return err
	}
	key, runs, req := g.key, g.runs, g.req
	bound := func(call context.Context) (int, error) {
		n := 0
		for _, ex := range runs {
			res, err := admin.NewAdminServiceClient(ac).DescribeMutableState(call, &admin.DescribeMutableStateRequest{Namespace: ns, Execution: ex, SkipForceReload: true})
			info := res.GetDatabaseMutableState().GetExecutionInfo()
			if err != nil || info == nil {
				return 0, fmt.Errorf("read session binding: %v", err)
			}
			if info.GetSessionState() != nil {
				if info.GetStickyTaskQueue() != key {
					return 0, fmt.Errorf("foreign session owner %q", info.GetStickyTaskQueue())
				}
				n++
			}
		}
		return n, nil
	}
	if err := shutdownOK(ctx, first, req); err != nil {
		return err
	}
	var before int
	if err := awaitRestoreFor(ctx, 10*time.Second, "Active drain partial", func(call context.Context) error {
		var err error
		before, err = bound(call)
		if err != nil || before == 0 || before == count {
			return fmt.Errorf("bound before restart=%d: %v", before, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := restart(); err != nil {
		return err
	}
	mid, err := bound(ctx)
	if err != nil || mid <= 0 || mid > before {
		return fmt.Errorf("drain after frontend restart %d -> %d: %v", before, mid, err)
	}
	if err := swap(); err != nil {
		return err
	}
	after, err := bound(ctx)
	if err != nil || after <= 0 || after > mid {
		return fmt.Errorf("drain after matching replacement %d -> %d: %v", mid, after, err)
	}
	// Observe whether the replacement advances independently before replay.
	select {
	case <-time.After(3 * time.Second):
	case <-ctx.Done():
		return ctx.Err()
	}
	left, err := bound(ctx)
	if err != nil || left > after {
		return fmt.Errorf("drain remaining=%d: %v", left, err)
	}
	fmt.Printf("Active drain bound before=%d mid=%d after=%d before_replay=%d\n", before, mid, after, left)
	if err := shutdownOK(ctx, peer, req); err != nil {
		return err
	}
	if err := awaitRestoreFor(ctx, 50*time.Second, "Active drain released", func(call context.Context) error {
		n, err := bound(call)
		if err != nil || n != 0 {
			return fmt.Errorf("still bound=%d: %v", n, err)
		}
		return nil
	}); err != nil {
		return err
	}
	return g.finish(ctx, ns, first, peer)
}

type drainGroup struct {
	key      string
	identity string
	q        *tq.TaskQueue
	runs     map[string]*common.WorkflowExecution
	req      *wf.ShutdownWorkerRequest
}

func (g *drainGroup) prepare(ctx context.Context, ns string, first, peer wf.WorkflowServiceClient, count int, lifetime time.Duration) error {
	mc, err := grpc.NewClient("passthrough:///127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer mc.Close()
	desc, err := first.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
	if err != nil {
		return err
	}
	key := uuid.NewString()
	if g.identity == "" {
		g.identity = key
	}
	q := &tq.TaskQueue{Name: "drain-" + key, Kind: enums.TASK_QUEUE_KIND_NORMAL}
	if g.q != nil {
		q.Name = g.q.Name
	}
	sticky := &tq.TaskQueue{Name: key, NormalName: q.Name, Kind: enums.TASK_QUEUE_KIND_STICKY}
	opts := &session.WorkerSessionOptions{Admission: &session.WorkerSessionOptions_MultiSession{MultiSession: &session.MultiSessionOptions{}}}
	poll := &wf.PollWorkflowTaskQueueRequest{Namespace: ns, Identity: g.identity, WorkerInstanceKey: key, TaskQueue: q, SessionOptions: opts}
	runs := map[string]*common.WorkflowExecution{}
	for range count {
		req := smokeStartRequest(ns)
		req.TaskQueue = q
		req.WorkflowExecutionTimeout = durationpb.New(lifetime)
		start, err := first.StartWorkflowExecution(ctx, req)
		if err != nil {
			return err
		}
		ex := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: start.RunId}
		r, err := peer.PollWorkflowTaskQueue(ctx, poll)
		if err != nil || !proto.Equal(r.GetWorkflowExecution(), ex) {
			return fmt.Errorf("initial poll %v: %v", r.GetWorkflowExecution(), err)
		}
		if _, err := first.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: ns, TaskToken: r.TaskToken, Identity: g.identity,
			StickyAttributes: &tq.StickyExecutionAttributes{WorkerTaskQueue: sticky, ScheduleToStartTimeout: durationpb.New(time.Second)},
		}); err != nil {
			return err
		}
		runs[start.RunId] = ex
	}
	call, stop := context.WithTimeout(ctx, 3*time.Second)
	poll.TaskQueue = sticky
	r, err := peer.PollWorkflowTaskQueue(call, poll)
	stop()
	if len(r.GetTaskToken()) > 0 || err != nil && status.Code(err) != codes.DeadlineExceeded {
		return fmt.Errorf("sticky registration: %v", err)
	}
	for _, ex := range runs {
		if _, err := first.SignalWorkflowExecution(ctx, &wf.SignalWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: ex, RequestId: uuid.NewString(), SignalName: "drain"}); err != nil {
			return err
		}
	}
	partition := &matching.DescribeTaskQueuePartitionRequest{
		NamespaceId: desc.GetNamespaceInfo().GetId(), OnlyIfLoaded: true, ReportStats: true,
		TaskQueuePartition: &serverqueue.TaskQueuePartition{TaskQueue: q.Name, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW, PartitionId: &serverqueue.TaskQueuePartition_StickyName{StickyName: key}},
		Versions:           &tq.TaskQueueVersionSelection{Unversioned: true},
	}
	if err := awaitRestoreFor(ctx, 20*time.Second, "Active drain backlog ready", func(call context.Context) error {
		view, err := matching.NewMatchingServiceClient(mc).DescribeTaskQueuePartition(call, partition)
		n := view.GetVersionsInfoInternal()[""].GetPhysicalTaskQueueInfo().GetTaskQueueStats().GetApproximateBacklogCount()
		if err != nil || n != int64(count) {
			return fmt.Errorf("sticky backlog=%d: %v", n, err)
		}
		return nil
	}); err != nil {
		return err
	}
	g.key, g.q, g.runs = key, q, runs
	g.req = &wf.ShutdownWorkerRequest{
		Namespace: ns, Identity: g.identity, WorkerInstanceKey: key, TaskQueue: q.Name, StickyTaskQueue: key,
		WorkerHeartbeat: &workerpb.WorkerHeartbeat{WorkerInstanceKey: key, TaskQueue: q.Name, Status: enums.WORKER_STATUS_SHUTDOWN, SessionOptions: opts},
	}
	return nil
}

func (g *drainGroup) finish(ctx context.Context, ns string, first, peer wf.WorkflowServiceClient) error {
	key, q, runs, count := g.key, g.q, g.runs, len(g.runs)
	finish := &cmd.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}
	for range count {
		call, stop := context.WithTimeout(ctx, 15*time.Second)
		task, err := peer.PollWorkflowTaskQueue(call, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: q, Identity: "fresh-" + key})
		stop()
		ex := runs[task.GetWorkflowExecution().GetRunId()]
		if err != nil || ex == nil || !proto.Equal(ex, task.GetWorkflowExecution()) {
			return fmt.Errorf("drained duplicate or missing run %v remaining=%d: %v", task.GetWorkflowExecution(), len(runs), err)
		}
		if _, err := first.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: task.TaskToken, Identity: "fresh-" + key, Commands: []*cmd.Command{finish}}); err != nil {
			return err
		}
		h, err := fullLocalHistory(ctx, first, ns, ex)
		if err != nil {
			return err
		}
		other, err := fullLocalHistory(ctx, peer, ns, ex)
		if err != nil || !proto.Equal(h, other) {
			return fmt.Errorf("drained history mismatch: %v", err)
		}
		var bindings []string
		var signals, completions, closes int
		for _, e := range h.Events {
			if t := e.GetWorkflowTaskStartedEventAttributes(); t != nil {
				bindings = append(bindings, t.GetSessionInfo().GetWorkerQueue())
			}
			if e.GetWorkflowExecutionSignaledEventAttributes() != nil {
				signals++
			}
			if e.GetWorkflowTaskCompletedEventAttributes() != nil {
				completions++
			}
			if e.GetWorkflowExecutionCompletedEventAttributes() != nil {
				closes++
			}
		}
		if len(bindings) != 2 || bindings[0] != key || bindings[1] != "" || signals != 1 || completions != 2 || closes != 1 {
			return fmt.Errorf("unexpected drain history bindings=%v signals=%d completions=%d closes=%d", bindings, signals, completions, closes)
		}
		delete(runs, ex.RunId)
	}
	fmt.Printf("Active drain verified runs=%d remaining=%d\n", count, len(runs))
	return nil
}
