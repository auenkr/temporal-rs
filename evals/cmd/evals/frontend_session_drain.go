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
	"google.golang.org/protobuf/types/known/emptypb"
)

// Follow the public protocol in pinned Go tests/multi_session_test.go.
// Only observe Matching and mutable state directly. All mutations use Frontend.
func populatedSessionDrain(ctx context.Context, ns string, api, peer wf.WorkflowServiceClient) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	dial := func(addr string) (*grpc.ClientConn, error) {
		return grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	}
	mc, err := dial("127.0.0.1:7235")
	if err != nil {
		return err
	}
	defer mc.Close()
	ac, err := dial("127.0.0.1:7233")
	if err != nil {
		return err
	}
	defer ac.Close()
	desc, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
	if err != nil {
		return err
	}
	start := smokeStartRequest(ns)
	normal := start.TaskQueue
	started, err := api.StartWorkflowExecution(ctx, start)
	if err != nil {
		return err
	}
	ex := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: started.RunId}
	opts := &session.WorkerSessionOptions{Admission: &session.WorkerSessionOptions_MultiSession{MultiSession: &session.MultiSessionOptions{}}}
	sticky := func(key string) *tq.TaskQueue {
		return &tq.TaskQueue{Name: key, Kind: enums.TASK_QUEUE_KIND_STICKY, NormalName: normal.Name}
	}
	workflowPoll := func(call context.Context, key string, queue *tq.TaskQueue) (*wf.PollWorkflowTaskQueueResponse, error) {
		r := &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: "worker-" + key, WorkerInstanceKey: key, SessionOptions: opts}
		if key == "" {
			r.SessionOptions = nil
		}
		return peer.PollWorkflowTaskQueue(call, r)
	}
	activityPoll := func(call context.Context, key string) (*wf.PollActivityTaskQueueResponse, error) {
		return peer.PollActivityTaskQueue(call, &wf.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: sticky(key), Identity: "worker-" + key, WorkerInstanceKey: key, SessionOptions: opts})
	}
	// A short empty poll records the live sticky poller for Matching's ten-second window.
	register := func(key string, kind enums.TaskQueueType) error {
		call, stop := context.WithTimeout(ctx, 3*time.Second)
		defer stop()
		var token []byte
		var err error
		if kind == enums.TASK_QUEUE_TYPE_ACTIVITY {
			r, e := activityPoll(call, key)
			token, err = r.GetTaskToken(), e
		} else {
			r, e := workflowPoll(call, key, sticky(key))
			token, err = r.GetTaskToken(), e
		}
		if len(token) > 0 || err != nil && status.Code(err) != codes.DeadlineExceeded {
			return fmt.Errorf("register %v key=%s token=%d: %v", kind, key, len(token), err)
		}
		return nil
	}
	bind := func(key string, commands ...*cmd.Command) error {
		call, stop := context.WithTimeout(ctx, 25*time.Second)
		defer stop()
		task, err := workflowPoll(call, key, normal)
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), ex) || len(task.GetTaskToken()) == 0 {
			return fmt.Errorf("normal workflow pickup key=%q execution=%v: %v", key, task.GetWorkflowExecution(), err)
		}
		req := &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: task.TaskToken, Identity: "worker-" + key, Commands: commands}
		if key != "" {
			req.StickyAttributes = &tq.StickyExecutionAttributes{WorkerTaskQueue: sticky(key), ScheduleToStartTimeout: durationpb.New(time.Second)}
		}
		_, err = api.RespondWorkflowTaskCompleted(ctx, req)
		return err
	}
	drain := func(key string, kind enums.TaskQueueType) error {
		req := &matching.DescribeTaskQueuePartitionRequest{
			NamespaceId: desc.GetNamespaceInfo().GetId(), OnlyIfLoaded: true, ReportStats: true,
			TaskQueuePartition: &serverqueue.TaskQueuePartition{TaskQueue: normal.Name, TaskQueueType: kind, PartitionId: &serverqueue.TaskQueuePartition_StickyName{StickyName: key}},
			Versions:           &tq.TaskQueueVersionSelection{Unversioned: true},
		}
		if err := awaitRestoreFor(ctx, 15*time.Second, "Populated sticky "+kind.String(), func(call context.Context) error {
			r, err := matching.NewMatchingServiceClient(mc).DescribeTaskQueuePartition(call, req)
			n := r.GetVersionsInfoInternal()[""].GetPhysicalTaskQueueInfo().GetTaskQueueStats().GetApproximateBacklogCount()
			if err != nil || n != 1 {
				return fmt.Errorf("sticky %v backlog=%d: %v", kind, n, err)
			}
			return nil
		}); err != nil {
			return err
		}
		beat := &workerpb.WorkerHeartbeat{WorkerInstanceKey: key, TaskQueue: normal.Name, Status: enums.WORKER_STATUS_RUNNING, SessionOptions: opts}
		if _, err := api.RecordWorkerHeartbeat(ctx, &wf.RecordWorkerHeartbeatRequest{Namespace: ns, Identity: "worker-" + key, WorkerHeartbeat: []*workerpb.WorkerHeartbeat{beat}}); err != nil {
			return err
		}
		lookup := &wf.DescribeWorkerRequest{Namespace: ns, WorkerInstanceKey: key}
		if _, err := peer.DescribeWorker(ctx, lookup); err != nil {
			return err
		}
		beat.Status = enums.WORKER_STATUS_SHUTDOWN
		if err := shutdownOK(ctx, api, &wf.ShutdownWorkerRequest{
			Namespace: ns, Identity: "worker-" + key, WorkerInstanceKey: key, TaskQueue: normal.Name, StickyTaskQueue: key, WorkerHeartbeat: beat,
		}); err != nil {
			return err
		}
		if _, err := peer.DescribeWorker(ctx, lookup); status.Code(err) != codes.NotFound {
			return fmt.Errorf("heartbeat still present: %v", err)
		}
		return awaitRestoreFor(ctx, 25*time.Second, "Drained sticky "+kind.String(), func(call context.Context) error {
			r, err := admin.NewAdminServiceClient(ac).DescribeMutableState(call, &admin.DescribeMutableStateRequest{Namespace: ns, Execution: ex, SkipForceReload: true})
			info := r.GetDatabaseMutableState().GetExecutionInfo()
			if err != nil || info == nil || info.GetSessionState() != nil || info.GetStickyTaskQueue() != "" {
				return fmt.Errorf("still bound to %q: %v", info.GetStickyTaskQueue(), err)
			}
			return nil
		})
	}
	a, b := uuid.NewString(), uuid.NewString()
	if err := register(a, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	schedule := &cmd.ScheduleActivityTaskCommandAttributes{
		ActivityId: "bound", ActivityType: &common.ActivityType{Name: "Bound"}, TaskQueue: normal,
		StartToCloseTimeout: durationpb.New(time.Minute), ScheduleToCloseTimeout: durationpb.New(2 * time.Minute),
		SessionOptions: &session.ActivitySessionOptions{Placement: &session.ActivitySessionOptions_WorkflowSession{WorkflowSession: &emptypb.Empty{}}},
	}
	if err := bind(a, &cmd.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: schedule}}); err != nil {
		return err
	}
	if err := drain(a, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	if err := register(b, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	if err := bind(b); err != nil {
		return err
	}
	call, done := context.WithTimeout(ctx, 25*time.Second)
	task, err := activityPoll(call, b)
	done()
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), ex) || task.GetActivityId() != "bound" || task.GetAttempt() != 1 {
		return fmt.Errorf("rebound activity %v attempt=%d: %v", task.GetActivityId(), task.GetAttempt(), err)
	}
	if err := register(b, enums.TASK_QUEUE_TYPE_WORKFLOW); err != nil {
		return err
	}
	if _, err := api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: ns, Identity: "worker-" + b, TaskToken: task.TaskToken}); err != nil {
		return err
	}
	if err := drain(b, enums.TASK_QUEUE_TYPE_WORKFLOW); err != nil {
		return err
	}
	if err := bind("", &cmd.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}); err != nil {
		return err
	}
	h, err := fullLocalHistory(ctx, api, ns, ex)
	if err != nil {
		return err
	}
	other, err := fullLocalHistory(ctx, peer, ns, ex)
	if err != nil || !proto.Equal(h, other) {
		return fmt.Errorf("managed history mismatch: %v", err)
	}
	var bindings []string
	var schedules, starts, completions, closes int
	for _, event := range h.Events {
		if t := event.GetWorkflowTaskStartedEventAttributes(); t != nil {
			bindings = append(bindings, t.GetSessionInfo().GetWorkerQueue())
		}
		if event.GetActivityTaskScheduledEventAttributes() != nil {
			schedules++
		}
		if event.GetActivityTaskStartedEventAttributes() != nil {
			starts++
		}
		if event.GetActivityTaskCompletedEventAttributes() != nil {
			completions++
		}
		if event.GetWorkflowExecutionCompletedEventAttributes() != nil {
			closes++
		}
	}
	if len(bindings) != 3 || bindings[0] != a || bindings[1] != b || bindings[2] != "" || schedules != 1 || starts != 1 || completions != 1 || closes != 1 {
		return fmt.Errorf("managed bindings=%v schedules=%d starts=%d completions=%d closes=%d", bindings, schedules, starts, completions, closes)
	}
	fmt.Printf("Managed drain verified run=%s activity=1 workflows=3\n", ex.RunId)
	return nil
}
