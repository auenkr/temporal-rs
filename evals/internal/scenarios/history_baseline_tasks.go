package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/adminservice/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Keep the task probes on one isolated queue within the original listener proof.
func baselineWorkflowTasks(ctx context.Context, env *Env, ns string, history h.HistoryServiceClient) error {
	id := "direct-tasks-" + uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowTaskTimeout: time.Minute, WorkflowRunTimeout: 5 * time.Minute}, waitWorkflow)
	if err != nil {
		return err
	}
	execution := &commonpb.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()}
	pending, err := readRepair(ctx, ns, run)
	if err != nil || pending.next != 3 || pending.info.WorkflowTaskScheduledEventId != 2 || pending.info.WorkflowTaskStartedEventId != 0 {
		return fmt.Errorf("pending first task: %v", err)
	}
	unchanged := func(before repairRow) error {
		after, err := readRepair(ctx, ns, run)
		if err != nil || before.version != after.version || before.next != after.next || !proto.Equal(before.info, after.info) {
			return fmt.Errorf("unexpected execution write %d -> %d: %v", before.version, after.version, err)
		}
		return nil
	}
	stamp := pending.info.WorkflowTaskStamp
	for _, test := range []struct {
		event int64
		stamp int32
		valid bool
	}{{2, stamp, true}, {2, stamp + 1, false}, {4, stamp, false}} {
		valid, err := history.IsWorkflowTaskValid(ctx, &h.IsWorkflowTaskValidRequest{NamespaceId: ns, Execution: execution, ScheduledEventId: test.event, Stamp: test.stamp})
		if err != nil || valid == nil || valid.IsValid != test.valid {
			return fmt.Errorf("validity %+v got %v: %v", test, valid, err)
		}
	}
	verified, err := history.VerifyFirstWorkflowTaskScheduled(ctx, &h.VerifyFirstWorkflowTaskScheduledRequest{NamespaceId: ns, WorkflowExecution: execution})
	if err != nil || !proto.Equal(verified, &h.VerifyFirstWorkflowTaskScheduledResponse{}) {
		return fmt.Errorf("verify first task %v: %v", verified, err)
	}
	schedule := func(first bool) error {
		response, err := history.ScheduleWorkflowTask(ctx, &h.ScheduleWorkflowTaskRequest{NamespaceId: ns, WorkflowExecution: execution, IsFirstWorkflowTask: first})
		if err != nil || !proto.Equal(response, &h.ScheduleWorkflowTaskResponse{}) {
			return fmt.Errorf("schedule first=%t %v: %v", first, response, err)
		}
		return nil
	}
	if err := schedule(true); err != nil {
		return err
	}
	if err := unchanged(pending); err != nil {
		return err
	}
	refreshed, err := history.RefreshWorkflowTasks(ctx, &h.RefreshWorkflowTasksRequest{NamespaceId: ns, Request: &adminservice.RefreshWorkflowTasksRequest{NamespaceId: ns, Execution: execution}})
	if err != nil || !proto.Equal(refreshed, &h.RefreshWorkflowTasksResponse{}) {
		return fmt.Errorf("refresh %v: %v", refreshed, err)
	}
	after, err := readRepair(ctx, ns, run)
	if err != nil || after.version != pending.version+1 || after.next != 3 || after.info.WorkflowTaskScheduledEventId != 2 || after.info.WorkflowTaskStartedEventId != 0 || !proto.Equal(after.info.VersionHistories, pending.info.VersionHistories) {
		return fmt.Errorf("refreshed pending task version %d -> %d: %v", pending.version, after.version, err)
	}
	task, err := env.pollWorkflow(ctx, id)
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), execution) || task.GetStartedEventId() != 3 || task.GetAttempt() != 1 {
		return fmt.Errorf("first delivery %v: %v", task, err)
	}
	sticky := &tq.TaskQueue{Name: id + "-sticky", NormalName: id, Kind: enumspb.TASK_QUEUE_KIND_STICKY}
	timeout := durationpb.New(30 * time.Second)
	_, err = env.Client.WorkflowService().RespondWorkflowTaskCompleted(ctx, &ws.RespondWorkflowTaskCompletedRequest{Namespace: env.Namespace, Identity: "transfer-eval", TaskToken: task.TaskToken, StickyAttributes: &tq.StickyExecutionAttributes{WorkerTaskQueue: sticky, ScheduleToStartTimeout: timeout}})
	if err != nil {
		return err
	}
	idle, err := readRepair(ctx, ns, run)
	if err != nil || idle.next != 5 || idle.info.WorkflowTaskScheduledEventId != 0 || idle.info.StickyTaskQueue != sticky.Name || !proto.Equal(idle.info.StickyScheduleToStartTimeout, timeout) {
		return fmt.Errorf("missing stored sticky binding: %v", err)
	}
	for _, reset := range []bool{false, true} {
		if reset {
			response, err := history.ResetStickyTaskQueue(ctx, &h.ResetStickyTaskQueueRequest{NamespaceId: ns, Execution: execution})
			if err != nil || !proto.Equal(response, &h.ResetStickyTaskQueueResponse{}) {
				return fmt.Errorf("reset sticky %v: %v", response, err)
			}
		}
		state, err := history.GetMutableState(ctx, &h.GetMutableStateRequest{NamespaceId: ns, Execution: execution})
		if err != nil || state.GetNextEventId() != 5 || state.GetIsStickyTaskQueueEnabled() == reset || state.GetTaskQueue().GetName() != id {
			return fmt.Errorf("sticky state reset=%t %v: %v", reset, state, err)
		}
		if reset && (state.GetStickyTaskQueue().GetName() != "" || state.StickyTaskQueueScheduleToStartTimeout != nil) {
			return fmt.Errorf("sticky binding retained")
		}
		if !reset && (!proto.Equal(state.StickyTaskQueue, sticky) || !proto.Equal(state.StickyTaskQueueScheduleToStartTimeout, timeout)) {
			return fmt.Errorf("unexpected sticky binding")
		}
	}
	if err := unchanged(idle); err != nil {
		return err
	}
	if err := schedule(false); err != nil {
		return err
	}
	second, err := readRepair(ctx, ns, run)
	if err != nil || second.version != idle.version+1 || second.next != 6 || second.info.WorkflowTaskScheduledEventId != 5 {
		return fmt.Errorf("second task next=%d version=%d: %v", second.next, second.version, err)
	}
	probe := resetWorkflow{env: env, namespaceID: ns, id: id, queue: id}
	if err := probe.completeTask(ctx, run.GetRunID(), true); err != nil {
		return err
	}
	_, err = history.IsWorkflowTaskValid(ctx, &h.IsWorkflowTaskValidRequest{NamespaceId: ns, Execution: execution, ScheduledEventId: 5, Stamp: second.info.WorkflowTaskStamp})
	if status.Code(err) != codes.NotFound || status.Convert(err).Message() != "workflow execution already completed" {
		return fmt.Errorf("closed validity: %v", err)
	}
	return nil
}
