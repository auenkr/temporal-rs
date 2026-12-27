package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	clockpb "go.temporal.io/server/api/clock/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	workflowpb "go.temporal.io/server/api/workflow/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var HistoryScheduleTask = Scenario{Name: "history_schedule_task", Once: true, Run: historyScheduleTask}

func historyScheduleTask(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := desc.GetNamespaceInfo().GetId()
	id := uuid.NewString()
	parent := &commonpb.WorkflowExecution{WorkflowId: "parent-" + id, RunId: uuid.NewString()}
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history := h.NewHistoryServiceClient(conn)
	started, err := history.StartWorkflowExecution(ctx, &h.StartWorkflowExecutionRequest{
		NamespaceId: ns, Attempt: 1,
		ParentExecutionInfo: &workflowpb.ParentExecutionInfo{NamespaceId: ns, Namespace: env.Namespace, Execution: parent, InitiatedId: 5},
		RootExecutionInfo:   &workflowpb.RootExecutionInfo{Execution: parent},
		StartRequest: &ws.StartWorkflowExecutionRequest{
			Namespace: env.Namespace, WorkflowId: id, RequestId: uuid.NewString(),
			TaskQueue:                &taskqueuepb.TaskQueue{Name: id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
			WorkflowType:             &commonpb.WorkflowType{Name: "schedule-child"},
			WorkflowExecutionTimeout: durationpb.New(time.Hour), WorkflowRunTimeout: durationpb.New(time.Hour), WorkflowTaskTimeout: durationpb.New(time.Minute),
		},
	})
	if err != nil || !started.GetStarted() || started.GetRunId() == "" {
		return fmt.Errorf("child start %v: %v", started, err)
	}
	run := env.Client.GetWorkflow(ctx, id, started.RunId)
	execution := &commonpb.WorkflowExecution{WorkflowId: id, RunId: started.RunId}
	initial, err := readRepair(ctx, ns, run)
	if err != nil || initial.next != 2 || initial.info.WorkflowTaskScheduledEventId != 0 || initial.info.ParentRunId != parent.RunId {
		return fmt.Errorf("expected unscheduled child next=%d: %v", initial.next, err)
	}
	clock := &clockpb.VectorClock{ShardId: 1, Clock: 17, ClusterId: 1}
	schedule := func(namespace string, target *commonpb.WorkflowExecution, first bool, code codes.Code, message string) error {
		request := &h.ScheduleWorkflowTaskRequest{NamespaceId: namespace, WorkflowExecution: target, IsFirstWorkflowTask: first, ParentClock: clock}
		if target == execution {
			request.ChildClock = started.Clock
		}
		response, err := history.ScheduleWorkflowTask(ctx, request)
		if status.Code(err) != code || status.Convert(err).Message() != message || (err == nil && !proto.Equal(response, &h.ScheduleWorkflowTaskResponse{})) {
			return fmt.Errorf("first=%t want %s %q got %v: %v", first, code, message, response, err)
		}
		return nil
	}
	if err := schedule("", execution, true, codes.InvalidArgument, "Namespace not set on request."); err != nil {
		return err
	}
	if err := schedule(ns, nil, true, codes.InvalidArgument, "WorkflowExecution not set on request."); err != nil {
		return err
	}
	missing := &commonpb.WorkflowExecution{WorkflowId: id, RunId: uuid.NewString()}
	if err := schedule(ns, missing, true, codes.NotFound, fmt.Sprintf("workflow execution not found for workflow ID %q and run ID %q", id, missing.RunId)); err != nil {
		return err
	}
	closed, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id + "-closed", TaskQueue: id + "-closed"}, waitWorkflow)
	if err != nil {
		return err
	}
	if err := env.Client.TerminateWorkflow(ctx, closed.GetID(), closed.GetRunID(), "closed control"); err != nil {
		return err
	}
	if err := schedule(ns, &commonpb.WorkflowExecution{WorkflowId: closed.GetID(), RunId: closed.GetRunID()}, true, codes.NotFound, "workflow execution already completed"); err != nil {
		return err
	}
	if err := schedule(ns, execution, true, codes.OK, ""); err != nil {
		return err
	}
	pending, err := readRepair(ctx, ns, run)
	if err != nil || pending.version != initial.version+1 || pending.next != 3 || pending.info.WorkflowTaskScheduledEventId != 2 || !proto.Equal(pending.info.ParentClock, clock) {
		return fmt.Errorf("first schedule next=%d version=%d: %v", pending.next, pending.version, err)
	}
	replay := func(before repairRow) error {
		if err := schedule(ns, execution, true, codes.OK, ""); err != nil {
			return err
		}
		after, err := readRepair(ctx, ns, run)
		if err != nil || before.version != after.version || before.next != after.next || !proto.Equal(before.info, after.info) {
			return fmt.Errorf("first-task retry changed version %d -> %d: %v", before.version, after.version, err)
		}
		return nil
	}
	clock.Clock++
	if err := replay(pending); err != nil {
		return err
	}
	if err := schedule(ns, execution, false, codes.Internal, "add-workflowtask-scheduled-event operation failed"); err != nil {
		return err
	}
	if err := replay(pending); err != nil {
		return err
	}
	complete := func(startID int64) error {
		task, err := env.pollWorkflow(ctx, id)
		if err != nil {
			return err
		}
		if !proto.Equal(task.WorkflowExecution, execution) || task.StartedEventId != startID || task.Attempt != 1 {
			return fmt.Errorf("unexpected delivery %v start=%d attempt=%d", task.WorkflowExecution, task.StartedEventId, task.Attempt)
		}
		_, err = env.Client.WorkflowService().RespondWorkflowTaskCompleted(ctx, &ws.RespondWorkflowTaskCompletedRequest{Namespace: env.Namespace, TaskToken: task.TaskToken, Identity: "transfer-eval"})
		return err
	}
	if err := complete(3); err != nil {
		return err
	}
	idle, err := readRepair(ctx, ns, run)
	if err != nil || idle.next != 5 || idle.info.WorkflowTaskScheduledEventId != 0 {
		return fmt.Errorf("expected idle child next=%d: %v", idle.next, err)
	}
	if err := replay(idle); err != nil {
		return err
	}
	if err := schedule(ns, execution, false, codes.OK, ""); err != nil {
		return err
	}
	second, err := readRepair(ctx, ns, run)
	if err != nil || second.next != 6 || second.version != idle.version+1 || second.info.WorkflowTaskScheduledEventId != 5 || !proto.Equal(second.info.ParentClock, clock) {
		return fmt.Errorf("second schedule next=%d version=%d: %v", second.next, second.version, err)
	}
	owner, err := inspectRun(ctx, ns, run)
	if err != nil {
		return err
	}
	peers := env.Cluster.PIDs()
	if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	current := env.Cluster.PIDs()
	for _, service := range cluster.Services {
		if (peers[service] != current[service]) != (service == "history") {
			return fmt.Errorf("unexpected peer change %v -> %v", peers, current)
		}
	}
	fresh, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer fresh.Close()
	history = h.NewHistoryServiceClient(fresh)
	if err := replay(second); err != nil {
		return err
	}
	newOwner, err := inspectRun(ctx, ns, run)
	if err != nil || newOwner.shard != owner.shard || newOwner.epoch <= owner.epoch {
		return fmt.Errorf("unexpected range %d -> %d: %v", owner.epoch, newOwner.epoch, err)
	}
	if err := complete(6); err != nil {
		return err
	}
	events, err := (resetWorkflow{env: env, id: id}).history(ctx, started.RunId)
	if err != nil || len(events) != 7 {
		return fmt.Errorf("unexpected history length %d: %v", len(events), err)
	}
	for _, index := range []int{1, 4} {
		scheduled := events[index]
		began := events[index+1].GetWorkflowTaskStartedEventAttributes()
		finished := events[index+2].GetWorkflowTaskCompletedEventAttributes()
		if scheduled.GetWorkflowTaskScheduledEventAttributes().GetTaskQueue().GetName() != id || began.GetScheduledEventId() != scheduled.EventId || finished.GetScheduledEventId() != scheduled.EventId || finished.GetStartedEventId() != events[index+1].EventId {
			return fmt.Errorf("invalid task linkage at %d", scheduled.EventId)
		}
	}
	if err := env.Client.TerminateWorkflow(ctx, id, started.RunId, "schedule fixture"); err != nil {
		return err
	}
	return schedule(ns, execution, true, codes.NotFound, "workflow execution already completed")
}
