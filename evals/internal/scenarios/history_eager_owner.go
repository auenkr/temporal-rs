package scenarios

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	tokenpb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func HistoryEagerOwner(initial string) Scenario {
	return Scenario{Name: "history_eager_owner", Run: func(ctx context.Context, env *Env) error {
		if err := eagerOwnerSwap(ctx, env, initial, cluster.Go); err != nil {
			return err
		}
		if initial == cluster.Rust {
			return eagerOwnerSwap(ctx, env, cluster.Go, cluster.Rust)
		}
		return nil
	}}
}

func eagerOwnerSwap(ctx context.Context, env *Env, first, second string) error {
	id := uuid.NewString()
	queue, activityQueue := "owner-wf-"+id, "owner-act-"+id
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue}, "eager-owner")
	if err != nil {
		return err
	}
	task, err := env.pollWorkflow(ctx, queue)
	if err != nil {
		return err
	}
	input, err := converter.GetDefaultDataConverter().ToPayloads(id)
	if err != nil {
		return err
	}
	service := env.Client.WorkflowService()
	complete := func(token []byte, command *commandpb.Command) (*wf.RespondWorkflowTaskCompletedResponse, error) {
		return service.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace, Identity: "transfer-eval", TaskToken: token, Commands: []*commandpb.Command{command},
		})
	}
	grant, err := complete(task.TaskToken, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
				RequestEagerExecution: true,
				ActivityId:            id,
				ActivityType:          &commonpb.ActivityType{Name: "owner"},
				TaskQueue:             &taskqueuepb.TaskQueue{Name: activityQueue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				Input:                 input,
				StartToCloseTimeout:   durationpb.New(2 * time.Minute),
			},
		},
	})
	if err != nil {
		return err
	}
	if len(grant.ActivityTasks) != 1 {
		return fmt.Errorf("inline grants: %d", len(grant.ActivityTasks))
	}
	activity := grant.ActivityTasks[0]
	if err := env.isFirstDelivery(run, activity.WorkflowExecution, activity.Attempt); err != nil {
		return err
	}
	var token tokenpb.Task
	if err := proto.Unmarshal(activity.TaskToken, &token); err != nil {
		return err
	}
	if token.RunId != run.GetRunID() || token.WorkflowId != id || token.ActivityId != id || token.Attempt != 1 || token.Clock == nil || !proto.Equal(activity.Input, input) {
		return fmt.Errorf("invalid inline identity or payload")
	}
	before := env.Cluster.PIDs()
	if err := env.Cluster.CrashService("history"); err != nil {
		return err
	}
	const pending = `SELECT encode(data,'hex') FROM activity_info_maps WHERE workflow_id=:'wid';`
	stored, err := chainSQL(ctx, id, pending)
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(stored)
	if err != nil {
		return err
	}
	var info persistencepb.ActivityInfo
	if err := proto.Unmarshal(data, &info); err != nil {
		return err
	}
	if info.ActivityId != id || info.Attempt != 1 || info.StartedTime == nil || info.StartedEventId == 0 || info.ScheduledEventId != token.ScheduledEventId || !proto.Equal(info.StartedClock, token.Clock) {
		return fmt.Errorf("persisted grant mismatch: attempt=%d scheduled=%d started=%d clockMatch=%t", info.Attempt, info.ScheduledEventId, info.StartedEventId, proto.Equal(info.StartedClock, token.Clock))
	}
	if err := env.Cluster.StartStoppedHistory(ctx, second); err != nil {
		return err
	}
	after := env.Cluster.PIDs()
	for _, peer := range []string{"frontend", "matching", "worker"} {
		if before[peer] <= 0 || before[peer] != after[peer] {
			return fmt.Errorf("changed peer %s", peer)
		}
	}
	actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", after["history"]))
	if err != nil {
		return err
	}
	expected, err := os.Stat(os.Getenv(strings.ToUpper(second) + "_SERVER"))
	if err != nil || !os.SameFile(actual, expected) || before["history"] == after["history"] {
		return fmt.Errorf("wrong replacement %s: %v", second, err)
	}
	desc, err := env.Client.DescribeWorkflowExecution(ctx, id, run.GetRunID())
	if err != nil {
		return err
	}
	if len(desc.PendingActivities) != 1 || desc.PendingActivities[0].ActivityId != id || desc.PendingActivities[0].Attempt != 1 || desc.PendingActivities[0].State != enumspb.PENDING_ACTIVITY_STATE_STARTED {
		return fmt.Errorf("replacement did not recover running grant")
	}
	if current, err := chainSQL(ctx, id, pending); err != nil || current != stored {
		return fmt.Errorf("recovery changed activity row: %v", err)
	}
	finish := &wf.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, Identity: "transfer-eval", TaskToken: activity.TaskToken, Result: input}
	if _, err := service.RespondActivityTaskCompleted(ctx, finish); err != nil {
		return err
	}
	_, err = service.RespondActivityTaskCompleted(ctx, finish)
	var missing *serviceerror.NotFound
	const duplicate = "invalid activityID or activity already timed out or invoking workflow is completed"
	if !errors.As(err, &missing) || serviceerror.ToStatus(missing).Code() != codes.NotFound || missing.Error() != duplicate {
		return fmt.Errorf("duplicate completion: %T %v", err, err)
	}
	last, err := env.pollWorkflow(ctx, queue)
	if err != nil {
		return err
	}
	var started int64
	var linked bool
	for _, event := range last.GetHistory().GetEvents() {
		if start := event.GetActivityTaskStartedEventAttributes(); start != nil && start.ScheduledEventId == token.ScheduledEventId && start.Attempt == 1 {
			started = event.EventId
		}
		if done := event.GetActivityTaskCompletedEventAttributes(); done != nil {
			if started == 0 || done.StartedEventId != started || done.ScheduledEventId != token.ScheduledEventId || !proto.Equal(done.Result, input) {
				return fmt.Errorf("completion linkage or payload changed")
			}
			linked = true
		}
	}
	if !linked {
		return fmt.Errorf("missing linked eager completion")
	}
	_, err = complete(last.TaskToken, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{Result: input},
		},
	})
	if err != nil {
		return err
	}
	if err := wantResult(ctx, run, id); err != nil {
		return err
	}
	for _, kind := range []enumspb.EventType{enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED} {
		if err := env.wantEvents(ctx, run, kind, 1); err != nil {
			return err
		}
	}
	if current, err := chainSQL(ctx, id, pending); err != nil || current != "" {
		return fmt.Errorf("activity row not cleared: %v", err)
	}
	rows, err := chainSQL(ctx, activityQueue, `SELECT (SELECT count(*) FROM tasks WHERE position(convert_to(:'wid', 'UTF8') IN task_queue_id)>0) + (SELECT count(*) FROM tasks_v2 WHERE position(convert_to(:'wid', 'UTF8') IN task_queue_id)>0);`)
	if err != nil || rows != "0" {
		return fmt.Errorf("unexpected Matching backlog %q: %v", rows, err)
	}
	fmt.Printf("eager owner %s->%s recovered original token attempt=1 duplicate=NotFound backlog=0\n", first, second)
	return nil
}
