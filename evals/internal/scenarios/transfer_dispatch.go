package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// transferDispatch follows one workflow task and one activity task from History to Matching. Nobody
// polls their queues until Matching has stored the task, so only a transfer task can have brought it:
// neither eager execution nor a waiting worker can hide that a dispatch is missing.
func transferDispatch(ctx context.Context, e *Env) error {
	return transferActivity(ctx, e, "transfer-act-", false)
}

func EagerFallbacks() []Scenario {
	var controls []Scenario
	for _, name := range []string{"eager-optout", "eager-disabled", "eager-denied", "eager-malformed", "eager-error", "eager-paused"} {
		controls = append(controls, Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
			isolated, err := setupNamespace(ctx, env.Cluster, name, false)
			if err != nil {
				return err
			}
			defer isolated.Close()
			return transferActivity(ctx, isolated, name+"-", name != "eager-optout")
		}})
	}
	return controls
}

func transferActivity(ctx context.Context, e *Env, prefix string, eager bool) error {
	id := uuid.NewString()
	workflowQueue, activityQueue := "transfer-wf-"+id, prefix+id
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        id,
		TaskQueue: workflowQueue,
	}, "transfer-dispatch")
	if err != nil {
		return err
	}
	if err := wantStoredTask(ctx, workflowQueue); err != nil {
		return fmt.Errorf("workflow task: %w", err)
	}
	task, err := e.pollWorkflow(ctx, workflowQueue)
	if err != nil {
		return err
	}
	if err := e.isFirstDelivery(run, task.GetWorkflowExecution(), task.GetAttempt()); err != nil {
		return fmt.Errorf("workflow task: %w", err)
	}

	input, err := converter.GetDefaultDataConverter().ToPayloads("to Matching")
	if err != nil {
		return err
	}
	service := e.Client.WorkflowService()
	paused := prefix == "eager-paused-"
	if paused {
		_, err = service.PauseWorkflowExecution(ctx, &workflowservice.PauseWorkflowExecutionRequest{
			Namespace: e.Namespace, WorkflowId: id, RunId: run.GetRunID(), Identity: "transfer-eval", Reason: "in-flight", RequestId: uuid.NewString(),
		})
		if err != nil {
			return fmt.Errorf("pause in-flight workflow: %w", err)
		}
	}
	complete := func(token []byte, command *commandpb.Command) error {
		response, err := service.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: e.Namespace, Identity: "transfer-eval", TaskToken: token, Commands: []*commandpb.Command{command},
		})
		if err != nil {
			return err
		}
		return equal("eager activities", len(response.GetActivityTasks()), 0)
	}
	err = complete(task.GetTaskToken(), &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
				RequestEagerExecution: eager,
				ActivityId:            "activity",
				ActivityType:          &commonpb.ActivityType{Name: "transfer"},
				TaskQueue:             &taskqueuepb.TaskQueue{Name: activityQueue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				Input:                 input,
				StartToCloseTimeout:   durationpb.New(time.Minute),
			},
		},
	})
	if err != nil {
		return err
	}
	if paused {
		description, err := e.Client.DescribeWorkflowExecution(ctx, id, run.GetRunID())
		if err != nil {
			return err
		}
		pending := description.GetPendingActivities()
		if description.GetWorkflowExecutionInfo().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED || description.GetWorkflowExtendedInfo().GetPauseInfo().GetReason() != "in-flight" ||
			len(pending) != 1 || pending[0].GetActivityId() != "activity" || pending[0].GetState() != enumspb.PENDING_ACTIVITY_STATE_SCHEDULED || pending[0].GetAttempt() != 1 {
			return fmt.Errorf("unexpected paused execution: %v", description)
		}
		for kind, count := range map[enumspb.EventType]int{
			enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED: 1,
			enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:   1,
			enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:   1,
			enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:     0,
		} {
			if err := e.wantEvents(ctx, run, kind, count); err != nil {
				return err
			}
		}
		if err := storedTaskCount(ctx, activityQueue, "0"); err != nil {
			return err
		}
		_, err = service.UnpauseWorkflowExecution(ctx, &workflowservice.UnpauseWorkflowExecutionRequest{
			Namespace: e.Namespace, WorkflowId: id, RunId: run.GetRunID(), Identity: "transfer-eval", Reason: "resume", RequestId: uuid.NewString(),
		})
		if err != nil {
			return fmt.Errorf("unpause: %w", err)
		}
		if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED, 1); err != nil {
			return err
		}
	}
	if err := wantStoredTask(ctx, activityQueue); err != nil {
		return fmt.Errorf("activity task: %w", err)
	}
	activity, err := service.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
		Namespace: e.Namespace,
		TaskQueue: &taskqueuepb.TaskQueue{Name: activityQueue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Identity:  "transfer-eval",
	})
	if err != nil {
		return err
	}
	if len(activity.GetTaskToken()) == 0 {
		return errors.New("the activity poll returned no task")
	}
	if err := e.isFirstDelivery(run, activity.GetWorkflowExecution(), activity.GetAttempt()); err != nil {
		return fmt.Errorf("activity task: %w", err)
	}
	if activity.GetActivityId() != "activity" || activity.GetActivityType().GetName() != "transfer" || !proto.Equal(activity.GetInput(), input) {
		return fmt.Errorf("unexpected activity %v", activity)
	}
	_, err = service.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: e.Namespace, Identity: "transfer-eval", TaskToken: activity.GetTaskToken(), Result: input,
	})
	if err != nil {
		return err
	}

	last, err := e.pollWorkflow(ctx, workflowQueue)
	if err != nil {
		return err
	}
	err = complete(last.GetTaskToken(), &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{Result: input},
		},
	})
	if err != nil {
		return err
	}
	if err := wantResult(ctx, run, "to Matching"); err != nil {
		return err
	}
	// A task that is delivered twice must not start twice.
	for kind, count := range map[enumspb.EventType]int{
		enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED:   2,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED: 1,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:   1,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED: 1,
	} {
		if err := e.wantEvents(ctx, run, kind, count); err != nil {
			return err
		}
	}
	return nil
}

// wantStoredTask waits until Matching has one task of the queue in its table. The key holds the name
// of the queue, and which table it is depends on the configuration.
func wantStoredTask(ctx context.Context, queue string) error {
	return eventually(ctx, 20*time.Second, func() error {
		return storedTaskCount(ctx, queue, "1")
	})
}

func storedTaskCount(ctx context.Context, queue, want string) error {
	rows, err := chainSQL(ctx, queue, `
SELECT (SELECT count(*) FROM tasks WHERE position(convert_to(:'wid', 'UTF8') IN task_queue_id) > 0)
     + (SELECT count(*) FROM tasks_v2 WHERE position(convert_to(:'wid', 'UTF8') IN task_queue_id) > 0);`)
	if err != nil {
		return err
	}
	return equal("tasks that Matching stored", rows, want)
}

func (e *Env) pollWorkflow(ctx context.Context, queue string) (*workflowservice.PollWorkflowTaskQueueResponse, error) {
	task, err := e.Client.WorkflowService().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: e.Namespace,
		TaskQueue: &taskqueuepb.TaskQueue{Name: queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Identity:  "transfer-eval",
	})
	if err == nil && len(task.GetTaskToken()) == 0 {
		err = errors.New("the workflow poll returned no task")
	}
	return task, err
}

func (e *Env) isFirstDelivery(run client.WorkflowRun, got *commonpb.WorkflowExecution, attempt int32) error {
	if got.GetWorkflowId() != run.GetID() || got.GetRunId() != run.GetRunID() || attempt != 1 {
		return fmt.Errorf("attempt %d of %v, want the first of %s/%s", attempt, got, run.GetID(), run.GetRunID())
	}
	return nil
}
