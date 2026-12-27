package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/durationpb"
)

var EagerMixed = Scenario{Name: "eager-mixed", Once: true, Run: eagerMixed}

func eagerMixed(ctx context.Context, env *Env) error {
	e, err := setupNamespace(ctx, env.Cluster, "eager-mixed", false)
	if err != nil {
		return err
	}
	defer e.Close()
	batch := MixedSwap{env: e}
	if err := batch.deliver(ctx); err != nil {
		return err
	}
	return batch.finish(ctx, false)
}

func (batch *MixedSwap) deliver(ctx context.Context) error {
	e := batch.env
	queue := "eager-mixed-" + uuid.NewString()
	workflowQueue := "wf-" + uuid.NewString()
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: queue, TaskQueue: workflowQueue}, "mixed")
	if err != nil {
		return err
	}
	w := pausedWorkflow{resetWorkflow: resetWorkflow{env: e, id: queue, queue: workflowQueue}, runID: run.GetRunID()}
	first, err := w.poll(ctx, w.runID)
	if err != nil {
		return err
	}
	var commands []*command.Command
	for i, id := range []string{"first", "middle", "last"} {
		attr := &command.ScheduleActivityTaskCommandAttributes{
			ActivityId: id, ActivityType: &commonpb.ActivityType{Name: "mixed"}, TaskQueue: &tq.TaskQueue{Name: queue},
			StartToCloseTimeout: durationpb.New(time.Minute), RequestEagerExecution: true,
			Priority: &commonpb.Priority{PriorityKey: int32(i + 1)},
		}
		commands = append(commands, &command.Command{
			CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes:  &command.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: attr},
		})
	}
	api := e.Client.WorkflowService()
	resp, err := api.RespondWorkflowTaskCompleted(ctx, &ws.RespondWorkflowTaskCompletedRequest{
		Namespace: e.Namespace, TaskToken: first.TaskToken, Identity: "mixed", Commands: commands,
	})
	inline := resp.GetActivityTasks()
	if err != nil || len(inline) != 2 || inline[0].GetActivityId() != "first" || inline[1].GetActivityId() != "last" {
		return fmt.Errorf("unexpected mixed inline grants count=%d: %v", len(inline), err)
	}
	if err := wantStoredTask(ctx, queue); err != nil {
		return err
	}
	poller := w
	poller.queue = queue
	middle, err := poller.pollActivity(ctx)
	if err != nil || middle.GetActivityId() != "middle" {
		return fmt.Errorf("mixed fallback %q: %v", middle.GetActivityId(), err)
	}
	batch.workflow = w
	batch.tasks = []*ws.PollActivityTaskQueueResponse{inline[0], middle, inline[1]}
	for _, task := range batch.tasks {
		if err := e.isFirstDelivery(run, task.GetWorkflowExecution(), task.GetAttempt()); err != nil {
			return err
		}
	}
	return nil
}

func (batch *MixedSwap) finish(ctx context.Context, replay bool) error {
	e, w := batch.env, batch.workflow
	api := e.Client.WorkflowService()
	for _, task := range batch.tasks {
		if _, err := api.RespondActivityTaskCompleted(ctx, &ws.RespondActivityTaskCompletedRequest{
			Namespace: e.Namespace, TaskToken: task.GetTaskToken(), Identity: "mixed",
		}); err != nil {
			return err
		}
	}
	if replay {
		if err := batch.rejectDuplicates(ctx); err != nil {
			return err
		}
	}
	if err := w.completeTask(ctx, w.runID, true); err != nil {
		return err
	}
	events, err := w.history(ctx, w.runID)
	if err != nil {
		return err
	}
	if len(events) == 0 || events[len(events)-1].GetWorkflowExecutionCompletedEventAttributes() == nil {
		return fmt.Errorf("mixed workflow did not close successfully")
	}
	scheduled := 0
	starts := map[int64]int64{}
	completed := map[int64]bool{}
	for _, event := range events {
		if attr := event.GetActivityTaskScheduledEventAttributes(); attr != nil {
			if scheduled >= len(batch.tasks) || event.EventId != int64(5+scheduled) || attr.ActivityId != batch.tasks[scheduled].ActivityId {
				return fmt.Errorf("unexpected mixed schedule %d", event.EventId)
			}
			scheduled++
		}
		if start := event.GetActivityTaskStartedEventAttributes(); start != nil {
			id := start.ScheduledEventId
			if id < 5 || id > 7 || starts[id] != 0 || start.Attempt != 1 {
				return fmt.Errorf("unexpected mixed start for %d", id)
			}
			starts[id] = event.EventId
		}
		if done := event.GetActivityTaskCompletedEventAttributes(); done != nil {
			id := done.ScheduledEventId
			if starts[id] == 0 || done.StartedEventId != starts[id] || completed[id] {
				return fmt.Errorf("unexpected mixed completion for %d", id)
			}
			completed[id] = true
		}
	}
	if scheduled != 3 {
		return fmt.Errorf("mixed schedules: %d", scheduled)
	}
	return equal("distinct completed activities", len(completed), 3)
}
