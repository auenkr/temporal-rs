package scenarios

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var MatchingDispatch = Scenario{Name: "matching_dispatch", Run: matchingDispatch}

func matchingDispatch(ctx context.Context, env *Env) error {
	const total = 72
	const pollers = 4
	service := env.Client.WorkflowService()
	id := uuid.NewString()
	queue := &taskqueuepb.TaskQueue{Name: "dispatch-" + id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	_, err := service.UpdateTaskQueueConfig(ctx, &workflowservice.UpdateTaskQueueConfigRequest{
		Namespace: env.Namespace, TaskQueue: queue.Name, TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
		Identity: "dispatch-eval", UpdateQueueRateLimit: &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{
			RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: 8}, Reason: "dispatch eval",
		},
	})
	if err != nil {
		return fmt.Errorf("set activity rate: %w", err)
	}
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id}, "dispatch")
	if err != nil {
		return err
	}
	defer env.Client.TerminateWorkflow(ctx, id, run.GetRunID(), "dispatch eval cleanup")
	task, err := env.pollWorkflow(ctx, id)
	if err != nil {
		return err
	}
	var commands []*commandpb.Command
	pending := make(map[string]string)
	for index := range total {
		key, weight := "L", float32(1)
		if index%2 == 1 {
			key, weight = "H", 3
		}
		activity := fmt.Sprintf("%s-%d", key, index)
		pending[activity] = key
		commands = append(commands, &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
				ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId: activity, ActivityType: &commonpb.ActivityType{Name: "dispatch"}, TaskQueue: queue,
					ScheduleToCloseTimeout: durationpb.New(2 * time.Minute),
					Priority:               &commonpb.Priority{FairnessKey: key, FairnessWeight: weight},
				},
			},
		})
	}
	_, err = service.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace, TaskToken: task.GetTaskToken(), Commands: commands,
	})
	if err != nil {
		return err
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		rows, err := chainSQL(ctx, queue.Name, `SELECT count(*) FROM tasks_v2 WHERE position(convert_to(:'wid', 'UTF8') IN task_queue_id) > 0;`)
		if err != nil {
			return err
		}
		return equal("prefilled fairness backlog", rows, fmt.Sprint(total))
	}); err != nil {
		return err
	}
	type delivery struct {
		at   time.Time
		task *workflowservice.PollActivityTaskQueueResponse
		err  error
	}
	results := make(chan delivery, total)
	pollCtx, cancel := context.WithTimeout(ctx, 35*time.Second)
	defer cancel()
	for worker := range pollers {
		go func() {
			for range total / pollers {
				activity, err := service.PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{
					Namespace: env.Namespace, TaskQueue: queue, Identity: fmt.Sprintf("dispatch-%d", worker),
					TaskQueueMetadata: &taskqueuepb.TaskQueueMetadata{MaxTasksPerSecond: wrapperspb.Double(1)},
				})
				results <- delivery{time.Now(), activity, err}
				if err != nil {
					return
				}
			}
		}()
	}
	var deliveries []delivery
	for range total {
		result := <-results
		if result.err != nil {
			return result.err
		}
		activity := result.task
		if err := env.isFirstDelivery(run, activity.GetWorkflowExecution(), activity.GetAttempt()); err != nil {
			return err
		}
		if pending[activity.GetActivityId()] == "" {
			return fmt.Errorf("unknown or duplicate activity %q", activity.GetActivityId())
		}
		delete(pending, activity.GetActivityId())
		deliveries = append(deliveries, result)
	}
	sort.Slice(deliveries, func(left, right int) bool { return deliveries[left].at.Before(deliveries[right].at) })
	var order strings.Builder
	for _, result := range deliveries {
		order.WriteByte(result.task.GetActivityId()[0])
	}
	elapsed := deliveries[total-1].at.Sub(deliveries[0].at)
	prefix := order.String()[:total/2]
	heavy := strings.Count(prefix, "H")
	fmt.Printf("dispatch order=%s heavy=%d/36 span=%s\n", order.String(), heavy, elapsed)
	if elapsed < 7*time.Second || elapsed > 20*time.Second {
		return fmt.Errorf("72 deliveries at queue 8 RPS overriding worker 1 RPS took %s", elapsed)
	}
	if heavy < 22 || heavy > 32 || strings.Contains(prefix, strings.Repeat("H", 14)) || strings.Contains(prefix, strings.Repeat("L", 14)) {
		return fmt.Errorf("weighted dispatch or starvation in competitive prefix %s", prefix)
	}
	for _, result := range deliveries {
		_, err := service.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
			Namespace: env.Namespace, TaskToken: result.task.GetTaskToken(), Identity: "dispatch-eval",
		})
		if err != nil {
			return err
		}
	}
	return nil
}
