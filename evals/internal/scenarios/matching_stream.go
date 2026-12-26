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
)

var MatchingStream = Scenario{Name: "matching_stream", Run: matchingStream}

func matchingStream(ctx context.Context, env *Env) error {
	const seed, waves, batch = 72, 18, 8
	const total = seed + waves*batch
	service := env.Client.WorkflowService()
	queue := &taskqueuepb.TaskQueue{Name: "stream-" + uuid.NewString(), Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	setRate := func(rate float32) error {
		response, err := service.UpdateTaskQueueConfig(ctx, &workflowservice.UpdateTaskQueueConfigRequest{
			Namespace: env.Namespace, TaskQueue: queue.Name, TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			Identity: "stream-eval", UpdateQueueRateLimit: &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{
				RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: rate}, Reason: "stream test",
			},
		})
		if err != nil {
			return err
		}
		return equal("updated queue rate", response.GetConfig().GetQueueRateLimit().GetRateLimit().GetRequestsPerSecond(), rate)
	}
	if err := setRate(8); err != nil {
		return err
	}
	var runs []client.WorkflowRun
	defer func() {
		for _, run := range runs {
			_ = env.Client.TerminateWorkflow(ctx, run.GetID(), run.GetRunID(), "stream cleanup")
		}
	}()
	pending := make(map[string]client.WorkflowRun)
	produce := func(wave, size int) error {
		id := uuid.NewString()
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id}, "stream")
		if err != nil {
			return err
		}
		runs = append(runs, run)
		task, err := env.pollWorkflow(ctx, id)
		if err != nil {
			return err
		}
		var commands []*commandpb.Command
		for index := range size {
			key, weight := "L", float32(1)
			if index%2 == 1 {
				key, weight = "H", 3
			}
			activity := fmt.Sprintf("%s-%02d-%02d", key, wave, index)
			pending[activity] = run
			commands = append(commands, &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
					ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId: activity, ActivityType: &commonpb.ActivityType{Name: "stream"}, TaskQueue: queue,
						ScheduleToCloseTimeout: durationpb.New(2 * time.Minute),
						Priority:               &commonpb.Priority{FairnessKey: key, FairnessWeight: weight},
					},
				},
			})
		}
		_, err = service.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace, TaskToken: task.GetTaskToken(), Commands: commands,
		})
		return err
	}
	if err := produce(0, seed); err != nil {
		return err
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		rows, err := chainSQL(ctx, queue.Name, `SELECT count(*), count(DISTINCT task_queue_id) FROM tasks_v2
WHERE position(convert_to(:'wid', 'UTF8') IN task_queue_id) > 0;`)
		if err != nil {
			return err
		}
		return equal("seed count and distinct partitions", rows, fmt.Sprintf("%d|2", seed))
	}); err != nil {
		return err
	}
	type delivery struct {
		at   time.Time
		task *workflowservice.PollActivityTaskQueueResponse
		err  error
	}
	results := make(chan delivery, total)
	pollCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	for worker := range 12 {
		go func() {
			for pollCtx.Err() == nil {
				task, err := service.PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{
					Namespace: env.Namespace, TaskQueue: queue, Identity: fmt.Sprintf("stream-%d", worker),
				})
				if err == nil && len(task.GetTaskToken()) == 0 {
					continue
				}
				select {
				case results <- delivery{time.Now(), task, err}:
				case <-pollCtx.Done():
					return
				}
				if err != nil {
					return
				}
			}
		}()
	}
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	var deliveries []delivery
	var changed time.Time
	wave := 0
	for len(deliveries) < total {
		select {
		case <-pollCtx.Done():
			return fmt.Errorf("received %d/%d, pending %v: %w", len(deliveries), total, pending, pollCtx.Err())
		case <-ticker.C:
			wave++
			if err := produce(wave, batch); err != nil {
				return err
			}
			if wave == waves {
				ticker.Stop()
			}
		case result := <-results:
			if result.err != nil {
				return result.err
			}
			id := result.task.GetActivityId()
			run, ok := pending[id]
			if !ok {
				return fmt.Errorf("unexpected or repeated activity %q", id)
			}
			if err := env.isFirstDelivery(run, result.task.GetWorkflowExecution(), result.task.GetAttempt()); err != nil {
				return err
			}
			delete(pending, id)
			deliveries = append(deliveries, result)
			if len(deliveries) == 48 {
				if wave == 0 || wave >= waves {
					return fmt.Errorf("rate change outside arrival stream at wave %d", wave)
				}
				if err := setRate(24); err != nil {
					return err
				}
				changed = time.Now()
			}
		}
	}
	cancel()
	sort.Slice(deliveries, func(left, right int) bool { return deliveries[left].at.Before(deliveries[right].at) })
	var order strings.Builder
	for _, result := range deliveries {
		order.WriteByte(result.task.GetActivityId()[0])
	}
	before := deliveries[47].at.Sub(deliveries[0].at)
	after := deliveries[167].at.Sub(changed)
	prefix := order.String()[:96]
	heavy := strings.Count(prefix, "H")
	fmt.Printf("stream ids=%d waves=%d first48=%s next120=%s H=%d/96 order=%s\n", len(deliveries), wave, before, after, heavy, order.String())
	if before < 4*time.Second || before > 8*time.Second || after < 3500*time.Millisecond || after > 8*time.Second {
		return fmt.Errorf("unexpected 8 to 24 RPS spans: %s, %s", before, after)
	}
	if heavy < 58 || heavy > 83 || strings.Contains(prefix, strings.Repeat("H", 18)) || strings.Contains(prefix, strings.Repeat("L", 18)) {
		return fmt.Errorf("weighted fairness or starvation failure: %s", prefix)
	}
	for _, result := range deliveries {
		_, err := service.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
			Namespace: env.Namespace, TaskToken: result.task.GetTaskToken(), Identity: "stream-eval",
		})
		if err != nil {
			return err
		}
	}
	return nil
}
