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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var MatchingStream = Scenario{Name: "matching_stream", Run: func(ctx context.Context, env *Env) error {
	return matchingStream(ctx, env, false)
}}

var MatchingRecovery = Scenario{Name: "matching_recovery", Run: func(ctx context.Context, env *Env) error {
	return matchingStream(ctx, env, true)
}}

func matchingStream(ctx context.Context, env *Env, recovery bool) error {
	const seed, waves, batch = 72, 18, 8
	const total = seed + waves*batch
	service := env.Client.WorkflowService()
	queue := &taskqueuepb.TaskQueue{Name: "stream-" + uuid.NewString(), Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	initial, next := float32(8), float32(24)
	var metadata *taskqueuepb.TaskQueueMetadata
	if recovery {
		initial, next = 24, 8
		metadata = &taskqueuepb.TaskQueueMetadata{MaxTasksPerSecond: wrapperspb.Double(16)}
	}
	setRate := func(rate float32) error {
		request := &workflowservice.UpdateTaskQueueConfigRequest{
			Namespace: env.Namespace, TaskQueue: queue.Name, TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			Identity: "stream-eval", UpdateQueueRateLimit: &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{
				RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: rate}, Reason: "stream test",
			},
		}
		if recovery && rate == initial {
			request.SetFairnessWeightOverrides = map[string]float32{"H": 3}
			request.UpdateFairnessKeyRateLimitDefault = &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{
				RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: 30}, Reason: "initial key cap",
			}
		}
		response, err := service.UpdateTaskQueueConfig(ctx, request)
		if err != nil {
			return err
		}
		if recovery && (response.GetConfig().GetFairnessWeightOverrides()["H"] != 3 || response.GetConfig().GetFairnessKeysRateLimitDefault().GetRateLimit().GetRequestsPerSecond() != 30) {
			return fmt.Errorf("missing key overrides: %v", response)
		}
		return equal("updated queue rate", response.GetConfig().GetQueueRateLimit().GetRateLimit().GetRequestsPerSecond(), rate)
	}
	if err := setRate(initial); err != nil {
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
	pollCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	const pollers = 12
	permits := make(chan struct{}, total+pollers)
	allow := func(count int) {
		for range count {
			permits <- struct{}{}
		}
	}
	const restartAt = 168
	if recovery {
		allow(restartAt)
	} else {
		allow(total + pollers)
	}
	for worker := range pollers {
		go func() {
			for pollCtx.Err() == nil {
				select {
				case <-pollCtx.Done():
					return
				case <-permits:
				}
				task, err := service.PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{
					Namespace: env.Namespace, TaskQueue: queue, Identity: fmt.Sprintf("stream-%d", worker),
					TaskQueueMetadata: metadata,
				})
				if err == nil && len(task.GetTaskToken()) == 0 {
					allow(1)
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
	var changed, cleared, resumed time.Time
	var persisted *taskqueuepb.TaskQueueConfig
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
				if err := setRate(next); err != nil {
					return err
				}
				changed = time.Now()
			}
			if recovery && len(deliveries) == 88 {
				if len(pending) == 0 {
					return fmt.Errorf("no backlog at clear")
				}
				response, err := service.UpdateTaskQueueConfig(ctx, &workflowservice.UpdateTaskQueueConfigRequest{
					Namespace: env.Namespace, TaskQueue: queue.Name, TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
					Identity: "stream-eval", UnsetFairnessWeightOverrides: []string{"H"},
					UpdateQueueRateLimit:              &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{Reason: "restore worker cap"},
					UpdateFairnessKeyRateLimitDefault: &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{Reason: "clear key cap"},
				})
				if err != nil {
					return err
				}
				cleared = time.Now()
				persisted = response.GetConfig()
				limit, key := persisted.GetQueueRateLimit(), persisted.GetFairnessKeysRateLimitDefault()
				if limit.GetRateLimit() != nil || key.GetRateLimit() != nil || len(persisted.GetFairnessWeightOverrides()) != 0 ||
					limit.GetMetadata().GetReason() != "restore worker cap" || key.GetMetadata().GetReason() != "clear key cap" {
					return fmt.Errorf("unexpected cleared config: %v", persisted)
				}
			}
			if recovery && len(deliveries) == restartAt {
				if wave != waves || len(pending) != total-restartAt {
					return fmt.Errorf("restart at wave %d with %d pending", wave, len(pending))
				}
				if err := restartStreamMatching(ctx, env, queue, persisted); err != nil {
					return err
				}
				resumed = time.Now()
				allow(total - restartAt + pollers)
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
	if recovery {
		reduced := deliveries[87].at.Sub(changed)
		fallback := deliveries[restartAt-1].at.Sub(cleared)
		drain := deliveries[total-1].at.Sub(resumed)
		fmt.Printf("recovery reduced40=%s fallback80=%s recovered48=%s\n", reduced, fallback, drain)
		if before < 500*time.Millisecond || before > 2200*time.Millisecond || reduced < 3500*time.Millisecond || reduced > 7*time.Second ||
			fallback < 3500*time.Millisecond || fallback > 8*time.Second || drain < 1500*time.Millisecond || drain > 10*time.Second {
			return fmt.Errorf("unexpected 24 to 8 to worker 16 RPS spans: %s, %s, %s, %s", before, reduced, fallback, drain)
		}
	} else if before < 4*time.Second || before > 8*time.Second || after < 3500*time.Millisecond || after > 8*time.Second {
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

func restartStreamMatching(ctx context.Context, env *Env, queue *taskqueuepb.TaskQueue, want *taskqueuepb.TaskQueueConfig) error {
	before := env.Cluster.PIDs()
	if err := env.Cluster.StopService("matching"); err != nil {
		return err
	}
	if err := env.Cluster.StartService(ctx, "matching"); err != nil {
		return err
	}
	after := env.Cluster.PIDs()
	for name, pid := range before {
		if after[name] <= 0 || (pid != after[name]) != (name == "matching") {
			return fmt.Errorf("unexpected replacement: %v to %v", before, after)
		}
	}
	fmt.Printf("Matching restart %d -> %d\n", before["matching"], after["matching"])
	return eventually(ctx, 15*time.Second, func() error {
		response, err := env.Client.WorkflowService().DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{
			Namespace: env.Namespace, TaskQueue: queue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, ReportConfig: true,
		})
		if err != nil {
			return err
		}
		if !proto.Equal(response.GetConfig(), want) {
			return fmt.Errorf("recovered config %v, want %v", response.GetConfig(), want)
		}
		return nil
	})
}
