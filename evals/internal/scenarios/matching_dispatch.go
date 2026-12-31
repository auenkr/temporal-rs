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
	serverenumspb "go.temporal.io/server/api/enums/v1"
	detailspb "go.temporal.io/server/api/errordetails/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	queuepb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/common/number"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var MatchingDispatch = Scenario{Name: "matching_dispatch", Run: matchingDispatch}

func matchingDispatch(ctx context.Context, env *Env) error {
	if err := dispatchBacklog(ctx, env, "weighted"); err != nil {
		return fmt.Errorf("weighted queue: %w", err)
	}
	if err := dispatchBacklog(ctx, env, "per-key"); err != nil {
		return fmt.Errorf("per-key limits: %w", err)
	}
	if err := dispatchBacklog(ctx, env, "resume"); err != nil {
		return fmt.Errorf("resume weighted key limits: %w", err)
	}
	return nil
}

func dispatchBacklog(ctx context.Context, env *Env, mode string) error {
	perKey, resume := mode != "weighted", mode == "resume"
	const total = 72
	const pollers = 4
	service := env.Client.WorkflowService()
	id := uuid.NewString()
	queue := &taskqueuepb.TaskQueue{Name: "dispatch-" + id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	config := &workflowservice.UpdateTaskQueueConfigRequest{
		Namespace: env.Namespace, TaskQueue: queue.Name, TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
		Identity: "dispatch-eval", UpdateQueueRateLimit: &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{
			RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: 8}, Reason: "dispatch eval",
		},
	}
	if perKey {
		config.UpdateQueueRateLimit.RateLimit.RequestsPerSecond = 100
		config.UpdateFairnessKeyRateLimitDefault = &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{
			RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: 3}, Reason: "independent key budgets",
		}
	}
	if resume {
		// A present zero pauses dispatch. Reverse the task-supplied weights
		// to distinguish override precedence from ordinary weighted ordering.
		config.UpdateQueueRateLimit.RateLimit.RequestsPerSecond = 0
		config.SetFairnessWeightOverrides = map[string]float32{"L": 3, "H": 1}
	}
	updated, err := service.UpdateTaskQueueConfig(ctx, config)
	if err != nil {
		return fmt.Errorf("set activity rate: %w", err)
	}
	limit := updated.GetConfig().GetQueueRateLimit()
	keyLimit := updated.GetConfig().GetFairnessKeysRateLimitDefault()
	if !proto.Equal(limit.GetRateLimit(), config.UpdateQueueRateLimit.RateLimit) ||
		limit.GetMetadata().GetReason() != config.UpdateQueueRateLimit.Reason || limit.GetMetadata().GetUpdateIdentity() != config.Identity ||
		!proto.Equal(keyLimit.GetRateLimit(), config.GetUpdateFairnessKeyRateLimitDefault().GetRateLimit()) {
		return fmt.Errorf("unexpected UpdateTaskQueueConfig result: %v", updated)
	}
	namespace, err := service.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	response, err := matchingservice.NewMatchingServiceClient(conn).UpdateFairnessState(ctx, &matchingservice.UpdateFairnessStateRequest{
		NamespaceId: namespace.GetNamespaceInfo().GetId(), TaskQueue: queue.Name,
		TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, FairnessState: serverenumspb.FAIRNESS_STATE_V0,
	})
	if err != nil || !proto.Equal(response, &matchingservice.UpdateFairnessStateResponse{}) {
		return fmt.Errorf("legacy fairness update: response=%v error=%v", response, err)
	}
	described, err := service.DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{
		Namespace: env.Namespace, TaskQueue: queue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, ReportConfig: true,
	})
	if err != nil || !proto.Equal(updated.GetConfig(), described.GetConfig()) {
		return fmt.Errorf("queue config after legacy update: got %v, want %v, error=%v", described.GetConfig(), updated.GetConfig(), err)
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
		if perKey && !resume {
			weight = 1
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
	checkScale := func(want int64) error {
		return dispatchScale(ctx, matchingservice.NewMatchingServiceClient(conn), namespace.GetNamespaceInfo().GetId(), env.Namespace, queue, want)
	}
	if err := checkScale(total); err != nil {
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
	if resume {
		if err := eventually(ctx, 10*time.Second, func() error {
			r, err := service.DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{
				Namespace: env.Namespace, TaskQueue: queue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			})
			if err != nil {
				return err
			}
			seen := make(map[string]bool)
			for _, p := range r.GetPollers() {
				seen[p.Identity] = true
			}
			for i := range pollers {
				if !seen[fmt.Sprintf("dispatch-%d", i)] {
					return fmt.Errorf("waiting for poller %d at zero RPS", i)
				}
			}
			return nil
		}); err != nil {
			return err
		}
		select {
		case early := <-results:
			return fmt.Errorf("poll ended at zero RPS: activity %q error %v", early.task.GetActivityId(), early.err)
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
		if err := checkScale(total); err != nil {
			return err
		}
		change := &workflowservice.UpdateTaskQueueConfigRequest{
			Namespace: env.Namespace, TaskQueue: queue.Name, TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			Identity: "dispatch-resume", UpdateQueueRateLimit: &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{
				RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: 100}, Reason: "release waiting polls",
			},
		}
		start := time.Now()
		r, err := service.UpdateTaskQueueConfig(ctx, change)
		if err != nil {
			return err
		}
		c := r.GetConfig()
		weights := c.GetFairnessWeightOverrides()
		if c.GetQueueRateLimit().GetRateLimit().GetRequestsPerSecond() != 100 || weights["L"] != 3 || weights["H"] != 1 ||
			!proto.Equal(c.GetFairnessKeysRateLimitDefault(), keyLimit) {
			return fmt.Errorf("resume lost rate or key settings: %v", c)
		}
		select {
		case first := <-results:
			if first.at.Before(start) || first.err != nil {
				return fmt.Errorf("invalid first delivery after resume: delay %v error %v", first.at.Sub(start), first.err)
			}
			fmt.Println("four waiting polls at zero RPS, first delivery after resume", first.at.Sub(start))
			results <- first
		case <-time.After(5 * time.Second):
			return fmt.Errorf("waiting polls did not resume after queue rate update")
		}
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
	times := make(map[string][]time.Time)
	for _, result := range deliveries {
		key := result.task.GetActivityId()[:1]
		order.WriteString(key)
		times[key] = append(times[key], result.at)
	}
	elapsed := deliveries[total-1].at.Sub(deliveries[0].at)
	prefix := order.String()[:total/2]
	heavy := strings.Count(prefix, "H")
	fmt.Printf("dispatch perKey=%t order=%s H=%d/36 span=%s\n", perKey, order.String(), heavy, elapsed)
	if resume && (heavy < 4 || heavy > 14) {
		return fmt.Errorf("expected L override to dominate competitive prefix %s", prefix)
	}
	if perKey {
		for key, stamps := range times {
			span := stamps[len(stamps)-1].Sub(stamps[0])
			if resume && key == "L" {
				if span < 2*time.Second || span > 6*time.Second {
					return fmt.Errorf("36 deliveries for overridden key L at 9 RPS took %s", span)
				}
				fmt.Println("36 deliveries at overridden 9 RPS took", span)
				continue
			}
			if span < 9*time.Second || span > 16*time.Second {
				return fmt.Errorf("36 deliveries for key %s at 3 RPS took %s", key, span)
			}
		}
	} else if elapsed < 7*time.Second || elapsed > 20*time.Second {
		return fmt.Errorf("72 deliveries at queue 8 RPS overriding worker 1 RPS took %s", elapsed)
	}
	if !perKey && (heavy < 22 || heavy > 32) || strings.Contains(prefix, strings.Repeat("H", 14)) || strings.Contains(prefix, strings.Repeat("L", 14)) {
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
	return checkScale(0)
}

func dispatchScale(ctx context.Context, svc matchingservice.MatchingServiceClient, nsID, ns string, q *taskqueuepb.TaskQueue, want int64) error {
	req := &matchingservice.DescribeTaskQueuePartitionRequest{
		NamespaceId: nsID, OnlyIfLoaded: true, ReportStats: true,
		TaskQueuePartition: &queuepb.TaskQueuePartition{
			TaskQueue: q.Name, TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			PartitionId: &queuepb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 0},
		},
		Versions: &taskqueuepb.TaskQueueVersionSelection{Unversioned: true},
	}
	expected := &queuepb.ClientPartitionCounts{
		Read: 1, Write: 1, BacklogCap: int32(number.EncodeCompact8(128)), BacklogCount: []byte{number.EncodeCompact8(want)},
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		r, err := svc.DescribeTaskQueuePartition(ctx, req)
		if err != nil {
			return err
		}
		stats := r.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo().GetTaskQueueStats()
		s := r.GetScaleInfo()
		if stats == nil || stats.ApproximateBacklogCount != want || s.GetRead() != 1 || s.GetWrite() != 1 ||
			s.GetBacklogCap() != expected.BacklogCap || string(s.GetBacklogCounts()) != string(expected.BacklogCount) {
			return fmt.Errorf("want backlog %d and counts %v, got stats %v scale %v", want, expected, stats, s)
		}
		return nil
	}); err != nil {
		return err
	}
	// A stale poll must return the current scale without consuming an activity.
	stale, err := proto.Marshal(&queuepb.ClientPartitionCounts{Read: 100, Write: 100})
	if err != nil {
		return err
	}
	poll, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(ctx, "pcnt-bin", string(stale)), 5*time.Second)
	defer cancel()
	var trailer metadata.MD
	_, err = svc.PollActivityTaskQueue(poll, &matchingservice.PollActivityTaskQueueRequest{
		NamespaceId: nsID, PollerId: uuid.NewString(),
		PollRequest: &workflowservice.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: q, Identity: "stale-dispatch"},
	}, grpc.Trailer(&trailer))
	if status.Code(err) != codes.Aborted {
		return fmt.Errorf("stale poll expected Aborted, got %v", err)
	}
	details := status.Convert(err).Details()
	if len(details) != 1 {
		return fmt.Errorf("unexpected stale poll details %v", details)
	}
	if _, ok := details[0].(*detailspb.StalePartitionCountsFailure); !ok {
		return fmt.Errorf("unexpected stale poll detail %T", details[0])
	}
	var got queuepb.ClientPartitionCounts
	values := trailer.Get("pcnt-bin")
	if len(values) != 1 || proto.Unmarshal([]byte(values[0]), &got) != nil || !proto.Equal(&got, expected) {
		return fmt.Errorf("stale poll expected %v, got %q", expected, values)
	}
	fmt.Printf("verified backlog %d and stale poll trailer %v\n", want, &got)
	return nil
}
