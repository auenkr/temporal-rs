package scenarios

import (
	"context"
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/failure"
	"go.temporal.io/server/common/tasktoken"
	"google.golang.org/protobuf/proto"
)

const overdueIdentity = "overdue-attempt-two"

type overduePollResult struct {
	task *ws.PollActivityTaskQueueResponse
	err  error
}

func hasOverdueTask(task *ws.PollActivityTaskQueueResponse) bool {
	return len(task.GetTaskToken()) != 0 || task.GetActivityId() != "" || task.GetWorkflowExecution() != nil || task.GetAttempt() != 0 || task.GetStartedTime() != nil
}

func (probe expirationProbe) pollOverdue(ctx context.Context, impl string) error {
	service := probe.env.Client.WorkflowService()
	queue := &taskqueuepb.TaskQueue{Name: probe.queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	pollCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan overduePollResult, 1)
	terminal := make(chan struct{})
	go func() {
		for {
			postTerminal := false
			select {
			case <-terminal:
				postTerminal = true
			default:
			}
			task, err := service.PollActivityTaskQueue(pollCtx, &ws.PollActivityTaskQueueRequest{
				Namespace: probe.env.Namespace, TaskQueue: queue, Identity: overdueIdentity,
			})
			if err == nil {
				err = pollCtx.Err()
			}
			if err != nil || hasOverdueTask(task) || postTerminal {
				result <- overduePollResult{task, err}
				return
			}
		}
	}()
	if err := eventually(ctx, 15*time.Second, func() error {
		response, err := service.DescribeTaskQueue(ctx, &ws.DescribeTaskQueueRequest{
			Namespace: probe.env.Namespace, TaskQueue: queue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
		})
		if err != nil {
			return err
		}
		for _, poller := range response.GetPollers() {
			if poller.GetIdentity() == overdueIdentity {
				return nil
			}
		}
		return fmt.Errorf("attempt-two poller not registered")
	}); err != nil {
		return err
	}
	select {
	case early := <-result:
		return fmt.Errorf("poll ended before History restart: %v", early.err)
	default:
	}
	if err := probe.env.Cluster.StartStoppedHistory(ctx, impl); err != nil {
		return err
	}
	events, err := probe.overdueTerminal(ctx, false)
	if err != nil {
		return err
	}
	close(terminal)
	var observed overduePollResult
	select {
	case observed = <-result:
		if observed.err != nil {
			return fmt.Errorf("poll inconclusive: %T: %w", observed.err, observed.err)
		}
		if observed.task == nil {
			return fmt.Errorf("poll inconclusive: no response")
		}
	case <-ctx.Done():
		return fmt.Errorf("poll inconclusive: %w", ctx.Err())
	case <-time.After(30 * time.Second):
		return fmt.Errorf("poll inconclusive: no completed observation within 30s of terminal history")
	}
	durable := len(events.Events) == 8
	outcome := "no-start-observed"
	if durable {
		outcome = "durable-only"
	}
	if task := observed.task; hasOverdueTask(task) {
		token, err := tasktoken.NewSerializer().Deserialize(task.GetTaskToken())
		if err != nil || len(task.GetTaskToken()) == 0 || token.GetNamespaceId() != probe.namespaceID || token.GetWorkflowId() != probe.id ||
			token.GetRunId() != probe.runID || token.GetScheduledEventId() != 5 || token.GetAttempt() != 2 || token.GetActivityId() != "expiry" || token.GetActivityType() != "expiry" ||
			task.GetWorkflowExecution().GetWorkflowId() != probe.id || task.GetWorkflowExecution().GetRunId() != probe.runID || task.GetAttempt() != 2 ||
			task.GetActivityId() != "expiry" || task.GetActivityType().GetName() != "expiry" || !task.GetStartedTime().IsValid() ||
			!task.GetStartedTime().AsTime().After(probe.first.Add(probe.budget)) {
			return fmt.Errorf("invalid overdue poll token, identity or server start time: %v", err)
		}
		if !durable || !proto.Equal(task.GetStartedTime(), events.Events[5].GetEventTime()) {
			return fmt.Errorf("worker delivery lacks matching durable start")
		}
		outcome = "late-delivery"
	}
	fmt.Printf("overdue outcome=%s durable=%t deadline=%v poll-start=%v\n", outcome, durable, probe.first.Add(probe.budget), observed.task.GetStartedTime())
	if err := probe.swapHistory(ctx, "go"); err != nil {
		return err
	}
	reloaded, err := probe.overdueTerminal(ctx, true)
	if err != nil {
		return err
	}
	if !proto.Equal(events, reloaded) {
		return fmt.Errorf("overdue poll history changed on Go takeover")
	}
	return nil
}

func (probe expirationProbe) overdueTerminal(ctx context.Context, takeover bool) (*historypb.History, error) {
	var events []*historypb.HistoryEvent
	if err := eventually(ctx, 45*time.Second, func() error {
		var err error
		events, err = probe.history(ctx, probe.runID)
		if err != nil {
			return err
		}
		if len(events) < 7 || events[len(events)-1].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("waiting for terminal workflow task: %d events", len(events))
		}
		return nil
	}); err != nil {
		return nil, err
	}
	deadline := probe.first.Add(probe.budget)
	count := len(events)
	startedID := common.EmptyEventID
	if count == 8 {
		start := events[5].GetActivityTaskStartedEventAttributes()
		if start == nil || start.GetScheduledEventId() != 5 || start.GetAttempt() != 2 || start.GetIdentity() != overdueIdentity ||
			!proto.Equal(start.GetLastFailure(), probe.input) || !events[5].GetEventTime().AsTime().After(deadline) || events[5].GetEventId() != 6 {
			return nil, fmt.Errorf("unexpected durable retry start: %v", events[5])
		}
		startedID = 6
		fmt.Printf("overdue durable-start=%v takeover=%t\n", events[5].GetEventTime(), takeover)
	} else if count != 7 {
		return nil, fmt.Errorf("unexpected terminal event count: %d", count)
	}
	terminal := events[count-2]
	cause := failure.NewTimeoutFailure(common.FailureReasonActivityRetryScheduleToCloseTimeout, enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE)
	cause.Cause = probe.input
	want := &historypb.ActivityTaskTimedOutEventAttributes{ScheduledEventId: 5, StartedEventId: startedID, RetryState: enumspb.RETRY_STATE_TIMEOUT, Failure: cause}
	if !events[4].GetEventTime().AsTime().Equal(probe.first) || terminal.GetEventTime().AsTime().Before(deadline) || !proto.Equal(terminal.GetActivityTaskTimedOutEventAttributes(), want) {
		return nil, fmt.Errorf("unexpected overdue timeout: %v want %v", terminal, want)
	}
	response, err := probe.expirationState(ctx)
	if err != nil {
		return nil, err
	}
	state := response.GetDatabaseMutableState()
	if len(state.GetActivityInfos()) != 0 || state.GetNextEventId() != int64(count+1) || state.GetExecutionInfo().GetWorkflowTaskScheduledEventId() != int64(count) {
		return nil, fmt.Errorf("inconsistent terminal state for %d events", count)
	}
	fmt.Printf("failure limit overdue-poll takeover=%t timeout=ScheduleToClose pending=0\n", takeover)
	return &historypb.History{Events: events}, nil
}
