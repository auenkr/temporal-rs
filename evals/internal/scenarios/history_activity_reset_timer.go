package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var HistoryActivityResetTimer = Scenario{Name: "history_activity_reset_timer", Once: true, Run: runResetTimer}

type resetTimerProbe struct {
	expirationProbe
	old, current *persistencepb.ActivityInfo
}

func runResetTimer(ctx context.Context, env *Env) error {
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	probes := make([]resetTimerProbe, 2)
	for index, delay := range []time.Duration{20 * time.Second, 85 * time.Second} {
		probe := &probes[index]
		probe.resetWorkflow = resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "reset-timer-" + uuid.NewString()}
		probe.delay, probe.budget, probe.maximum = delay, 5*time.Minute, 3
		probe.label = fmt.Sprintf("takeover-%t", index == 1)
		if err := probe.prepareTimers(ctx); err != nil {
			return fmt.Errorf("%s setup: %w", probe.label, err)
		}
	}
	for index := range probes {
		probe := &probes[index]
		if index == 1 {
			if err := probe.swapHistory(ctx, "go"); err != nil {
				return err
			}
		}
		if err := probe.observeRetry(ctx); err != nil {
			return fmt.Errorf("%s observation: %w", probe.label, err)
		}
	}
	for _, probe := range probes {
		events, err := probe.history(ctx, probe.runID)
		if err != nil {
			return err
		}
		if len(events) != 8 || events[5].GetActivityTaskStartedEventAttributes().GetAttempt() != 2 || events[5].GetEventTime().AsTime().Before(probe.retry) ||
			!proto.Equal(events[5].GetActivityTaskStartedEventAttributes().GetLastFailure(), probe.input) || events[6].GetActivityTaskCompletedEventAttributes().GetStartedEventId() != 6 || events[7].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("%s unexpected completion history: %v", probe.label, events)
		}
	}
	return nil
}

func (probe resetTimerProbe) pendingRetry(ctx context.Context) (*persistencepb.ActivityInfo, error) {
	response, err := probe.expirationState(ctx)
	if err != nil {
		return nil, err
	}
	state := response.GetDatabaseMutableState()
	activity := state.GetActivityInfos()[5]
	if state.GetNextEventId() != 6 || len(state.GetActivityInfos()) != 1 || activity.GetAttempt() != 2 || activity.GetPaused() || activity.GetStartedEventId() != common.EmptyEventID || !proto.Equal(activity.GetRetryLastFailure(), probe.input) {
		return nil, fmt.Errorf("expected pending second attempt: %v", activity)
	}
	return activity, nil
}

func (probe *resetTimerProbe) prepareTimers(ctx context.Context) error {
	if err := probe.startExpiration(ctx); err != nil {
		return err
	}
	var err error
	probe.old, err = probe.pendingRetry(ctx)
	if err != nil {
		return err
	}
	service := probe.env.Client.WorkflowService()
	if _, err := service.ResetActivity(ctx, &ws.ResetActivityRequest{
		Namespace: probe.env.Namespace, Execution: probe.execution(probe.runID), Identity: "reset-timer", Activity: &ws.ResetActivityRequest_Id{Id: "expiry"},
	}); err != nil {
		return err
	}
	task, err := probe.pollActivity(ctx)
	if err != nil {
		return err
	}
	if task.GetActivityId() != "expiry" || task.GetWorkflowExecution().GetRunId() != probe.runID {
		return fmt.Errorf("unexpected reset delivery")
	}
	probe.input = &failurepb.Failure{Message: "replacement", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
		ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "retryable", NextRetryDelay: durationpb.New(probe.delay + 20*time.Second)},
	}}
	if _, err := service.RespondActivityTaskFailed(ctx, &ws.RespondActivityTaskFailedRequest{
		Namespace: probe.env.Namespace, TaskToken: task.GetTaskToken(), Identity: "reset-timer", Failure: probe.input,
	}); err != nil {
		return err
	}
	probe.current, err = probe.pendingRetry(ctx)
	if err != nil {
		return err
	}
	probe.retry = probe.current.GetScheduledTime().AsTime()
	if probe.current.GetStamp() != probe.old.GetStamp()+1 || probe.retry.Sub(probe.old.GetScheduledTime().AsTime()) < 19*time.Second {
		return fmt.Errorf("expected new stamp and separated deadlines: old=%v new=%v", probe.old, probe.current)
	}
	return probe.checkTimerRows(ctx)
}

func (probe resetTimerProbe) checkTimerRows(ctx context.Context) error {
	rows, err := chainSQL(ctx, probe.runID, timersInQueue)
	if err != nil {
		return err
	}
	var counts [2]int
	for _, row := range strings.Fields(rows) {
		data, err := hex.DecodeString(row)
		if err != nil {
			return err
		}
		var timer persistencepb.TimerTaskInfo
		if err := proto.Unmarshal(data, &timer); err != nil {
			return err
		}
		if timer.GetTaskType() != enumsspb.TASK_TYPE_ACTIVITY_RETRY_TIMER || timer.GetScheduleAttempt() != 2 || timer.GetEventId() != 5 || timer.GetRunId() != probe.runID || timer.GetWorkflowId() != probe.id || timer.GetNamespaceId() != probe.namespaceID {
			continue
		}
		for index, info := range []*persistencepb.ActivityInfo{probe.old, probe.current} {
			if timer.GetStamp() == info.GetStamp() && timer.GetVisibilityTime().AsTime().Sub(info.GetScheduledTime().AsTime()).Abs() <= 2*time.Millisecond {
				counts[index]++
			}
		}
	}
	if counts != [2]int{1, 1} {
		return fmt.Errorf("expected old and replacement attempt-two timers, got %v", counts)
	}
	return nil
}

func (probe resetTimerProbe) observeRetry(ctx context.Context) error {
	if err := probe.checkTimerRows(ctx); err != nil {
		return err
	}
	service := probe.env.Client.WorkflowService()
	queue := &taskqueuepb.TaskQueue{Name: probe.queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	pollCtx, cancel := context.WithDeadline(ctx, probe.retry.Add(15*time.Second))
	defer cancel()
	type delivery struct {
		task *ws.PollActivityTaskQueueResponse
		err  error
	}
	result := make(chan delivery, 1)
	go func() {
		for {
			task, err := service.PollActivityTaskQueue(pollCtx, &ws.PollActivityTaskQueueRequest{Namespace: probe.env.Namespace, TaskQueue: queue, Identity: "timer-observer"})
			if err != nil || len(task.GetTaskToken()) != 0 || pollCtx.Err() != nil {
				result <- delivery{task, err}
				return
			}
		}
	}()
	if err := eventually(ctx, 10*time.Second, func() error {
		response, err := service.DescribeTaskQueue(ctx, &ws.DescribeTaskQueueRequest{Namespace: probe.env.Namespace, TaskQueue: queue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY})
		if err != nil {
			return err
		}
		for _, poller := range response.GetPollers() {
			if poller.GetIdentity() == "timer-observer" {
				return nil
			}
		}
		return fmt.Errorf("missing observer")
	}); err != nil {
		return err
	}
	old := probe.old.GetScheduledTime().AsTime()
	if time.Until(old) < 3*time.Second {
		return fmt.Errorf("insufficient observation window before old deadline %v", old)
	}
	fmt.Printf("failure limit reset-timer=%s queued=2 stamp-delta=1\n", probe.label)
	select {
	case early := <-result:
		return fmt.Errorf("poll ended before replacement deadline: start=%v err=%v", early.task.GetStartedTime(), early.err)
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(old.Add(5 * time.Second))):
	}
	pending, err := probe.pendingRetry(ctx)
	if err != nil {
		return err
	}
	if !time.Now().Before(probe.retry) || !proto.Equal(pending, probe.current) {
		return fmt.Errorf("missed observation window or changed pending retry: %v", pending)
	}
	fmt.Printf("failure limit reset-timer=%s old-deadline=unchanged\n", probe.label)
	select {
	case <-pollCtx.Done():
		return pollCtx.Err()
	case observed := <-result:
		if observed.err != nil {
			return observed.err
		}
		task := observed.task
		if len(task.GetTaskToken()) == 0 || task.GetAttempt() != 2 || task.GetWorkflowExecution().GetRunId() != probe.runID || task.GetActivityId() != "expiry" ||
			!task.GetCurrentAttemptScheduledTime().AsTime().Equal(probe.retry) || task.GetStartedTime().AsTime().Before(probe.retry) {
			return fmt.Errorf("unexpected retry delivery: scheduled=%v started=%v want=%v", task.GetCurrentAttemptScheduledTime(), task.GetStartedTime(), probe.retry)
		}
		if err := probe.env.Client.CompleteActivity(ctx, task.GetTaskToken(), nil, nil); err != nil {
			return err
		}
	}
	fmt.Printf("failure limit reset-timer=%s replacement=completed\n", probe.label)
	return nil
}
