package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	queue "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var HistoryEagerTimeouts = Scenario{Name: "history_eager_timeouts", Once: true, Run: historyEagerTimeouts}

func historyEagerTimeouts(ctx context.Context, env *Env) error {
	var failures []error
	for _, kind := range []enums.TimeoutType{enums.TIMEOUT_TYPE_START_TO_CLOSE, enums.TIMEOUT_TYPE_HEARTBEAT} {
		if err := eagerTimeout(ctx, env, kind, nil); err != nil {
			fmt.Printf("eager timeout=%s failed: %v\n", kind, err)
			failures = append(failures, fmt.Errorf("%s: %w", kind, err))
		}
	}
	return errors.Join(failures...)
}

func eagerTimeout(ctx context.Context, env *Env, kind enums.TimeoutType, swap *eagerTimerSwap) error {
	api := env.Client.WorkflowService()
	id := uuid.NewString()
	window := 4 * time.Second
	if swap != nil {
		window = 40 * time.Second
	}
	request := &wf.StartActivityExecutionRequest{
		Namespace: env.Namespace, ActivityId: id, RequestId: uuid.NewString(), Identity: "eager-worker",
		ActivityType: &common.ActivityType{Name: "eager-timeout"}, TaskQueue: &queue.TaskQueue{Name: id},
		StartToCloseTimeout: durationpb.New(window), ScheduleToCloseTimeout: durationpb.New(time.Minute),
		RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 1}, RequestEagerExecution: true,
	}
	if kind == enums.TIMEOUT_TYPE_HEARTBEAT {
		request.StartToCloseTimeout = durationpb.New(40 * time.Second)
		request.HeartbeatTimeout = durationpb.New(window)
		if swap != nil {
			request.StartToCloseTimeout = durationpb.New(2 * time.Minute)
			request.ScheduleToCloseTimeout = durationpb.New(3 * time.Minute)
		}
	}
	start, err := api.StartActivityExecution(ctx, request)
	task := start.GetEagerActivityTask()
	if err != nil || task.GetActivityId() != id || task.GetActivityRunId() != start.GetRunId() || task.GetAttempt() != 1 || len(task.GetTaskToken()) == 0 || task.GetStartedTime() == nil {
		return fmt.Errorf("eager start: %v", err)
	}
	query := &wf.DescribeActivityExecutionRequest{Namespace: env.Namespace, ActivityId: id, RunId: start.RunId, IncludeOutcome: true, IncludeHeartbeatDetails: true, IncludeLastFailure: true}
	initial, err := api.DescribeActivityExecution(ctx, query)
	if err != nil || initial.GetInfo().GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING {
		return fmt.Errorf("initial status=%s: %v", initial.GetInfo().GetStatus(), err)
	}
	base := task.StartedTime.AsTime()
	var details *common.Payloads
	if kind == enums.TIMEOUT_TYPE_HEARTBEAT {
		delay := window / 2
		if swap != nil {
			if err := swap.capture(ctx, id, start.RunId, base.Add(window)); err != nil {
				return err
			}
			delay = 12 * time.Second
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		details = &common.Payloads{Payloads: []*common.Payload{{Data: []byte("checkpoint")}}}
		_, err = api.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: env.Namespace, TaskToken: task.TaskToken, Identity: request.Identity, Details: details})
		if err != nil {
			return err
		}
		beat, err := api.DescribeActivityExecution(ctx, query)
		if err != nil || beat.GetInfo().GetTotalHeartbeatCount() != 1 || !proto.Equal(beat.GetInfo().GetHeartbeatDetails(), details) || beat.GetInfo().GetLastHeartbeatTime() == nil {
			return fmt.Errorf("heartbeat checkpoint: %v", err)
		}
		base = beat.Info.LastHeartbeatTime.AsTime()
		if swap != nil {
			if err := swap.takeover(ctx, env, query, beat, base.Add(window)); err != nil {
				return err
			}
		}
	}
	var terminal *wf.DescribeActivityExecutionResponse
	if err := eventually(ctx, 20*time.Second, func() error {
		var err error
		terminal, err = api.DescribeActivityExecution(ctx, query)
		if err != nil || terminal.GetInfo().GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_TIMED_OUT {
			return fmt.Errorf("status=%s: %v", terminal.GetInfo().GetStatus(), err)
		}
		return nil
	}); err != nil {
		return err
	}
	info, outcome := terminal.Info, terminal.GetOutcome()
	want := &failurepb.Failure{
		Message: fmt.Sprintf("activity %s timeout", kind),
		FailureInfo: &failurepb.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
			TimeoutType: kind, LastHeartbeatDetails: details,
		}},
	}
	if !proto.Equal(outcome.GetFailure(), want) || !proto.Equal(info.GetLastFailure(), want) {
		return fmt.Errorf("expected %v, got outcome=%v last=%v", want, outcome.GetFailure(), info.GetLastFailure())
	}
	failure := outcome.GetFailure().GetTimeoutFailureInfo()
	if info.RunId != start.RunId || info.Attempt != 1 || info.GetCloseTime().AsTime().Before(base.Add(window-time.Millisecond)) || outcome.GetRetryState() != enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || failure.GetTimeoutType() != kind || !proto.Equal(info.GetLastFailure(), outcome.GetFailure()) || !proto.Equal(failure.GetLastHeartbeatDetails(), details) {
		return fmt.Errorf("terminal attempt=%d elapsed=%s retry=%s timeout=%s lastFailureMatch=%t checkpointMatch=%t", info.Attempt, info.GetCloseTime().AsTime().Sub(base), outcome.GetRetryState(), failure.GetTimeoutType(), proto.Equal(info.GetLastFailure(), outcome.GetFailure()), proto.Equal(failure.GetLastHeartbeatDetails(), details))
	}
	_, err = api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, TaskToken: task.TaskToken, Identity: request.Identity})
	late := serviceerror.ToStatus(err)
	missing := serviceerror.ToStatus(serviceerror.NewNotFound("activity not found for ID: " + id))
	if err == nil || !proto.Equal(late.Proto(), missing.Proto()) {
		return fmt.Errorf("late completion: got %v want %v", late.Proto(), missing.Proto())
	}
	query.IncludeLastFailure = false
	query.IncludeHeartbeatDetails = false
	again, err := api.DescribeActivityExecution(ctx, query)
	if err != nil || again.GetInfo().GetLastFailure() != nil || again.GetInfo().GetHeartbeatDetails() != nil || !proto.Equal(again.GetOutcome(), outcome) || !proto.Equal(again.GetInfo().GetCloseTime(), info.CloseTime) || again.GetInfo().GetStateTransitionCount() != info.GetStateTransitionCount() {
		return fmt.Errorf("changed after stale response: %v", err)
	}
	if swap != nil {
		return swap.verify(ctx, start.RunId, info.CloseTime.AsTime())
	}
	fmt.Printf("eager timeout=%s attempt=1 retry=%s stale=NotFound\n", kind, outcome.GetRetryState())
	return nil
}
