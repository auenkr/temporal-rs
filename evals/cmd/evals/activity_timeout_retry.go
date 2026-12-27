package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	tokens "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func standaloneTimeoutRetries(ctx context.Context, cell *restoreCluster) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || len(cell.peers) != 2 {
		return fmt.Errorf("requires isolated History on disposable Actions database")
	}
	const name = "timeout-retries"
	if err := awaitRestore(ctx, "timeout retry namespace", func(call context.Context) error {
		_, err := cell.workflow.RegisterNamespace(call, &wf.RegisterNamespaceRequest{Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)})
		return err
	}); err != nil {
		return err
	}
	var failures []error
	for _, kind := range []enums.TimeoutType{enums.TIMEOUT_TYPE_HEARTBEAT, enums.TIMEOUT_TYPE_START_TO_CLOSE} {
		if err := timeoutRetry(ctx, cell, name, kind); err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", kind, err))
		}
	}
	return errors.Join(failures...)
}

func timeoutRetry(ctx context.Context, cell *restoreCluster, name string, kind enums.TimeoutType) error {
	const window, delay = 6 * time.Second, 10 * time.Second
	client := cell.workflow
	queue := smokeStartRequest(name).TaskQueue
	queue.Name = uuid.NewString()
	req := &wf.StartActivityExecutionRequest{
		Namespace: name, ActivityId: uuid.NewString(), RequestId: uuid.NewString(), Identity: "timeout-worker",
		ActivityType: &common.ActivityType{Name: "timeout-retry"}, TaskQueue: queue, RequestEagerExecution: true,
		ScheduleToCloseTimeout: durationpb.New(3 * time.Minute), StartToCloseTimeout: durationpb.New(window),
		RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(delay), MaximumAttempts: 2},
	}
	var checkpoint *common.Payloads
	if kind == enums.TIMEOUT_TYPE_HEARTBEAT {
		req.StartToCloseTimeout = durationpb.New(time.Minute)
		req.HeartbeatTimeout = durationpb.New(window)
		checkpoint = &common.Payloads{Payloads: []*common.Payload{{Data: []byte("checkpoint")}}}
	}
	budget := os.Getenv("TIMEOUT_BUDGET") == "true"
	if budget {
		req.ScheduleToCloseTimeout = durationpb.New(14 * time.Second)
		if checkpoint != nil {
			req.StartToCloseTimeout = durationpb.New(12 * time.Second)
		}
	}
	var first *wf.PollActivityTaskQueueResponse
	if err := awaitRestore(ctx, "eager timeout attempt", func(call context.Context) error {
		start, err := client.StartActivityExecution(call, req)
		first = start.GetEagerActivityTask()
		if err != nil || first.GetAttempt() != 1 || len(first.GetTaskToken()) == 0 || first.GetStartedTime() == nil {
			return fmt.Errorf("invalid eager start: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	run := uuid.MustParse(first.ActivityRunId)
	desc := &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: req.ActivityId, RunId: first.ActivityRunId, IncludeLastFailure: true, IncludeOutcome: true, IncludeHeartbeatDetails: true}
	base := first.StartedTime.AsTime()
	if checkpoint != nil {
		_, err := client.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: first.TaskToken, Identity: req.Identity, Details: checkpoint})
		if err != nil {
			return err
		}
		beat, err := client.DescribeActivityExecution(ctx, desc)
		if err != nil || beat.GetInfo().GetTotalHeartbeatCount() != 1 || !proto.Equal(beat.GetInfo().GetHeartbeatDetails(), checkpoint) {
			return fmt.Errorf("checkpoint: %v", err)
		}
		base = beat.Info.LastHeartbeatTime.AsTime()
	}
	prior := &failure.Failure{Message: fmt.Sprintf("activity %s timeout", kind), FailureInfo: &failure.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failure.TimeoutFailureInfo{TimeoutType: kind}}}
	if budget {
		prior.GetTimeoutFailureInfo().LastHeartbeatDetails = checkpoint
		return timeoutBudget(ctx, cell, req, desc, first, prior, base.Add(window))
	}
	var due time.Time
	if err := awaitRestoreFor(ctx, 24*time.Second, "timeout backoff", func(call context.Context) error {
		resp, err := client.DescribeActivityExecution(call, desc)
		info := resp.GetInfo()
		due = info.GetNextAttemptScheduleTime().AsTime()
		end := info.GetLastAttemptCompleteTime().AsTime()
		if err != nil || info.GetAttempt() != 2 || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_SCHEDULED || info.GetCurrentRetryInterval().AsDuration() != delay || !due.Equal(end.Add(delay)) || end.Before(base.Add(window-time.Millisecond)) || !proto.Equal(info.GetLastFailure(), prior) || resp.GetOutcome() != nil {
			return fmt.Errorf("backoff attempt=%d state=%s last=%v due=%s: %v", info.GetAttempt(), info.GetRunState(), info.GetLastFailure(), due, err)
		}
		return nil
	}); err != nil {
		return err
	}
	stale := func(token []byte) error {
		before, err := standaloneRows(ctx, "global_active", run)
		if err != nil {
			return err
		}
		_, err = client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: token, Identity: req.Identity})
		if status.Code(err) != codes.NotFound || status.Convert(err).Message() != "activity not found for ID: "+req.ActivityId {
			return fmt.Errorf("late completion: %v", err)
		}
		after, err := standaloneRows(ctx, "global_active", run)
		if err != nil || before != after {
			return fmt.Errorf("late completion changed persisted state: %v", err)
		}
		return nil
	}
	if err := stale(first.TaskToken); err != nil {
		return err
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: queue, Identity: req.Identity}
	wait, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	second, err := client.PollActivityTaskQueue(wait, poll)
	var token tokens.Task
	if err != nil || proto.Unmarshal(second.GetTaskToken(), &token) != nil || token.ActivityAttemptStamp != 2 || second.GetActivityRunId() != first.ActivityRunId || second.GetAttempt() != 2 || second.GetStartedTime().AsTime().Before(due) || !proto.Equal(second.GetHeartbeatDetails(), checkpoint) {
		return fmt.Errorf("retry delivery attempt=%d stamp=%d: %v", second.GetAttempt(), token.ActivityAttemptStamp, err)
	}
	want := proto.Clone(prior).(*failure.Failure)
	want.Cause = prior
	want.GetTimeoutFailureInfo().LastHeartbeatDetails = checkpoint
	if err := awaitRestoreFor(ctx, 24*time.Second, "retry exhaustion", func(call context.Context) error {
		final, err := client.DescribeActivityExecution(call, desc)
		info := final.GetInfo()
		if err != nil || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_TIMED_OUT || info.GetAttempt() != 2 || info.GetCloseTime().AsTime().Before(second.StartedTime.AsTime().Add(window-time.Millisecond)) || final.GetOutcome().GetRetryState() != enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || !proto.Equal(final.GetOutcome().GetFailure(), want) || !proto.Equal(info.GetLastFailure(), want) {
			return fmt.Errorf("exhaustion status=%s outcome=%v last=%v: %v", info.GetStatus(), final.GetOutcome(), info.GetLastFailure(), err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := stale(second.TaskToken); err != nil {
		return err
	}
	quiet, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	timer := time.AfterFunc(5*time.Second, stop)
	defer timer.Stop()
	for quiet.Err() == nil {
		extra, err := client.PollActivityTaskQueue(quiet, poll)
		if len(extra.GetTaskToken()) != 0 || (err != nil && !(quiet.Err() == context.Canceled && status.Code(err) == codes.Canceled)) {
			return fmt.Errorf("duplicate delivery or poll error: %v", err)
		}
	}
	if ctx.Err() != nil || quiet.Err() != context.Canceled {
		return fmt.Errorf("duplicate observation interrupted")
	}
	fmt.Printf("timeout-retry=%s stamp=2 exhausted=MaximumAttemptsReached stale=NotFound duplicate=0\n", kind)
	return nil
}
