package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const pickupOverdueMargin = 3 * time.Second

func standaloneScheduleToStart(ctx context.Context, cell *restoreCluster) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || len(cell.peers) != 2 {
		return fmt.Errorf("requires isolated History on disposable Actions database")
	}
	const name = "no-worker-timeout"
	window := 8 * time.Second
	swap := os.Getenv("TIMEOUT_TAKEOVER") == "true"
	if swap {
		window = 40 * time.Second
	}
	client := cell.workflow
	if err := awaitRestore(ctx, "no-worker namespace", func(call context.Context) error {
		_, err := client.RegisterNamespace(call, &wf.RegisterNamespaceRequest{Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)})
		return err
	}); err != nil {
		return err
	}
	queue := smokeStartRequest(name).TaskQueue
	queue.Name = uuid.NewString()
	req := &wf.StartActivityExecutionRequest{
		Namespace: name, ActivityId: uuid.NewString(), RequestId: uuid.NewString(), Identity: "no-worker",
		ActivityType: &common.ActivityType{Name: "unclaimed"}, TaskQueue: queue,
		ScheduleToStartTimeout: durationpb.New(window), ScheduleToCloseTimeout: durationpb.New(2 * time.Minute),
		StartToCloseTimeout: durationpb.New(time.Minute),
		RetryPolicy:         &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 3},
	}
	var start *wf.StartActivityExecutionResponse
	if err := awaitRestore(ctx, "scheduled without a poller", func(call context.Context) error {
		var err error
		start, err = client.StartActivityExecution(call, req)
		return err
	}); err != nil {
		return err
	}
	if start.GetEagerActivityTask() != nil || start.GetRunId() == "" {
		return fmt.Errorf("expected non-eager activity")
	}
	run := uuid.MustParse(start.RunId)
	query := &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: req.ActivityId, RunId: start.RunId, IncludeOutcome: true, IncludeLastFailure: true}
	initial, err := client.DescribeActivityExecution(ctx, query)
	info := initial.GetInfo()
	if err != nil || info.GetRunId() != start.RunId || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_SCHEDULED || info.GetAttempt() != 1 || info.GetLastStartedTime() != nil || info.GetScheduleToStartTimeout().AsDuration() != window || info.GetRetryPolicy().GetMaximumAttempts() != 3 || initial.GetOutcome() != nil {
		return fmt.Errorf("initial state=%s attempt=%d: %v", info.GetRunState(), info.GetAttempt(), err)
	}
	due := info.ScheduleTime.AsTime().Add(window)
	overdue := os.Getenv("PICKUP_OVERDUE") == "true"
	if overdue {
		if !swap {
			return fmt.Errorf("overdue pickup requires replacement")
		}
		db := &workerCluster{restoreCluster: cell}
		sql := fmt.Sprintf(`SELECT (SELECT count(*) FROM tasks WHERE position(convert_to('%[1]s','UTF8') IN task_queue_id)>0)
            + (SELECT count(*) FROM tasks_v2 WHERE position(convert_to('%[1]s','UTF8') IN task_queue_id)>0)`, uuid.MustParse(queue.Name))
		if err := awaitRestoreFor(ctx, 15*time.Second, "one stored Matching task before shutdown", func(call context.Context) error {
			rows, err := db.sql(call, sql)
			if err != nil || rows != "1" {
				return fmt.Errorf("stored Matching count=%q: %v", rows, err)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	expiryWait := 25 * time.Second
	if swap {
		if err := swapWaitingActivity(ctx, cell, query, due, window); err != nil {
			return err
		}
		if overdue {
			expiryWait = 60 * time.Second
		} else {
			expiryWait += time.Until(due)
		}
	}
	want := &failure.Failure{Message: "activity ScheduleToStart timeout", FailureInfo: &failure.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failure.TimeoutFailureInfo{TimeoutType: enums.TIMEOUT_TYPE_SCHEDULE_TO_START}}}
	var terminal *wf.DescribeActivityExecutionResponse
	if err := awaitRestoreFor(ctx, expiryWait, "unclaimed activity expired", func(call context.Context) error {
		resp, err := client.DescribeActivityExecution(call, query)
		state := resp.GetInfo()
		if err != nil || state.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_TIMED_OUT || state.GetRunState() != enums.PENDING_ACTIVITY_STATE_UNSPECIFIED || state.GetAttempt() != 1 || state.GetRunId() != start.RunId || state.GetCloseTime().AsTime().Before(due.Add(-time.Millisecond)) || state.GetLastStartedTime() != nil || state.GetLastAttemptCompleteTime() != nil || state.GetLastFailure() != nil || state.GetNextAttemptScheduleTime() != nil || state.GetCurrentRetryInterval() != nil || resp.GetOutcome().GetRetryState() != enums.RETRY_STATE_TIMEOUT || !proto.Equal(resp.GetOutcome().GetFailure(), want) {
			return fmt.Errorf("unclaimed status=%s state=%s attempt=%d started=%v complete=%v last=%v outcome=%v: %v", state.GetStatus(), state.GetRunState(), state.GetAttempt(), state.GetLastStartedTime(), state.GetLastAttemptCompleteTime(), state.GetLastFailure(), resp.GetOutcome(), err)
		}
		if overdue && state.GetCloseTime().AsTime().Before(due.Add(pickupOverdueMargin)) {
			return fmt.Errorf("closed before replacement: %v", state.GetCloseTime())
		}
		terminal = resp
		return nil
	}); err != nil {
		return err
	}
	before, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: queue, Identity: "late-worker"}
	quiet, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	timer := time.AfterFunc(5*time.Second, stop)
	defer timer.Stop()
	for quiet.Err() == nil {
		task, err := client.PollActivityTaskQueue(quiet, poll)
		if len(task.GetTaskToken()) != 0 || (err != nil && !(quiet.Err() == context.Canceled && status.Code(err) == codes.Canceled)) {
			return fmt.Errorf("late delivery attempt=%d: %v", task.GetAttempt(), err)
		}
	}
	if ctx.Err() != nil || quiet.Err() != context.Canceled {
		return fmt.Errorf("late poll interrupted")
	}
	fresh := proto.Clone(req).(*wf.StartActivityExecutionRequest)
	fresh.ActivityId, fresh.RequestId = uuid.NewString(), uuid.NewString()
	fresh.ScheduleToStartTimeout = durationpb.New(30 * time.Second)
	accepted, err := client.StartActivityExecution(ctx, fresh)
	if err != nil || accepted.GetRunId() == "" || accepted.GetEagerActivityTask() != nil {
		return fmt.Errorf("fresh dispatch: %v", err)
	}
	wait, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	task, err := client.PollActivityTaskQueue(wait, poll)
	if err != nil || task.GetActivityId() != fresh.ActivityId || task.GetActivityRunId() != accepted.RunId || task.GetAttempt() != 1 || len(task.GetTaskToken()) == 0 {
		return fmt.Errorf("expected only fresh task after expiry: %v", err)
	}
	if _, err := client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, Identity: poll.Identity, TaskToken: task.TaskToken}); err != nil {
		return err
	}
	again, err := client.DescribeActivityExecution(ctx, query)
	if err != nil || !proto.Equal(again.GetOutcome(), terminal.Outcome) || !proto.Equal(again.GetInfo().GetCloseTime(), terminal.Info.CloseTime) || again.GetInfo().GetStateTransitionCount() != terminal.Info.StateTransitionCount || again.GetInfo().GetLastStartedTime() != nil {
		return fmt.Errorf("late worker changed terminal state: %v", err)
	}
	after, err := standaloneRows(ctx, "global_active", run)
	if err != nil || after != before {
		return fmt.Errorf("late worker changed expired CHASM rows: %v", err)
	}
	fmt.Println("schedule-to-start attempt=1 started=0 retry=Timeout late=0 fresh=completed")
	return nil
}
