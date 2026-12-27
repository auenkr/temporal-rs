package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func workerDelayBudget(ctx context.Context, cell *restoreCluster, req *wf.StartActivityExecutionRequest, desc *wf.DescribeActivityExecutionRequest, first *wf.PollActivityTaskQueueResponse, owner string, last *failure.Failure, checkpoint *commonpb.Payloads, recorded time.Time) error {
	client := cell.workflow
	var closed, rejected, policyDue time.Time
	terminal := func(call context.Context) error {
		resp, err := client.DescribeActivityExecution(call, desc)
		info := resp.GetInfo()
		if err != nil || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_FAILED || info.GetAttempt() != 1 || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_UNSPECIFIED || info.GetCurrentRetryInterval() != nil || info.GetNextAttemptScheduleTime() != nil {
			return fmt.Errorf("worker budget terminal %v: %v", resp, err)
		}
		if resp.GetOutcome().GetRetryState() != enums.RETRY_STATE_TIMEOUT || !proto.Equal(resp.GetOutcome().GetFailure(), last) || !proto.Equal(info.GetLastFailure(), last) || info.GetTotalHeartbeatCount() != 1 || !proto.Equal(info.GetHeartbeatDetails(), checkpoint) || !info.GetLastHeartbeatTime().AsTime().Equal(recorded) {
			return fmt.Errorf("worker budget outcome or checkpoint changed: %v", resp)
		}
		end := info.LastAttemptCompleteTime.AsTime()
		deadline := info.ScheduleTime.AsTime().Add(req.ScheduleToCloseTimeout.AsDuration())
		due := end.Add(last.GetApplicationFailureInfo().NextRetryDelay.AsDuration())
		if !closed.IsZero() && (!closed.Equal(info.CloseTime.AsTime()) || !rejected.Equal(due)) {
			return fmt.Errorf("worker budget timestamps changed: %v", info)
		}
		closed, rejected, policyDue = info.CloseTime.AsTime(), due, end.Add(req.RetryPolicy.InitialInterval.AsDuration())
		if closed.Before(recorded) || !closed.Before(policyDue) || !policyDue.Before(deadline) || !deadline.Before(rejected) {
			return fmt.Errorf("budget close=%s policy=%s deadline=%s rejected=%s", closed, policyDue, deadline, rejected)
		}
		return nil
	}
	if err := terminal(ctx); err != nil {
		return err
	}
	run := uuid.MustParse(desc.RunId)
	before, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	from, to, next := retryOwners(owner)
	if err := checkHistoryBinary(cell, from); err != nil {
		return err
	}
	if err := stopRestoreServer(cell.peers[0]); err != nil {
		return err
	}
	cell.peers[0], err = cell.launch(ctx, to, "worker-delay-budget", "history")
	if err != nil {
		return err
	}
	if err := awaitRestoreFor(ctx, time.Until(policyDue), "cold worker budget", terminal); err != nil {
		return err
	}
	if err := checkHistoryBinary(cell, to); err != nil {
		return err
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, TaskQueue: req.TaskQueue, Identity: req.Identity}
	if !time.Now().Before(policyDue) {
		return fmt.Errorf("missed policy window %s", policyDue)
	}
	if err := observeRetryQueue(ctx, cell, poll, time.Until(rejected.Add(5*time.Second))); err != nil {
		return err
	}
	_, err = client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: req.Namespace, TaskToken: first.TaskToken, Identity: req.Identity})
	if status.Code(err) != codes.NotFound || status.Convert(err).Message() != "activity not found for ID: "+req.ActivityId {
		return fmt.Errorf("late completion: %v", err)
	}
	if err := terminal(ctx); err != nil {
		return err
	}
	after, err := standaloneRows(ctx, "global_active", run)
	if err != nil || before != after {
		return fmt.Errorf("worker budget rows changed: %v", err)
	}
	fmt.Printf("worker close=%s policy=%s rejected=%s observed=%s\n", closed, policyDue, rejected, time.Now())
	fmt.Printf("worker-budget=%s->%s status=Failed retry=Timeout checkpoint=1 stale=NotFound redelivery=0\n", owner, next)
	return nil
}

func timeoutBudget(ctx context.Context, cell *restoreCluster, req *wf.StartActivityExecutionRequest, desc *wf.DescribeActivityExecutionRequest, first *wf.PollActivityTaskQueueResponse, last *failure.Failure, earliest time.Time) error {
	client := cell.workflow
	kind := last.GetTimeoutFailureInfo().GetTimeoutType()
	want := proto.Clone(last).(*failure.Failure)
	want.Message = common.FailureReasonActivityRetryScheduleToCloseTimeout
	want.GetTimeoutFailureInfo().TimeoutType = enums.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE
	var terminal *wf.DescribeActivityExecutionResponse
	var rejected time.Time
	if err := awaitRestoreFor(ctx, 20*time.Second, "retry prevented by remaining budget", func(call context.Context) error {
		resp, err := client.DescribeActivityExecution(call, desc)
		info := resp.GetInfo()
		if err != nil || info.GetRunId() != desc.RunId || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_TIMED_OUT || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_UNSPECIFIED || info.GetAttempt() != 1 || info.GetCurrentRetryInterval() != nil || info.GetNextAttemptScheduleTime() != nil {
			return fmt.Errorf("terminal attempt=%d status=%s state=%s: %v", info.GetAttempt(), info.GetStatus(), info.GetRunState(), err)
		}
		closed := info.GetCloseTime().AsTime()
		deadline := info.GetScheduleTime().AsTime().Add(req.ScheduleToCloseTimeout.AsDuration())
		rejected = info.GetLastAttemptCompleteTime().AsTime().Add(req.RetryPolicy.InitialInterval.AsDuration())
		if closed.Before(earliest.Add(-time.Millisecond)) || !closed.Before(deadline) || !rejected.After(deadline) || !time.Now().Before(rejected) {
			return fmt.Errorf("invalid budget close=%s deadline=%s rejected=%s", closed, deadline, rejected)
		}
		if resp.GetOutcome().GetRetryState() != enums.RETRY_STATE_TIMEOUT || !proto.Equal(resp.GetOutcome().GetFailure(), want) || !proto.Equal(info.GetLastFailure(), last) || !proto.Equal(info.GetHeartbeatDetails(), last.GetTimeoutFailureInfo().GetLastHeartbeatDetails()) {
			return fmt.Errorf("budget outcome=%v last=%v", resp.GetOutcome(), info.GetLastFailure())
		}
		terminal = resp
		return nil
	}); err != nil {
		return err
	}
	run := uuid.MustParse(desc.RunId)
	before, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	_, err = client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: req.Namespace, TaskToken: first.TaskToken, Identity: req.Identity})
	if status.Code(err) != codes.NotFound || status.Convert(err).Message() != "activity not found for ID: "+req.ActivityId {
		return fmt.Errorf("late completion: %v", err)
	}
	if !time.Now().Before(rejected) {
		return fmt.Errorf("missed rejected retry window")
	}
	quiet, stop := context.WithTimeout(ctx, 35*time.Second)
	defer stop()
	until := rejected.Add(5 * time.Second)
	timer := time.AfterFunc(time.Until(until), stop)
	defer timer.Stop()
	poll := &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, TaskQueue: req.TaskQueue, Identity: req.Identity}
	for quiet.Err() == nil {
		extra, err := client.PollActivityTaskQueue(quiet, poll)
		if len(extra.GetTaskToken()) != 0 || (err != nil && !(quiet.Err() == context.Canceled && status.Code(err) == codes.Canceled)) {
			return fmt.Errorf("late retry attempt=%d poll error=%v", extra.GetAttempt(), err)
		}
	}
	if ctx.Err() != nil || quiet.Err() != context.Canceled || time.Now().Before(until) {
		return fmt.Errorf("interrupted before rejected retry observation ended")
	}
	again, err := client.DescribeActivityExecution(ctx, desc)
	if err != nil || !proto.Equal(again.GetOutcome(), terminal.GetOutcome()) || !proto.Equal(again.GetInfo(), terminal.GetInfo()) {
		return fmt.Errorf("terminal state changed after rejected retry: %v", err)
	}
	after, err := standaloneRows(ctx, "global_active", run)
	if err != nil || after != before {
		return fmt.Errorf("persisted terminal rows changed: %v", err)
	}
	fmt.Printf("timeout-budget=%s attempt=1 retry=Timeout outcome=ScheduleToClose stale=NotFound redelivery=0\n", kind)
	return nil
}
