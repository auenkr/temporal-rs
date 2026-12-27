package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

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
