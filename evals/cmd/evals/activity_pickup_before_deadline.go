package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
)

func pickupBeforeDeadline(ctx context.Context, cell *restoreCluster, query *wf.DescribeActivityExecutionRequest, poll *wf.PollActivityTaskQueueRequest, due time.Time, original int64) error {
	open := due.Add(-4 * time.Second)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(open)):
	}
	wait, cancel := context.WithDeadline(ctx, due)
	defer cancel()
	task, err := cell.workflow.PollActivityTaskQueue(wait, poll)
	started := task.GetStartedTime().AsTime()
	if err != nil || task.GetActivityId() != query.ActivityId || task.GetActivityRunId() != query.RunId || task.GetAttempt() != 1 || len(task.GetTaskToken()) == 0 || started.Before(open) || !started.Before(due) {
		return fmt.Errorf("expected original Matching pickup in final four seconds: %v", err)
	}
	check := func() (int64, error) {
		resp, err := cell.workflow.DescribeActivityExecution(ctx, query)
		info := resp.GetInfo()
		if err != nil || info.GetRunId() != query.RunId || info.GetAttempt() != 1 || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_STARTED || !proto.Equal(info.GetLastStartedTime(), task.StartedTime) || info.GetCloseTime() != nil || info.GetLastFailure() != nil || resp.GetOutcome() != nil {
			return 0, fmt.Errorf("pickup did not remain Started: %v", err)
		}
		return int64(info.GetStateTransitionCount()), nil
	}
	before, err := check()
	if err != nil {
		return err
	}
	marker := fmt.Sprintf("pickup-wake %s %d\n", query.RunId, original)
	observe := func() (int, error) {
		log, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), "namespace-logs", cell.name+"-pickup-replacement.log"))
		return strings.Count(string(log), marker), err
	}
	if count, err := observe(); err != nil || count != 0 || !time.Now().Before(due) {
		return fmt.Errorf("missing pre-wake observation: count=%d err=%v", count, err)
	}
	if err := awaitRestoreFor(ctx, 25*time.Second, "replacement processed original pure wake", func(context.Context) error {
		count, err := observe()
		if err != nil || count != 1 {
			return fmt.Errorf("original wake count=%d: %v", count, err)
		}
		return nil
	}); err != nil {
		return err
	}
	after, err := check()
	if err != nil || before != after || time.Now().Before(due) {
		return fmt.Errorf("unexpected transition across pickup wake %d -> %d: %v", before, after, err)
	}
	if _, err := cell.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: query.Namespace, Identity: poll.Identity, TaskToken: task.TaskToken}); err != nil {
		return err
	}
	closed, err := cell.workflow.DescribeActivityExecution(ctx, query)
	info := closed.GetInfo()
	if err != nil || info.GetRunId() != query.RunId || info.GetAttempt() != 1 || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_COMPLETED || !proto.Equal(info.GetLastStartedTime(), task.StartedTime) || info.GetCloseTime() == nil || closed.GetOutcome() == nil || closed.GetOutcome().GetFailure() != nil {
		return fmt.Errorf("original worker completion not retained: %v", err)
	}
	fmt.Println("pickup-before-deadline attempt=1 original-wake=observed state=Started token=completed")
	return nil
}
