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
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Close the same eager run independently on each side of a native handoff.
func closedActivityFork(ctx context.Context, active, standby *restoreCluster, name string, held *failoverActivity, move func(int, int64) error) error {
	worker := held.poll.Identity
	ack := func(target *restoreCluster) error {
		return waitForReplicationAcks(ctx, target.name, time.Time{}, time.Time{})
	}
	type conflict struct {
		loser, winner *restoreCluster
		owner         int
		old, new      int64
	}
	rounds := []conflict{{active, standby, 1, 1, 2}, {standby, active, 0, 2, 11}}
	cancelTimeout := os.Getenv("FAILBACK_CANCEL_TIMEOUT") == "true"
	count := int64(2)
	start := func(source, target *restoreCluster, version, losingVersion int64, timeout time.Duration) (*wf.PollActivityTaskQueueResponse, error) {
		id := fmt.Sprintf("split-close-%d-%s", losingVersion, uuid.NewString())
		if cancelTimeout {
			id = fmt.Sprintf("split-close-%d-cancel-timeout-%s", losingVersion, uuid.NewString())
		}
		request := &wf.StartActivityExecutionRequest{Namespace: name, ActivityId: id, RequestId: uuid.NewString(), Identity: worker, ActivityType: &common.ActivityType{Name: "closed-fork"}, TaskQueue: held.poll.TaskQueue, StartToCloseTimeout: durationpb.New(timeout), RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 3}, RequestEagerExecution: true}
		if cancelTimeout {
			request.ScheduleToCloseTimeout = durationpb.New(5 * time.Minute)
		}
		s, err := source.workflow.StartActivityExecution(ctx, request)
		t := s.GetEagerActivityTask()
		if err != nil || t.GetActivityId() != id || len(t.GetTaskToken()) == 0 || t.GetActivityRunId() != s.GetRunId() || t.GetAttempt() != 1 {
			return nil, fmt.Errorf("closed fork start: %v", err)
		}
		if _, err := source.activityRelay.forkActivity.next(ctx, t.ActivityRunId, version, 1, ""); err != nil {
			return nil, err
		}
		if err := ack(target); err != nil {
			return nil, err
		}
		if cancelTimeout {
			_, err := source.workflow.RequestCancelActivityExecution(ctx, &wf.RequestCancelActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: t.ActivityRunId, Identity: "requester", RequestId: uuid.NewString(), Reason: "closed fork"})
			if err != nil {
				return nil, err
			}
			if _, err := source.activityRelay.forkActivity.next(ctx, t.ActivityRunId, version, 2, ""); err != nil {
				return nil, err
			}
			if err := ack(target); err != nil {
				return nil, err
			}
		}
		return t, nil
	}
	var later *wf.PollActivityTaskQueueResponse
	if cancelTimeout {
		count = 3
		rounds = []conflict{{standby, active, 0, 2, 11}}
		if err := move(1, 2); err != nil {
			return err
		}
		if os.Getenv("TIMEOUT_WINS") == "true" {
			rounds = []conflict{{active, standby, 1, 11, 12}}
			var err error
			later, err = start(standby, active, 2, 11, 14*time.Second)
			if err != nil {
				return err
			}
			if err := move(0, 11); err != nil {
				return err
			}
		}
	}
	var checks []func() error
	for _, round := range rounds {
		t := later
		if !cancelTimeout || round.old == 2 {
			timeout := 4 * time.Minute
			if cancelTimeout {
				timeout = 15 * time.Second
			}
			var err error
			t, err = start(round.loser, round.winner, round.old, round.old, timeout)
			if err != nil {
				return err
			}
		}
		run := uuid.MustParse(t.ActivityRunId)
		q := &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: t.ActivityId, RunId: t.ActivityRunId, IncludeOutcome: true}
		rows := func(cell *restoreCluster) (string, error) { return standaloneRows(ctx, "global_"+cell.name, run) }
		prior, err := rows(round.winner)
		if err != nil {
			return err
		}
		result := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("success-" + t.ActivityRunId)}}}
		failed := &failure.Failure{Message: "failure-" + t.ActivityRunId, FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "ClosedFork", NonRetryable: true}}}
		finish := func(cell *restoreCluster, version int64) (*pb.ChasmNode, error) {
			var err error
			if cancelTimeout {
				if cell == active {
					_, err = cell.workflow.RespondActivityTaskCanceled(ctx, &wf.RespondActivityTaskCanceledRequest{Namespace: name, TaskToken: t.TaskToken, Identity: worker, Details: result})
				}
			} else if version == 2 {
				_, err = cell.workflow.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: t.TaskToken, Identity: worker, Failure: failed})
			} else {
				_, err = cell.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: t.TaskToken, Identity: worker, Result: result})
			}
			if err != nil {
				return nil, fmt.Errorf("close version %d: %w", version, err)
			}
			return cell.activityRelay.forkActivity.next(ctx, t.ActivityRunId, version, count, "Outcome")
		}
		check := func(cell *restoreCluster, version int64, node *pb.ChasmNode) (string, error) {
			d, err := cell.workflow.DescribeActivityExecution(ctx, q)
			i, o := d.GetInfo(), d.GetOutcome()
			want := enums.ACTIVITY_EXECUTION_STATUS_COMPLETED
			retry := enums.RETRY_STATE_UNSPECIFIED
			var f *failure.Failure
			out := result
			if cancelTimeout && version == 11 {
				want = enums.ACTIVITY_EXECUTION_STATUS_CANCELED
				f = &failure.Failure{Message: "Activity canceled", FailureInfo: &failure.Failure_CanceledFailureInfo{CanceledFailureInfo: &failure.CanceledFailureInfo{Identity: "requester", Details: result}}}
				out = nil
			} else if cancelTimeout {
				want = enums.ACTIVITY_EXECUTION_STATUS_TIMED_OUT
				retry = enums.RETRY_STATE_CANCEL_REQUESTED
				kind := enums.TIMEOUT_TYPE_START_TO_CLOSE
				f = &failure.Failure{Message: fmt.Sprintf("activity %v timeout", kind), FailureInfo: &failure.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failure.TimeoutFailureInfo{TimeoutType: kind}}}
				out = nil
			} else if version == 2 {
				want = enums.ACTIVITY_EXECUTION_STATUS_FAILED
				retry = enums.RETRY_STATE_NON_RETRYABLE_FAILURE
				f = failed
				out = nil
			}
			if err != nil || i.GetRunId() != t.ActivityRunId || i.GetStatus() != want || i.GetCloseTime() == nil || i.GetAttempt() != 1 || o.GetRetryState() != retry || !proto.Equal(o.GetFailure(), f) || !proto.Equal(o.GetResult(), out) {
				return "", fmt.Errorf("%s expected %s at version %d got %v: %v", cell.name, want, version, d, err)
			}
			r, err := rows(cell)
			if err != nil {
				return "", err
			}
			fmt.Printf("closed fork cell=%s run=%s version=%d status=%s retry=%s\n", cell.name, run, version, want, retry)
			return r, checkOutboundRow(r, "Outcome", node)
		}
		losing, err := finish(round.loser, round.old)
		if err != nil {
			return err
		}
		if _, err := check(round.loser, round.old, losing); err != nil {
			return err
		}
		if got, err := rows(round.winner); err != nil || got != prior {
			return fmt.Errorf("losing outcome escaped: %v", err)
		}
		fmt.Printf("closed fork run=%s durable loser=%d receiver unchanged\n", run, round.old)
		if err := move(round.owner, round.new); err != nil {
			return err
		}
		winning, err := finish(round.winner, round.new)
		if err != nil {
			return err
		}
		if err := ack(round.loser); err != nil {
			return err
		}
		before := map[*restoreCluster]string{}
		for _, cell := range []*restoreCluster{active, standby} {
			r, err := check(cell, round.new, winning)
			if err != nil {
				return err
			}
			before[cell] = r
		}
		fmt.Printf("closed fork run=%s winner=%d durable on both before release\n", run, round.new)
		close(round.loser.activityRelay.forkActivity.release)
		if err := ack(round.winner); err != nil {
			return err
		}
		checks = append(checks, func() error {
			for cell, want := range before {
				got, err := check(cell, round.new, winning)
				if err != nil || got != want {
					return fmt.Errorf("late close changed %s: %v", cell.name, err)
				}
			}
			fmt.Printf("closed fork run=%s winner=%d unchanged after late loser=%d\n", run, round.new, round.old)
			return nil
		})
		for _, verify := range checks {
			if err := verify(); err != nil {
				return err
			}
		}
	}
	return nil
}
