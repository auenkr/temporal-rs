package main

import (
	"context"
	"fmt"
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
	var checks []func() error
	for _, round := range []struct {
		loser, winner *restoreCluster
		owner         int
		old, new      int64
	}{{active, standby, 1, 1, 2}, {standby, active, 0, 2, 11}} {
		id := fmt.Sprintf("split-close-%d-%s", round.old, uuid.NewString())
		s, err := round.loser.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{Namespace: name, ActivityId: id, RequestId: uuid.NewString(), Identity: worker, ActivityType: &common.ActivityType{Name: "closed-fork"}, TaskQueue: held.poll.TaskQueue, StartToCloseTimeout: durationpb.New(4 * time.Minute), RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 3}, RequestEagerExecution: true})
		t := s.GetEagerActivityTask()
		if err != nil || t.GetActivityId() != id || len(t.GetTaskToken()) == 0 || t.GetActivityRunId() != s.GetRunId() || t.GetAttempt() != 1 {
			return fmt.Errorf("closed fork start: %v", err)
		}
		run := uuid.MustParse(t.ActivityRunId)
		q := &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: t.ActivityRunId, IncludeOutcome: true}
		if _, err := round.loser.activityRelay.forkActivity.next(ctx, t.ActivityRunId, round.old, 1, ""); err != nil {
			return err
		}
		if err := ack(round.winner); err != nil {
			return err
		}
		rows := func(cell *restoreCluster) (string, error) { return standaloneRows(ctx, "global_"+cell.name, run) }
		prior, err := rows(round.winner)
		if err != nil {
			return err
		}
		result := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("success-" + t.ActivityRunId)}}}
		failed := &failure.Failure{Message: "failure-" + t.ActivityRunId, FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "ClosedFork", NonRetryable: true}}}
		finish := func(cell *restoreCluster, version int64) (*pb.ChasmNode, error) {
			var err error
			if version == 2 {
				_, err = cell.workflow.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: t.TaskToken, Identity: worker, Failure: failed})
			} else {
				_, err = cell.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: t.TaskToken, Identity: worker, Result: result})
			}
			if err != nil {
				return nil, fmt.Errorf("close version %d: %w", version, err)
			}
			return cell.activityRelay.forkActivity.next(ctx, t.ActivityRunId, version, 2, "Outcome")
		}
		check := func(cell *restoreCluster, version int64, node *pb.ChasmNode) (string, error) {
			d, err := cell.workflow.DescribeActivityExecution(ctx, q)
			i, o := d.GetInfo(), d.GetOutcome()
			want := enums.ACTIVITY_EXECUTION_STATUS_COMPLETED
			retry := enums.RETRY_STATE_UNSPECIFIED
			var f *failure.Failure
			out := result
			if version == 2 {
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
