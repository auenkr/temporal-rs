package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func activityOwner(ctx context.Context, cell *restoreCluster, ns, id string) (string, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", "global_"+cell.name, "-v", "ns="+ns, "-v", "id="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT encode(run_id,'hex'),last_write_version,state,status,xmin FROM current_chasm_executions WHERE namespace_id=decode(replace(:'ns','-',''),'hex') AND business_id=:'id';`)
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}
func differentActivityRuns(ctx context.Context, active, standby *restoreCluster, name, ns string, held *failoverActivity, move func(int, int64) error) error {
	worker := held.poll.Identity
	previousClosed := os.Getenv("FAILBACK_CLOSED_RUN") == "true"
	ack := func(target *restoreCluster) error {
		return waitForReplicationAcks(ctx, target.name, time.Time{}, time.Time{})
	}
	var checks []func() error
	for _, round := range []struct {
		loser, winner *restoreCluster
		owner         int
		old, new      int64
	}{{active, standby, 1, 1, 2}, {standby, active, 0, 2, 11}} {
		id := fmt.Sprintf("split-runs-%d-%s", round.old, uuid.NewString())
		start := func(cell *restoreCluster, version int64) (*wf.PollActivityTaskQueueResponse, error) {
			s, err := cell.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{Namespace: name, ActivityId: id, RequestId: uuid.NewString(), Identity: worker, ActivityType: &common.ActivityType{Name: "run-conflict"}, TaskQueue: held.poll.TaskQueue, StartToCloseTimeout: durationpb.New(4 * time.Minute), RequestEagerExecution: true})
			t := s.GetEagerActivityTask()
			if err != nil || t.GetActivityId() != id || len(t.GetTaskToken()) == 0 || t.GetActivityRunId() != s.GetRunId() || t.GetAttempt() != 1 {
				return nil, fmt.Errorf("start %s: %v", id, err)
			}
			_, err = cell.activityRelay.forkActivity.next(ctx, t.ActivityRunId, version, 1, "")
			return t, err
		}
		old, err := start(round.loser, round.old)
		if err != nil {
			return err
		}
		previousResult := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("previous-" + old.ActivityRunId)}}}
		var previousRows string
		if previousClosed {
			if _, err := round.loser.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: old.TaskToken, Identity: worker, Result: previousResult}); err != nil {
				return fmt.Errorf("close previous run: %w", err)
			}
			previousRows, err = standaloneRows(ctx, "global_"+round.loser.name, uuid.MustParse(old.ActivityRunId))
			if err != nil || previousRows == "" {
				return fmt.Errorf("snapshot previous run: %v", err)
			}
			fmt.Printf("runs previous completed before promotion run=%s version=%d\n", old.ActivityRunId, round.old)
		}
		if owner, err := activityOwner(ctx, round.winner, ns, id); err != nil || owner != "" {
			return fmt.Errorf("held start escaped %s %v", owner, err)
		}
		if err := move(round.owner, round.new); err != nil {
			return err
		}
		win, err := start(round.winner, round.new)
		if err != nil {
			return err
		}
		if win.ActivityRunId == old.ActivityRunId {
			return fmt.Errorf("same run")
		}
		fmt.Printf("runs old=%s winner=%s version=%d\n", old.ActivityRunId, win.ActivityRunId, round.new)
		if err := ack(round.loser); err != nil {
			return err
		}
		describe := func(cell *restoreCluster, run string) (*wf.DescribeActivityExecutionResponse, error) {
			return cell.workflow.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: run, IncludeOutcome: true})
		}
		result := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("winner-" + win.ActivityRunId)}}}
		current := func(cell *restoreCluster, closed bool) (string, error) {
			owner, err := activityOwner(ctx, cell, ns, id)
			if err != nil || !strings.HasPrefix(owner, fmt.Sprintf("%s|%d|", strings.ReplaceAll(win.ActivityRunId, "-", ""), round.new)) {
				return "", fmt.Errorf("%s unexpected current %s: %v", cell.name, owner, err)
			}
			want := enums.ACTIVITY_EXECUTION_STATUS_RUNNING
			if closed {
				want = enums.ACTIVITY_EXECUTION_STATUS_COMPLETED
			}
			for _, run := range []string{"", win.ActivityRunId} {
				d, err := describe(cell, run)
				if err != nil || d.GetInfo().GetRunId() != win.ActivityRunId || d.GetInfo().GetStatus() != want || (closed && !proto.Equal(d.GetOutcome().GetResult(), result)) {
					return "", fmt.Errorf("%s current query %q: %v %v", cell.name, run, d, err)
				}
			}
			rows, err := standaloneRows(ctx, "global_"+cell.name, uuid.MustParse(win.ActivityRunId))
			fmt.Printf("runs current cell=%s row=%s closed=%t\n", cell.name, owner, closed)
			return owner + "\n" + rows, err
		}
		before := map[*restoreCluster]string{}
		for _, cell := range []*restoreCluster{active, standby} {
			r, err := current(cell, false)
			if err != nil {
				return err
			}
			before[cell] = r
		}
		close(round.loser.activityRelay.forkActivity.release)
		outcome, err := round.loser.activityRelay.forkActivity.next(ctx, old.ActivityRunId, round.old, 2, "Outcome")
		if err != nil {
			return err
		}
		if err := ack(round.winner); err != nil {
			return err
		}
		wantFailure := &failure.Failure{Message: "Terminate Workflow Due To Version Conflict.", FailureInfo: &failure.Failure_TerminatedFailureInfo{TerminatedFailureInfo: &failure.TerminatedFailureInfo{Identity: "history-service"}}}
		previous := func(cell *restoreCluster) (string, error) {
			d, err := describe(cell, old.ActivityRunId)
			i, o := d.GetInfo(), d.GetOutcome()
			valid := i.GetStatus() == enums.ACTIVITY_EXECUTION_STATUS_TERMINATED && proto.Equal(o.GetFailure(), wantFailure)
			if previousClosed {
				valid = i.GetStatus() == enums.ACTIVITY_EXECUTION_STATUS_COMPLETED && proto.Equal(o.GetResult(), previousResult) && o.GetFailure() == nil
			}
			if err != nil || i.GetRunId() != old.ActivityRunId || !valid || i.GetCloseTime() == nil || i.GetAttempt() != 1 || o.GetRetryState() != enums.RETRY_STATE_UNSPECIFIED {
				return "", fmt.Errorf("%s old run %v outcome %v: %v", cell.name, i, o, err)
			}
			rows, err := standaloneRows(ctx, "global_"+cell.name, uuid.MustParse(old.ActivityRunId))
			if err != nil {
				return "", err
			}
			if previousClosed && cell == round.loser && rows != previousRows {
				return "", fmt.Errorf("replacement rewrote completed run %s", old.ActivityRunId)
			}
			return rows, checkOutboundRow(rows, "Outcome", outcome)
		}
		losers := map[*restoreCluster]string{}
		for cell, prior := range before {
			got, err := current(cell, false)
			if err != nil || got != prior {
				return fmt.Errorf("late start changed current %s: %v", cell.name, err)
			}
			losers[cell], err = previous(cell)
			if err != nil {
				return err
			}
			fmt.Printf("runs old cell=%s run=%s previousClosed=%t exact outcome, current unchanged\n", cell.name, old.ActivityRunId, previousClosed)
		}
		_, err = round.winner.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: win.TaskToken, Identity: worker, Result: result})
		if err != nil {
			return err
		}
		if _, err := round.winner.activityRelay.forkActivity.next(ctx, win.ActivityRunId, round.new, 2, "Outcome"); err != nil {
			return err
		}
		if err := ack(round.loser); err != nil {
			return err
		}
		checks = append(checks, func() error {
			for _, cell := range []*restoreCluster{active, standby} {
				if got, err := previous(cell); err != nil || got != losers[cell] {
					return fmt.Errorf("displaced run changed on %s: %v", cell.name, err)
				}
				if _, err := current(cell, true); err != nil {
					return err
				}
			}
			return nil
		})
		for _, check := range checks {
			if err := check(); err != nil {
				return err
			}
		}
	}
	return nil
}
