package main

import (
	"context"
	"encoding/hex"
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
	serverenums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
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
func displacedHeartbeat(ctx context.Context, cell *restoreCluster, run uuid.UUID, beat, repaired *pb.ChasmNode) error {
	db := "global_" + cell.name
	rows, err := standaloneRows(ctx, db, run)
	if err != nil {
		return err
	}
	if err := checkOutboundRow(rows, "LastHeartbeat", beat); err != nil {
		return err
	}
	query := fmt.Sprintf(`SELECT encode(state,'hex'),db_record_version FROM executions WHERE run_id=decode('%x','hex')`, run[:])
	cmd := exec.CommandContext(ctx, "psql", "-XAtc", query, "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", db)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		return err
	}
	raw, version, _ := strings.Cut(strings.TrimSpace(string(out)), "|")
	data, err := hex.DecodeString(raw)
	var state pb.WorkflowExecutionState
	wantState, wantStatus := serverenums.WORKFLOW_EXECUTION_STATE_ZOMBIE, enums.WORKFLOW_EXECUTION_STATUS_RUNNING
	if repaired != nil {
		wantState, wantStatus = serverenums.WORKFLOW_EXECUTION_STATE_COMPLETED, enums.WORKFLOW_EXECUTION_STATUS_TERMINATED
		if err := checkOutboundRow(rows, "Outcome", repaired); err != nil {
			return err
		}
	}
	if err != nil || proto.Unmarshal(data, &state) != nil || state.State != wantState || state.Status != wantStatus || version != "3" {
		return fmt.Errorf("displaced state=%v status=%v record=%s", state.State, state.Status, version)
	}
	fmt.Printf("displaced heartbeat cell=%s run=%s state=%v status=%v record=%s\n", cell.name, run, state.State, state.Status, version)
	return nil
}

func differentActivityRuns(ctx context.Context, active, standby *restoreCluster, name, ns string, held *failoverActivity, move func(int, int64) error) error {
	worker := held.poll.Identity
	receiverPID := 0
	receiverImpl := "go"
	if os.Getenv("DISPLACED_SOURCE_RESTART") == "true" {
		if os.Getenv("DISPLACED_RUST_RECEIVER") == "true" {
			receiverImpl = "rust"
		}
		receiverPID = active.peers[0].Process.Pid
		if _, err := verifiedExecutable(receiverPID, receiverImpl); err != nil {
			return err
		}
		fmt.Printf("initial displaced %s receiver pid=%d\n", receiverImpl, receiverPID)
	}
	sourcePID := 0
	if os.Getenv("DISPLACED_SOURCE") == "true" {
		sourcePID = standby.peers[0].Process.Pid
		if _, err := verifiedExecutable(sourcePID, "rust"); err != nil {
			return err
		}
	}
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
		fork := round.loser.activityRelay.forkActivity
		var beat *pb.ChasmNode
		terminalCount := int64(2)
		if os.Getenv("FAILBACK_DISPLACED") == "true" {
			terminalCount = displacedTerminal()
			for count := int64(2); count < terminalCount; count++ {
				details := &common.Payloads{Payloads: []*common.Payload{{Data: []byte(fmt.Sprintf("displaced-%s-%d", old.ActivityRunId, count))}}}
				if _, err := round.loser.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: old.TaskToken, Identity: worker, Details: details}); err != nil {
					return err
				}
				beat, err = fork.next(ctx, old.ActivityRunId, round.old, count, "LastHeartbeat")
				if err != nil {
					return err
				}
				var b activitypb.ActivityHeartbeatState
				if err := proto.Unmarshal(beat.GetData().GetData(), &b); err != nil || int64(b.TotalHeartbeatCount) != count-1 || b.RecordedTime == nil || !proto.Equal(b.Details, details) {
					return fmt.Errorf("invalid displaced heartbeat %v: %v", &b, err)
				}
			}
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
		close(fork.release)
		termination, err := fork.next(ctx, old.ActivityRunId, round.old, terminalCount, "Outcome")
		if err != nil {
			return err
		}
		var repairedRows string
		if beat != nil {
			var repaired *pb.ChasmNode
			if fork.gap {
				repaired = termination
			}
			if terminalCount == 4 {
				select {
				case ack := <-fork.checkpoint:
					fmt.Printf("displaced checkpoint run=%s ack=%d\n", old.ActivityRunId, ack)
				case <-time.After(45 * time.Second):
					return fmt.Errorf("missing displaced checkpoint")
				}
			}
			if err := awaitRestore(ctx, "displaced heartbeat", func(ctx context.Context) error {
				return displacedHeartbeat(ctx, round.winner, uuid.MustParse(old.ActivityRunId), beat, repaired)
			}); err != nil {
				return err
			}
			for cell, prior := range before {
				if got, err := current(cell, false); err != nil || got != prior {
					return fmt.Errorf("heartbeat changed current %s: %v", cell.name, err)
				}
			}
			if fork.gap {
				repairedRows, err = standaloneRows(ctx, "global_"+round.winner.name, uuid.MustParse(old.ActivityRunId))
				if err != nil {
					return err
				}
			}
			if cold := round.loser.activityRelay.cold; cold != nil {
				cold.beat.Store(beat)
				cold.outcome.Store(termination)
				checkDown := func() error {
					if receiverPID != 0 {
						if _, err := verifiedExecutable(receiverPID, receiverImpl); err != nil || active.peers[0].Process.Pid != receiverPID {
							return fmt.Errorf("receiver changed while source down: %v", err)
						}
					}
					if err := displacedHeartbeat(ctx, round.winner, uuid.MustParse(old.ActivityRunId), beat, termination); err != nil {
						return err
					}
					owner, err := activityOwner(ctx, round.winner, ns, id)
					if err != nil {
						return err
					}
					rows, err := standaloneRows(ctx, "global_"+round.winner.name, uuid.MustParse(win.ActivityRunId))
					if err != nil || owner+"\n"+rows != before[round.winner] {
						return fmt.Errorf("winner changed while receiver down: %v", err)
					}
					return nil
				}
				restartCell := round.winner
				if cold.sourceDown != nil {
					restartCell = round.loser
				}
				if err := cold.restart(ctx, restartCell, uuid.MustParse(old.ActivityRunId), repairedRows, checkDown, false); err != nil {
					return err
				}
				close(fork.terminal)
				if cold.secondDown != nil {
					select {
					case watermark := <-fork.checkpoint:
						if cold.blocked.Load() == 0 || cold.replay.Load() != cold.blocked.Load() || watermark <= cold.terminal.Load() || cold.covered.Load() != 0 {
							return fmt.Errorf("unexpected intermediate replay checkpoint %d", watermark)
						}
					case <-time.After(45 * time.Second):
						return fmt.Errorf("missing intermediate replay checkpoint")
					}
					if err := checkDown(); err != nil {
						return err
					}
					if err := cold.restart(ctx, round.winner, uuid.MustParse(old.ActivityRunId), repairedRows, checkDown, true); err != nil {
						return err
					}
				}
			} else {
				close(fork.terminal)
			}
		}
		if err := ack(round.winner); err != nil {
			return err
		}
		if cold := round.loser.activityRelay.cold; cold != nil {
			slots := cold.original.Load()
			fmt.Printf("cold displaced replay stream=%d exclusive=%d syncs=%d\n", cold.replay.Load(), cold.covered.Load(), cold.syncs.Load())
			if cold.sourceDown != nil && cold.coldBase.Load() != cold.replay.Load() {
				return fmt.Errorf("missing cold source artifact on replacement stream")
			}
			if cold.terminal.Load() <= slots.last || cold.covered.Load() <= cold.terminal.Load() || cold.replay.Load() == 0 || cold.replay.Load() == cold.blocked.Load() || cold.syncs.Load() != 1 {
				return fmt.Errorf("missing covered heartbeat verification replay or repeated repair")
			}
			if err := displacedHeartbeat(ctx, round.winner, uuid.MustParse(old.ActivityRunId), beat, termination); err != nil {
				return err
			}
		}
		wantFailure := &failure.Failure{Message: "Terminate Workflow Due To Version Conflict.", FailureInfo: &failure.Failure_TerminatedFailureInfo{TerminatedFailureInfo: &failure.TerminatedFailureInfo{Identity: "history-service"}}}
		terminated := func(cell *restoreCluster) (string, error) {
			d, err := describe(cell, old.ActivityRunId)
			i, o := d.GetInfo(), d.GetOutcome()
			if err != nil || i.GetRunId() != old.ActivityRunId || i.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_TERMINATED || i.GetCloseTime() == nil || i.GetAttempt() != 1 || o.GetRetryState() != enums.RETRY_STATE_UNSPECIFIED || !proto.Equal(o.GetFailure(), wantFailure) {
				return "", fmt.Errorf("%s old run %v outcome %v: %v", cell.name, i, o, err)
			}
			rows, err := standaloneRows(ctx, "global_"+cell.name, uuid.MustParse(old.ActivityRunId))
			if err != nil {
				return "", err
			}
			if beat != nil {
				if err := checkOutboundRow(rows, "LastHeartbeat", beat); err != nil {
					return "", err
				}
			}
			return rows, checkOutboundRow(rows, "Outcome", termination)
		}
		losers := map[*restoreCluster]string{}
		for cell, prior := range before {
			got, err := current(cell, false)
			if err != nil || got != prior {
				return fmt.Errorf("late start changed current %s: %v", cell.name, err)
			}
			losers[cell], err = terminated(cell)
			if cell == round.winner && repairedRows != "" && losers[cell] != repairedRows {
				return fmt.Errorf("terminal replay changed repaired run %s", old.ActivityRunId)
			}
			if err != nil {
				return err
			}
			fmt.Printf("runs old cell=%s run=%s exact termination, current unchanged\n", cell.name, old.ActivityRunId)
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
				if got, err := terminated(cell); err != nil || got != losers[cell] {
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
		if cold := round.loser.activityRelay.cold; cold != nil {
			if cold.syncs.Load() != 1 {
				return fmt.Errorf("repair count changed after winner completion: %d", cold.syncs.Load())
			}
			fmt.Printf("cold displaced winner completed run=%s repairs=1\n", win.ActivityRunId)
			if receiverPID != 0 {
				if _, err := verifiedExecutable(receiverPID, receiverImpl); err != nil || active.peers[0].Process.Pid != receiverPID {
					return fmt.Errorf("displaced receiver changed: %v", err)
				}
				fmt.Printf("live displaced %s receiver pid=%d\n", receiverImpl, receiverPID)
			}
			if sourcePID != 0 {
				if _, err := verifiedExecutable(sourcePID, "rust"); err != nil || standby.peers[0].Process.Pid != sourcePID {
					return fmt.Errorf("displaced source changed: %v", err)
				}
				fmt.Printf("live displaced Rust source pid=%d\n", sourcePID)
			}
		}
	}
	return nil
}
