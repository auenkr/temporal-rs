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
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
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
			if beat != nil {
				if err := checkOutboundRow(rows, "LastHeartbeat", beat); err != nil {
					return "", err
				}
			}
			if previousClosed && cell == round.loser && rows != previousRows {
				return "", fmt.Errorf("replacement rewrote completed run %s", old.ActivityRunId)
			}
			return rows, checkOutboundRow(rows, "Outcome", termination)
		}
		losers := map[*restoreCluster]string{}
		for cell, prior := range before {
			got, err := current(cell, false)
			if err != nil || got != prior {
				return fmt.Errorf("late start changed current %s: %v", cell.name, err)
			}
			losers[cell], err = previous(cell)
			if cell == round.winner && repairedRows != "" && losers[cell] != repairedRows {
				return fmt.Errorf("terminal replay changed repaired run %s", old.ActivityRunId)
			}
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

// Both real starts come from the same promoted Go shard. The relay observes
// unmodified frames and the previous run is closed on both cells before reuse.
func runningClockCase(boundary string) bool {
	return boundary == "running" || strings.HasPrefix(boundary, "late") || strings.HasPrefix(boundary, "running-")
}

func activityRunClock(ctx context.Context, source, target *restoreCluster, name, ns string, held *failoverActivity) error {
	id := "split-runs-clock-" + uuid.NewString()
	worker := held.poll.Identity
	fork := source.activityRelay.forkActivity
	cells := []*restoreCluster{source, target}
	clock := func(cell *restoreCluster, run string) (int64, error) {
		key := uuid.MustParse(run)
		query := fmt.Sprintf(`SELECT encode(data,'hex') FROM executions WHERE run_id=decode('%x','hex')`, key[:])
		cmd := exec.CommandContext(ctx, "psql", "-XAtc", query, "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", "global_"+cell.name)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		out, err := cmd.CombinedOutput()
		if err != nil {
			return 0, fmt.Errorf("read execution: %s %w", out, err)
		}
		raw, err := hex.DecodeString(strings.TrimSpace(string(out)))
		var info pb.WorkflowExecutionInfo
		if err != nil || proto.Unmarshal(raw, &info) != nil || info.LastRunningClock <= 0 {
			return 0, fmt.Errorf("missing clock cell=%s run=%s", cell.name, run)
		}
		return info.LastRunningClock, nil
	}
	var first string
	boundary := os.Getenv("CLOCK_BOUNDARY")
	var previousClock, firstClock int64
	var firstOutcome *pb.ChasmNode
	losing := strings.HasPrefix(boundary, "running-")
	previous := map[*restoreCluster]string{}
	for round := 1; round <= 2; round++ {
		if round == 2 && (boundary == "equal" || boundary == "older" || losing) {
			incoming := previousClock
			if strings.HasSuffix(boundary, "older") {
				incoming--
			}
			fork.clock.Store(&clockOverride{id: id, clock: incoming})
		}
		s, err := source.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{
			Namespace: name, ActivityId: id, RequestId: uuid.NewString(), Identity: worker,
			ActivityType: &common.ActivityType{Name: "run-clock"}, TaskQueue: held.poll.TaskQueue,
			StartToCloseTimeout: durationpb.New(4 * time.Minute), RequestEagerExecution: true,
			IdReusePolicy: enums.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		})
		t := s.GetEagerActivityTask()
		run := s.GetRunId()
		if err != nil || run == "" || run == first || t.GetActivityRunId() != run || t.GetActivityId() != id || t.GetAttempt() != 1 || len(t.GetTaskToken()) == 0 {
			return fmt.Errorf("clock start %d run=%s: %v", round, run, err)
		}
		result := &common.Payloads{Payloads: []*common.Payload{{Data: []byte(run)}}}
		for count := int64(1); count <= 2; count++ {
			path := ""
			status := enums.ACTIVITY_EXECUTION_STATUS_RUNNING
			if count == 2 {
				if boundary == "late-cancel" && round == 1 {
					_, err := source.workflow.RequestCancelActivityExecution(ctx, &wf.RequestCancelActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: run, RequestId: uuid.NewString(), Identity: "requester", Reason: "late"})
					if err != nil {
						return err
					}
					if _, err := fork.next(ctx, run, 2, 2, ""); err != nil {
						return err
					}
					if err := waitForReplicationAcks(ctx, target.name, time.Time{}, time.Time{}); err != nil {
						return err
					}
					previous[target], err = standaloneRows(ctx, "global_"+target.name, uuid.MustParse(run))
					if err != nil || !strings.HasSuffix(previous[target], "\n3\n") {
						return fmt.Errorf("cancel request not stored: %v", err)
					}
				}
				if runningClockCase(boundary) && round == 1 {
					if fork.firstStart == nil {
						return fmt.Errorf("missing first start")
					}
					fork.clock.Store(&clockOverride{id: id, prior: fork.firstStart})
				}
				path = "Outcome"
				status = enums.ACTIVITY_EXECUTION_STATUS_COMPLETED
				switch boundary {
				case "late-termination":
					status = enums.ACTIVITY_EXECUTION_STATUS_TERMINATED
					_, err = source.workflow.TerminateActivityExecution(ctx, &wf.TerminateActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: run, Identity: "operator", Reason: "terminate-" + run, RequestId: uuid.NewString()})
				case "late-failure":
					status = enums.ACTIVITY_EXECUTION_STATUS_FAILED
					failed := &failure.Failure{Message: "terminal-" + run, FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{NonRetryable: true, Type: "Late", Details: result}}}
					_, err = source.workflow.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, Identity: worker, TaskToken: t.TaskToken, Failure: failed})
				case "late-cancel":
					status = enums.ACTIVITY_EXECUTION_STATUS_CANCELED
					_, err = source.workflow.RespondActivityTaskCanceled(ctx, &wf.RespondActivityTaskCanceledRequest{Namespace: name, Identity: worker, TaskToken: t.TaskToken, Details: result})
				default:
					_, err = source.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, Identity: worker, TaskToken: t.TaskToken, Result: result})
				}
				if err != nil {
					return err
				}
			}
			transition := count
			if boundary == "late-cancel" && count == 2 {
				transition = 3
			}
			node, err := fork.next(ctx, run, 2, transition, path)
			if err != nil {
				return err
			}
			value, err := clock(source, run)
			fmt.Printf("clock run=%s round=%d version=2 transition=%d clock=%d prior=%d\n", run, round, transition, value, previousClock)
			if err != nil || value <= previousClock {
				return fmt.Errorf("expected newer clock: %v", err)
			}
			if err := waitForReplicationAcks(ctx, target.name, time.Time{}, time.Time{}); err != nil {
				return err
			}
			fork.clock.Store(nil)
			if round == 1 && count == 1 {
				firstClock = value
			}
			if round == 2 && (boundary == "equal" || boundary == "older" || runningClockCase(boundary)) {
				if boundary != "running" && !strings.HasPrefix(boundary, "late") {
					want := previousClock
					if strings.HasSuffix(boundary, "older") {
						want--
					}
					if got, err := clock(target, run); err != nil || got != want {
						return fmt.Errorf("injected clock got %d want %d: %v", got, want, err)
					}
				}
				if strings.HasPrefix(boundary, "late") {
					if err := clockDecision(ctx, target, ns, id, first, run, previous[target], "running"); err != nil {
						return err
					}
					return lateClockClose(ctx, source, target, name, ns, id, first, run, worker, t.TaskToken, result, firstOutcome)
				}
				return clockDecision(ctx, target, ns, id, first, run, previous[target], boundary)
			}
			for _, cell := range cells {
				if runningClockCase(boundary) && cell == target && count == 2 {
					rows, err := standaloneRows(ctx, "global_"+cell.name, uuid.MustParse(run))
					if err != nil || rows != previous[cell] {
						return fmt.Errorf("expected untouched running predecessor: %v", err)
					}
					continue
				}
				owner, err := activityOwner(ctx, cell, ns, id)
				if err != nil || !strings.HasPrefix(owner, strings.ReplaceAll(run, "-", "")+"|2|") {
					return fmt.Errorf("clock current %s got %s want %s: %v", cell.name, owner, run, err)
				}
				if got, err := clock(cell, run); err != nil || got != value {
					return fmt.Errorf("%s clock %d want %d: %v", cell.name, got, value, err)
				}
				for _, explicit := range []string{"", run} {
					d, err := cell.workflow.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: explicit, IncludeOutcome: true})
					if err != nil || d.GetInfo().GetRunId() != run || d.GetInfo().GetStatus() != status || (count == 2 && !clockTerminalMatches(boundary, d, result)) {
						return fmt.Errorf("clock describe %s %s: %v %v", cell.name, explicit, d, err)
					}
				}
				if runningClockCase(boundary) && cell == target && count == 1 {
					previous[cell], err = standaloneRows(ctx, "global_"+cell.name, uuid.MustParse(run))
					if err != nil {
						return err
					}
				}
				if count == 2 {
					rows, err := standaloneRows(ctx, "global_"+cell.name, uuid.MustParse(run))
					if err != nil || checkOutboundRow(rows, path, node) != nil {
						return fmt.Errorf("clock outcome %s %s: %v", cell.name, run, err)
					}
					if round == 1 {
						previous[cell] = rows
					}
				}
				if round == 2 {
					rows, err := standaloneRows(ctx, "global_"+cell.name, uuid.MustParse(first))
					if err != nil || rows != previous[cell] {
						return fmt.Errorf("clock predecessor changed %s: %v", cell.name, err)
					}
				}
			}
			if round == 1 && count == 2 {
				first, previousClock = run, value
				firstOutcome = node
				if losing {
					previousClock = firstClock
				}
			}
		}
	}
	return nil
}

func clockDecision(ctx context.Context, target *restoreCluster, ns, id, first, run, previous, boundary string) error {
	owner, err := activityOwner(ctx, target, ns, id)
	if err != nil {
		return err
	}
	fmt.Printf("clock decision boundary=%s owner=%s first=%s next=%s\n", boundary, owner, first, run)
	winner := first
	if boundary == "running" {
		winner = run
	}
	if !strings.HasPrefix(owner, strings.ReplaceAll(winner, "-", "")+"|2|") {
		return fmt.Errorf("clock owner %s want %s", owner, winner)
	}
	for _, key := range []string{first, run} {
		u := uuid.MustParse(key)
		query := fmt.Sprintf(`SELECT encode(state,'hex'),db_record_version FROM executions WHERE run_id=decode('%x','hex')`, u[:])
		cmd := exec.CommandContext(ctx, "psql", "-XAtc", query, "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", "global_"+target.name)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		out, err := cmd.CombinedOutput()
		raw, version, _ := strings.Cut(strings.TrimSpace(string(out)), "|")
		data, decErr := hex.DecodeString(raw)
		var state pb.WorkflowExecutionState
		if err != nil || decErr != nil || proto.Unmarshal(data, &state) != nil || version == "" {
			return fmt.Errorf("clock state run=%s: %s %v", key, out, err)
		}
		rows, err := standaloneRows(ctx, "global_"+target.name, u)
		fmt.Printf("clock state run=%s state=%v status=%v record=%s unchanged=%t\n", key, state.State, state.Status, version, rows == previous)
		wantState, wantStatus := serverenums.WORKFLOW_EXECUTION_STATE_ZOMBIE, enums.WORKFLOW_EXECUTION_STATUS_RUNNING
		wantVersion := "2"
		if key == first {
			wantVersion = "3"
			if strings.HasPrefix(boundary, "running-") {
				wantVersion = "2"
				wantState = serverenums.WORKFLOW_EXECUTION_STATE_RUNNING
				if rows != previous {
					return fmt.Errorf("running predecessor changed")
				}
			} else if boundary == "running" {
				priorVersion := "2"
				if os.Getenv("CLOCK_BOUNDARY") == "late-cancel" {
					priorVersion, wantVersion = "3", "4"
				}
				if !strings.HasSuffix(previous, "\n"+priorVersion+"\n") || rows != strings.TrimSuffix(previous, priorVersion+"\n")+wantVersion+"\n" {
					return fmt.Errorf("displaced running predecessor nodes changed")
				}
			} else {
				wantState, wantStatus = serverenums.WORKFLOW_EXECUTION_STATE_COMPLETED, enums.WORKFLOW_EXECUTION_STATUS_COMPLETED
				if rows != previous {
					return fmt.Errorf("completed predecessor changed")
				}
			}
		} else if boundary == "running" {
			wantState = serverenums.WORKFLOW_EXECUTION_STATE_RUNNING
		}
		if err != nil || state.RunId != key || state.State != wantState || state.Status != wantStatus || version != wantVersion {
			return fmt.Errorf("expected %s %v %v record %s: %v", key, wantState, wantStatus, wantVersion, err)
		}
	}
	return nil
}

func lateClockClose(ctx context.Context, source, target *restoreCluster, name, ns, id, first, run, worker string, token []byte, result *common.Payloads, outcome *pb.ChasmNode) error {
	fork := source.activityRelay.forkActivity
	if fork.firstClose == nil || fork.firstClose.GetSyncVersionedTransitionTaskAttributes().GetRunId() != first {
		return fmt.Errorf("missing predecessor completion")
	}
	boundary := os.Getenv("CLOCK_BOUNDARY")
	closeWinner := func() error {
		if _, err := source.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, Identity: worker, TaskToken: token, Result: result}); err != nil {
			return err
		}
		if _, err := fork.next(ctx, run, 2, 2, "Outcome"); err != nil {
			return err
		}
		return waitForReplicationAcks(ctx, target.name, time.Time{}, time.Time{})
	}
	if boundary == "late-closed" {
		if err := closeWinner(); err != nil {
			return err
		}
		if err := checkClockWinner(ctx, target, name, id, run, result, true); err != nil {
			return err
		}
	}
	if boundary == "late-snapshot" {
		a := fork.firstClose.GetSyncVersionedTransitionTaskAttributes()
		resp, err := admin.NewAdminServiceClient(source.conn).SyncWorkflowState(ctx, &admin.SyncWorkflowStateRequest{NamespaceId: ns, Execution: &common.WorkflowExecution{WorkflowId: id, RunId: first}, TargetClusterId: 1, ArchetypeId: a.ArchetypeId})
		art := resp.GetVersionedTransitionArtifact()
		state := art.GetSyncWorkflowStateSnapshotAttributes().GetState()
		if err != nil || state.GetExecutionState().GetRunId() != first || !proto.Equal(state.GetChasmNodes()["Outcome"], outcome) {
			return fmt.Errorf("expected full displaced snapshot: %v mutation=%t", err, art.GetSyncWorkflowStateMutationAttributes() != nil)
		}
		a.VersionedTransitionArtifact = art
		fmt.Printf("late snapshot run=%s nodes=%d\n", first, len(state.GetChasmNodes()))
	}
	before, err := activityOwner(ctx, target, ns, id)
	if err != nil {
		return err
	}
	winner, err := standaloneRows(ctx, "global_"+target.name, uuid.MustParse(run))
	if err != nil {
		return err
	}
	fork.clock.Store(&clockOverride{id: id, prior: fork.firstClose})
	defer fork.clock.Store(nil)
	if boundary == "late-closed" {
		// A third source run supplies a slot on the same shard after both closes.
		s, err := source.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{Namespace: name, ActivityId: id, Identity: worker, RequestId: uuid.NewString(), ActivityType: &common.ActivityType{Name: "clock-slot"}, TaskQueue: &tq.TaskQueue{Name: "clock-slot"}, StartToCloseTimeout: durationpb.New(time.Minute), RequestEagerExecution: true, IdReusePolicy: enums.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE})
		if err != nil || s.GetRunId() == first || s.GetRunId() == run || s.GetRunId() == "" {
			return fmt.Errorf("late slot: %v", err)
		}
		if _, err := fork.next(ctx, s.RunId, 2, 1, ""); err != nil {
			return err
		}
		if err := waitForReplicationAcks(ctx, target.name, time.Time{}, time.Time{}); err != nil {
			return err
		}
	} else if err := closeWinner(); err != nil {
		return err
	}
	after, err := activityOwner(ctx, target, ns, id)
	if err != nil || before != after {
		return fmt.Errorf("late owner changed %s to %s: %v", before, after, err)
	}
	rows, err := standaloneRows(ctx, "global_"+target.name, uuid.MustParse(run))
	if err != nil || rows != winner {
		return fmt.Errorf("late winner changed: %v", err)
	}
	old, err := standaloneRows(ctx, "global_"+target.name, uuid.MustParse(first))
	record := "4"
	if boundary == "late-cancel" {
		record = "5"
	}
	if err != nil || !strings.HasSuffix(old, "\n"+record+"\n") || checkOutboundRow(old, "Outcome", outcome) != nil {
		return fmt.Errorf("late outcome mismatch record=%q: %v", old[strings.LastIndex(strings.TrimSpace(old), "\n")+1:], err)
	}
	d, err := target.workflow.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: first, IncludeOutcome: true})
	want := &common.Payloads{Payloads: []*common.Payload{{Data: []byte(first)}}}
	if err != nil || d.GetInfo().GetRunId() != first || !clockTerminalMatches(boundary, d, want) {
		return fmt.Errorf("late predecessor result %v: %v", d, err)
	}
	fmt.Printf("late close boundary=%s status=%v record=%s unchanged successor=%s\n", boundary, d.GetInfo().GetStatus(), record, after)
	return checkClockWinner(ctx, target, name, id, run, result, boundary == "late-closed")
}

func clockTerminalMatches(boundary string, d *wf.DescribeActivityExecutionResponse, payload *common.Payloads) bool {
	o := d.GetOutcome()
	status := d.GetInfo().GetStatus()
	switch boundary {
	case "late-termination":
		want := &failure.Failure{Message: "terminate-" + d.GetInfo().GetRunId(), FailureInfo: &failure.Failure_TerminatedFailureInfo{TerminatedFailureInfo: &failure.TerminatedFailureInfo{Identity: "operator"}}}
		return status == enums.ACTIVITY_EXECUTION_STATUS_TERMINATED && proto.Equal(o.GetFailure(), want)
	case "late-failure":
		want := &failure.Failure{Message: "terminal-" + d.GetInfo().GetRunId(), FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{NonRetryable: true, Type: "Late", Details: payload}}}
		return status == enums.ACTIVITY_EXECUTION_STATUS_FAILED && proto.Equal(o.GetFailure(), want)
	case "late-cancel":
		want := &failure.Failure{Message: "Activity canceled", FailureInfo: &failure.Failure_CanceledFailureInfo{CanceledFailureInfo: &failure.CanceledFailureInfo{Details: payload, Identity: "requester"}}}
		return status == enums.ACTIVITY_EXECUTION_STATUS_CANCELED && proto.Equal(o.GetFailure(), want)
	default:
		return status == enums.ACTIVITY_EXECUTION_STATUS_COMPLETED && proto.Equal(o.GetResult(), payload)
	}
}

func checkClockWinner(ctx context.Context, target *restoreCluster, name, id, run string, result *common.Payloads, closed bool) error {
	for _, key := range []string{run, ""} {
		d, err := target.workflow.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: key, IncludeOutcome: true})
		if err != nil || d.GetInfo().GetRunId() != run {
			return fmt.Errorf("late winner read: %v", err)
		}
		if closed {
			if !clockTerminalMatches("late-closed", d, result) {
				return fmt.Errorf("closed successor changed: %v", d)
			}
		} else if d.GetInfo().GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || d.GetOutcome() != nil {
			return fmt.Errorf("running successor changed: %v", d)
		}
	}
	return nil
}
