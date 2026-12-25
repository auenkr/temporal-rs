package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"

	"github.com/google/uuid"
	historypb "go.temporal.io/api/history/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

type resetDatabase struct {
	*workerCluster
}

func (db resetDatabase) mysql() bool {
	return os.Getenv("SQL_PLUGIN") == "mysql8"
}

func (db resetDatabase) sql(ctx context.Context, query string) (string, error) {
	if !db.mysql() {
		return db.workerCluster.sql(ctx, query)
	}
	query = strings.NewReplacer("encode(data,'hex')", "HEX(data)", "decode('", "UNHEX('", "','hex')", "')").Replace(query)
	cmd := exec.CommandContext(ctx, "mysql", "--batch", "--skip-column-names", "--host=127.0.0.1", "--port="+os.Getenv("SQL_PORT"), "--user="+os.Getenv("SQL_USER"), "global_active")
	cmd.Stdin = strings.NewReader(query + "\n")
	cmd.Env = append(os.Environ(), "MYSQL_PWD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	return strings.TrimSpace(string(out)), err
}

// Only in the isolated active database. An advisory lock identifies the exact
// backend inside the trigger. The old execution must remain unchanged on disk.
func installResetCut(ctx context.Context, a *restoreCluster, base, winner string) error {
	id, err := uuid.Parse(base)
	if err != nil || a.name != "active" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("GITHUB_ACTIONS") != "true" {
		return fmt.Errorf("reset cut requires disposable Actions database")
	}
	winnerID := uuid.MustParse(winner)
	db := resetDatabase{&workerCluster{restoreCluster: a}}
	if db.mysql() {
		_, err = db.sql(ctx, fmt.Sprintf(`DELIMITER //
CREATE TRIGGER pause_reset_base BEFORE UPDATE ON executions FOR EACH ROW
BEGIN
  IF NEW.shard_id=1 AND NEW.run_id=UNHEX('%x') THEN
    IF NOT EXISTS (SELECT 1 FROM executions WHERE shard_id=1 AND run_id=UNHEX('%x') AND next_event_id=7) THEN
      SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='winner mutation missing';
    END IF;
    DO GET_LOCK('reset_cut_active',0);
    DO SLEEP(120);
    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='reset cut was not interrupted';
  END IF;
END//
DELIMITER ;`, id[:], winnerID[:]))
		return err
	}
	_, err = db.sql(ctx, fmt.Sprintf(`CREATE FUNCTION pause_reset_base() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM executions WHERE shard_id=1 AND run_id=decode('%x','hex') AND next_event_id=7) THEN
    RAISE EXCEPTION 'winner mutation missing inside base transaction';
  END IF;
  PERFORM pg_advisory_xact_lock(92107, 4401);
  PERFORM pg_sleep(120);
  RAISE EXCEPTION 'reset cut was not interrupted';
END $$;
CREATE TRIGGER pause_reset_base BEFORE UPDATE OR INSERT ON executions
FOR EACH ROW WHEN (NEW.shard_id = 1 AND NEW.run_id = decode('%x','hex')) EXECUTE FUNCTION pause_reset_base()`, winnerID[:], id[:]))
	return err
}

func interruptReset(ctx context.Context, a *restoreCluster, r *gapRelay, base, winner string, prefix, committed *historypb.History, cursor func(context.Context) (int64, error)) (*historypb.History, error) {
	db := resetDatabase{&workerCluster{restoreCluster: a}}
	id, err := uuid.Parse(winner)
	if err != nil {
		return nil, err
	}
	baseID := uuid.MustParse(base)
	lock := `SELECT pid FROM pg_locks WHERE locktype='advisory' AND classid=92107 AND objid=4401 AND granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database())`
	if db.mysql() {
		lock = `SELECT IS_USED_LOCK('reset_cut_active') AS pid WHERE IS_USED_LOCK('reset_cut_active') IS NOT NULL`
	}
	atomic := resetProbes() != 0
	next := 7
	if atomic {
		next = 6
	}
	if err := awaitRestore(ctx, "base transaction paused after winning write", func(ctx context.Context) error {
		result, err := db.sql(ctx, fmt.Sprintf(`SELECT count(*) FROM executions WHERE shard_id=1 AND run_id=decode('%x','hex') AND next_event_id=%d AND EXISTS (%s)`, id[:], next, lock))
		if err != nil || result != "1" {
			return fmt.Errorf("unexpected visible winner or missing blocked base %q: %v", result, err)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	cmd := a.peers[0]
	if err := cmd.Process.Kill(); err != nil {
		return nil, err
	}
	_ = cmd.Wait()
	a.peers[0] = nil
	if cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		return nil, fmt.Errorf("unexpected History exit %v", cmd.ProcessState)
	}
	if db.mysql() {
		// A disconnected session can already have released its named lock.
		pid, err := db.sql(ctx, lock)
		if err != nil {
			return nil, err
		}
		if pid != "" {
			connection, err := strconv.ParseUint(pid, 10, 64)
			if err != nil {
				return nil, err
			}
			if _, err := db.sql(ctx, fmt.Sprintf("KILL CONNECTION %d", connection)); err != nil {
				return nil, err
			}
		}
		if _, err := db.sql(ctx, "DROP TRIGGER pause_reset_base"); err != nil {
			return nil, err
		}
	} else {
		if _, err := db.sql(ctx, `SELECT pg_terminate_backend(pid) FROM (`+lock+`) AS blocked`); err != nil {
			return nil, err
		}
		if _, err := db.sql(ctx, `DROP TRIGGER pause_reset_base ON executions; DROP FUNCTION pause_reset_base()`); err != nil {
			return nil, err
		}
	}
	n, err := cursor(ctx)
	fmt.Printf("cut pid=%d first=%d persisted=%d wire=%d withheld=%d attempt=%d\n", cmd.Process.Pid, r.firstID.Load(), n, r.cursor.Load(), r.heldAck.Load(), r.attempt.Load())
	if err != nil || n < 0 || n > r.firstID.Load() || r.cursor.Load() > r.firstID.Load() || r.heldAck.Load() != 0 || r.attempt.Load() != 1+resetProbes() {
		return nil, fmt.Errorf("unsafe partial commit checkpoint: %v", err)
	}
	info := func(run uuid.UUID) (*persistencepb.WorkflowExecutionInfo, error) {
		out, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM executions WHERE shard_id=1 AND run_id=decode('%x','hex')`, run[:]))
		if err != nil {
			return nil, err
		}
		raw, err := hex.DecodeString(out)
		if err != nil {
			return nil, err
		}
		var result persistencepb.WorkflowExecutionInfo
		return &result, proto.Unmarshal(raw, &result)
	}
	old, err := info(baseID)
	if err != nil || len(old.GetVersionHistories().GetHistories()) != 1 {
		return nil, fmt.Errorf("base advanced at cut %v: %v", old.GetVersionHistories(), err)
	}
	current, err := info(id)
	if err != nil || len(current.GetVersionHistories().GetHistories()) != 1 {
		return nil, fmt.Errorf("unexpected winning branches: %v", err)
	}
	var branch persistencepb.HistoryBranch
	if err := proto.Unmarshal(current.VersionHistories.Histories[0].BranchToken, &branch); err != nil {
		return nil, err
	}
	branchID := uuid.MustParse(branch.BranchId)
	out, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM history_node WHERE shard_id=1 AND branch_id=decode('%x','hex') AND node_id=6 ORDER BY txn_id LIMIT 1`, branchID[:]))
	if err != nil {
		return nil, err
	}
	if atomic {
		visible, err := db.sql(ctx, fmt.Sprintf(`SELECT next_event_id FROM executions WHERE shard_id=1 AND run_id=decode('%x','hex')`, id[:]))
		if err != nil || visible != "6" || out != "" || current.SignalCount != 0 || old.ResetRunId != winner {
			return nil, fmt.Errorf("incomplete reset rollback next=%q node=%q signals=%d pointer=%q: %v", visible, out, current.SignalCount, old.ResetRunId, err)
		}
		fmt.Printf("atomic rollback base=%s winner=%s next=%s no node 6 or losing metadata\n", base, winner, visible)
		return nil, nil
	}
	raw, err := hex.DecodeString(out)
	if err != nil {
		return nil, err
	}
	var batch historypb.History
	if err := proto.Unmarshal(raw, &batch); err != nil || len(batch.Events) != 1 || batch.Events[0].EventId != 6 || batch.Events[0].Version != 11 || !proto.Equal(batch.Events[0].GetWorkflowExecutionSignaledEventAttributes(), committed.Events[4].GetWorkflowExecutionSignaledEventAttributes()) {
		return nil, fmt.Errorf("wrong durable first signal %v: %v", &batch, err)
	}
	request := batch.Events[0].GetWorkflowExecutionSignaledEventAttributes().GetRequestId()
	if request == "" || current.SignalCount != 1 {
		return nil, fmt.Errorf("unexpected durable request %q or winner signal count %d", request, current.SignalCount)
	}
	for _, run := range []uuid.UUID{baseID, id} {
		query := `SELECT count(*), count(*) FILTER (WHERE signal_id=convert_from(decode('%x','hex'),'UTF8')) FROM signals_requested_sets WHERE shard_id=1 AND run_id=decode('%x','hex')`
		if db.mysql() {
			query = `SELECT count(*), count(CASE WHEN signal_id=UNHEX('%x') THEN 1 END) FROM signals_requested_sets WHERE shard_id=1 AND run_id=UNHEX('%x')`
		}
		rows, err := db.sql(ctx, fmt.Sprintf(query, []byte(request), run[:]))
		if err != nil {
			return nil, err
		}
		fmt.Printf("cut dedup run=%s total|matching=%s request=%q\n", run, rows, request)
	}
	fmt.Printf("confirmed durable winner event 6 and no losing branch metadata base=%s winner=%s reset_run_id=%q signal_counts=%d/%d\n", base, winner, old.ResetRunId, old.SignalCount, current.SignalCount)
	return &historypb.History{Events: append(prefix.Events[:5:5], batch.Events[0])}, nil
}
