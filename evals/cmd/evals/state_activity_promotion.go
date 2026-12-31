package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func standbyHeartbeatSQL(ctx context.Context, query string) (string, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", "global_standby", "-c", query)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("standby heartbeat SQL: %s: %w", out, err)
	}
	return strings.TrimSpace(string(out)), nil
}

func processTakeover() bool {
	return os.Getenv("SNAPSHOT_TOKEN_CASE") == "continue-process" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "continue-process-swap"
}

func continuationGate() bool {
	return processTakeover() || os.Getenv("SNAPSHOT_TOKEN_CASE") == "continue-commit" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "continue-rollback"
}

func commitGate() bool {
	return processTakeover() || os.Getenv("SNAPSHOT_TOKEN_CASE") == "history-commit" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "branch-commit" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "continue-commit"
}

func installWriteGate(ctx context.Context, trigger string) error {
	afterSleep := "RAISE EXCEPTION 'fixture rolled back checkpoint';"
	create := "CREATE TRIGGER block_checkpoint BEFORE "
	if os.Getenv("SNAPSHOT_TOKEN_CASE") == "continue-rollback" {
		create = "CREATE TRIGGER block_checkpoint AFTER "
	}
	if commitGate() {
		create = "CREATE CONSTRAINT TRIGGER block_checkpoint AFTER "
		trigger = strings.Replace(trigger, "FOR EACH ROW", "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW", 1)
		afterSleep = ""
	}
	if os.Getenv("SNAPSHOT_TOKEN_CASE") == "history-inflight" {
		afterSleep = ""
		fmt.Println("history insert gate sleeps without injecting failure")
	}
	sleep := "PERFORM pg_sleep(5);"
	if processTakeover() {
		// Keep the database backend in COMMIT across the History crash.
		// The replacement must actually contend on the range before release.
		sleep = `FOR i IN 1..350 LOOP
      EXIT WHEN (SELECT last_value FROM heartbeat_gate) > 1;
      PERFORM pg_sleep(0.1);
    END LOOP;
    IF (SELECT last_value FROM heartbeat_gate) = 1 THEN
      RAISE EXCEPTION 'takeover did not release commit';
    END IF;`
	}
	_, err := standbyHeartbeatSQL(ctx, fmt.Sprintf(`
CREATE SEQUENCE heartbeat_gate;
CREATE FUNCTION block_checkpoint() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF nextval('heartbeat_gate') = 1 THEN
    %s
    %s
  END IF;
  RETURN NEW;
END $$;
%s%s
EXECUTE FUNCTION block_checkpoint();`, sleep, afterSleep, create, trigger))
	return err
}

func standbyRange(ctx context.Context) (int64, error) {
	value, err := standbyHeartbeatSQL(ctx, "SELECT range_id FROM shards WHERE shard_id=1")
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(value, 10, 64)
}

func disconnectBlockedWrite(ctx context.Context, out *adminRound, disconnect context.CancelFunc, table string, evict hs.HistoryServiceClient, replace *restoreCluster) error {
	waiting := `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event='PgSleep' AND query ILIKE '%` + table + `%'`
	if commitGate() {
		waiting = `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event='PgSleep' AND (query ILIKE '%history_node%' OR query ILIKE 'COMMIT%')`
	}
	if err := awaitRestoreFor(ctx, 6*time.Second, "blocked standby write", func(context.Context) error {
		if n, err := standbyHeartbeatSQL(ctx, waiting); err != nil || n != "1" {
			return fmt.Errorf("sleeping writes=%s: %v", n, err)
		}
		return nil
	}); err != nil {
		return err
	}
	before := out.lag.idle.Load()
	time.Sleep(2500 * time.Millisecond)
	n, err := standbyHeartbeatSQL(ctx, waiting)
	if err != nil || n != "1" || out.lag.idle.Load()-before < 2 || out.ack.Load() != 0 {
		return fmt.Errorf("blocked writes=%s statuses=%d ack=%d: %v", n, out.lag.idle.Load()-before, out.ack.Load(), err)
	}
	if replace != nil {
		old := replace.peers[0]
		binary := old.Path
		if os.Getenv("SNAPSHOT_TOKEN_CASE") == "continue-process-swap" {
			binary = os.Getenv("RUST_SERVER")
			if os.Getenv("RESTORE_RUST_PEERS") == "receiver" {
				binary = os.Getenv("GO_SERVER")
			}
		}
		if err := killUpdateReceiver(old); err != nil {
			return err
		}
		replace.peers[0] = nil
		fresh, err := replace.launch(ctx, binary, "continuation-takeover", "history")
		if err != nil {
			return err
		}
		replace.peers[0] = fresh
		if fresh.Process.Pid == old.Process.Pid {
			return fmt.Errorf("reused History PID")
		}
		fmt.Printf("continuation History pid=%d (%s) -> %d (%s)\n", old.Process.Pid, old.Path, fresh.Process.Pid, binary)
	} else if evict != nil {
		if _, err := evict.CloseShard(ctx, &hs.CloseShardRequest{ShardId: 1}); err != nil {
			return fmt.Errorf("close blocked receiver shard: %w", err)
		}
		fmt.Printf("closed standby shard during task %d\n", out.last.Load())
	} else {
		disconnect()
	}
	select {
	case err := <-out.done:
		if (err == nil && evict == nil) || out.ack.Load() != 0 {
			return fmt.Errorf("unexpected blocked close ack=%d: %v", out.ack.Load(), err)
		}
	case <-time.After(25 * time.Second):
		return fmt.Errorf("blocked stream did not disconnect")
	}
	fmt.Printf("disconnected during blocked apply task=%d statuses=%d\n", out.last.Load(), out.lag.idle.Load()-before)
	return nil
}

func drainHistoryWrite(ctx context.Context, oldRange int64, owner hs.HistoryServiceClient, run *common.WorkflowExecution,
	read func(context.Context, hs.HistoryServiceClient, *common.WorkflowExecution) (*pb.WorkflowMutableState, error)) error {
	if processTakeover() {
		// A direct read forces the replacement to load shard 1 even if its
		// background acquisition loop has not attempted it yet.
		probe, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		go func() {
			_ = awaitRestoreFor(probe, 28*time.Second, "replacement read", func(call context.Context) error {
				_, err := read(call, owner, run)
				return err
			})
		}()
		if err := awaitRestoreFor(ctx, 26*time.Second, "replacement blocked by old commit", func(call context.Context) error {
			rows, err := standbyHeartbeatSQL(call, `SELECT range_id, w.pid, s.pid FROM shards
JOIN pg_stat_activity w ON w.datname=current_database()
JOIN pg_stat_activity s ON s.pid=ANY(pg_blocking_pids(w.pid))
WHERE shard_id=1 AND w.query ILIKE '%shards%' AND s.query ILIKE 'COMMIT%' AND s.wait_event='PgSleep' LIMIT 1`)
			if err != nil || !strings.HasPrefix(rows, fmt.Sprintf("%d|", oldRange)) {
				return fmt.Errorf("missing range contention: %q %v", rows, err)
			}
			fmt.Printf("takeover range|waiting backend|commit backend=%s\n", rows)
			return nil
		}); err != nil {
			return err
		}
		if _, err := standbyHeartbeatSQL(ctx, "SELECT setval('heartbeat_gate', 2)"); err != nil {
			return err
		}
	} else if commitGate() {
		// Request acquisition before the deferred trigger returns.
		probe, cancel := context.WithTimeout(ctx, 12*time.Second)
		defer cancel()
		finished := make(chan error, 1)
		go func() {
			_, err := read(probe, owner, run)
			finished <- err
		}()
		time.Sleep(500 * time.Millisecond)
		evidence, err := standbyHeartbeatSQL(ctx, `SELECT range_id,
 (SELECT count(*) FROM pg_stat_activity s WHERE s.datname=current_database() AND s.wait_event='PgSleep'),
 (SELECT count(*) FROM pg_stat_activity w JOIN pg_stat_activity s ON s.pid=ANY(pg_blocking_pids(w.pid))
 WHERE w.datname=current_database() AND s.wait_event='PgSleep' AND w.query ILIKE '%shards%')
FROM shards WHERE shard_id=1`)
		if err != nil {
			return err
		}
		fmt.Printf("commit gate range|sleepers|blocked shard queries=%s\n", evidence)
		if os.Getenv("RESTORE_RUST_PEERS") == "receiver" {
			if !strings.HasPrefix(evidence, fmt.Sprintf("%d|1|", oldRange)) || strings.HasSuffix(evidence, "|0") {
				return fmt.Errorf("missing shard lock during deferred commit: %s", evidence)
			}
		} else if !strings.HasSuffix(evidence, "|0|0") {
			return fmt.Errorf("Go insert did not drain on eviction: %s", evidence)
		}
		select {
		case err := <-finished:
			fmt.Printf("takeover read during commit: %v\n", err)
		case <-probe.Done():
			return fmt.Errorf("takeover read stalled: %w", probe.Err())
		}
	}
	if err := awaitRestoreFor(ctx, 10*time.Second, "retired history write drained", func(call context.Context) error {
		sleepers, err := standbyHeartbeatSQL(call, "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event='PgSleep' AND (query ILIKE '%history_node%' OR query ILIKE 'COMMIT%')")
		if err != nil || sleepers != "0" {
			return fmt.Errorf("retired writes=%s: %v", sleepers, err)
		}
		return nil
	}); err != nil {
		return err
	}
	return nil
}

type heartbeatLag struct {
	run     atomic.Pointer[common.WorkflowExecution]
	held    chan time.Time
	release chan struct{}
	idle    atomic.Int64
}

func activityLagPromotion(ctx context.Context, active, standby *restoreCluster, clients []hs.HistoryServiceClient, relay *gapRelay, name, ns string,
	read func(context.Context, hs.HistoryServiceClient, *common.WorkflowExecution) (*pb.WorkflowMutableState, error)) error {
	dir, err := os.MkdirTemp("", "activity-lag-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(ns, "activity-lag-")
	open := func(rounds chan *adminRound, stream *adminRound) error {
		select {
		case rounds <- stream:
		case <-time.After(25 * time.Second):
			return fmt.Errorf("missing activity stream")
		}
		select {
		case <-stream.ready:
			return nil
		case err := <-stream.done:
			return fmt.Errorf("early activity stream end: %v", err)
		case <-time.After(25 * time.Second):
			return fmt.Errorf("activity stream not ready")
		}
	}
	out := &adminRound{ctx: ctx, workflow: req.WorkflowId, checkpoint: true, ready: make(chan struct{}), done: make(chan error, 1)}
	if os.Getenv("SNAPSHOT_TOKEN_CASE") == "branch-commit" {
		out.branchStart = true
		out.lag = &heartbeatLag{release: make(chan struct{})}
	}
	blocked := os.Getenv("SNAPSHOT_TOKEN_CASE") == "activity-blocked"
	evicted := os.Getenv("SNAPSHOT_TOKEN_CASE") == "history-evicted" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "history-inflight" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "history-commit" || continuationGate()
	historyBlocked := os.Getenv("SNAPSHOT_TOKEN_CASE") == "history-blocked" || evicted
	streamCtx, disconnect := context.WithCancel(ctx)
	defer disconnect()
	if blocked || historyBlocked {
		out.ctx = streamCtx
	}
	if historyBlocked {
		out.lag = &heartbeatLag{}
	}
	if os.Getenv("SNAPSHOT_TOKEN_CASE") == "activity-delayed" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "activity-delayed-20" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "activity-blocked" {
		out.lag = &heartbeatLag{held: make(chan time.Time, 1), release: make(chan struct{})}
	}
	if err := open(relay.adminRounds, out); err != nil {
		return err
	}
	start, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: start.RunId}
	if out.branchStart {
		out.scheduleRun.Store(run)
		if err := installWriteGate(ctx, fmt.Sprintf("INSERT ON history_tree FOR EACH ROW WHEN (NEW.tree_id = decode(replace('%s','-',''),'hex'))", run.RunId)); err != nil {
			return err
		}
		oldRange, err := standbyRange(ctx)
		if err != nil || oldRange <= 0 {
			return fmt.Errorf("initial branch range=%d: %v", oldRange, err)
		}
		close(out.lag.release)
		if err := disconnectBlockedWrite(ctx, out, disconnect, "history_tree", clients[1], nil); err != nil {
			return err
		}
		if err := drainHistoryWrite(ctx, oldRange, clients[1], run, read); err != nil {
			return err
		}
		query := fmt.Sprintf(`WITH ident AS (SELECT decode(replace('%s','-',''),'hex') AS id)
SELECT (SELECT count(*) FROM history_tree WHERE tree_id=id),
 (SELECT count(*) FROM history_node WHERE tree_id=id),
 (SELECT count(*) FROM executions WHERE run_id=id AND next_event_id=3),
 (SELECT count(*) FROM current_executions WHERE workflow_id='%s' AND run_id=id),
 (SELECT deadlocks FROM pg_stat_database WHERE datname=current_database())
FROM ident`, run.RunId, run.WorkflowId)
		rows, err := standbyHeartbeatSQL(ctx, query)
		if err != nil || out.ack.Load() != 0 {
			return fmt.Errorf("branch gate rows=%s ack=%d: %v", rows, out.ack.Load(), err)
		}
		current, err := standbyRange(ctx)
		fmt.Printf("branch takeover range %d -> %d tree|node|execution|current|deadlocks=%s\n", oldRange, current, rows)
		if err != nil || current <= oldRange {
			return fmt.Errorf("missing branch takeover: %v", err)
		}
		replay := &adminRound{ctx: ctx, workflow: req.WorkflowId, branchStart: true, ready: make(chan struct{}), done: make(chan error, 1)}
		replay.scheduleRun.Store(run)
		if err := open(relay.adminRounds, replay); err != nil {
			return err
		}
		select {
		case err := <-replay.done:
			if out.last.Load() <= 0 || replay.last.Load() != out.last.Load() || replay.ack.Load() <= replay.last.Load() {
				return fmt.Errorf("start replay task=%d ack=%d: %v", replay.last.Load(), replay.ack.Load(), err)
			}
		case <-time.After(15 * time.Second):
			return fmt.Errorf("missing branch ACK")
		}
		after, err := standbyHeartbeatSQL(ctx, query)
		fmt.Printf("branch replay task=%d ack=%d rows=%s\n", replay.last.Load(), replay.ack.Load(), after)
		before := "0|0|0|0|0"
		if os.Getenv("RESTORE_RUST_PEERS") == "receiver" {
			before = "1|1|1|1|0"
		}
		if err != nil || after != "1|1|1|1|0" || rows != before {
			return fmt.Errorf("partial or duplicate branch before=%s after=%s: %v", rows, after, err)
		}
		want, err := fullLocalHistory(ctx, active.workflow, name, run)
		if err != nil || len(want.GetEvents()) != 2 {
			return fmt.Errorf("source branch: %v %v", want, err)
		}
		got, err := fullLocalHistory(ctx, standby.workflow, name, run)
		if err != nil || !proto.Equal(got, want) {
			return fmt.Errorf("replayed branch: %v %v", got, err)
		}
		return nil
	}
	if historyBlocked {
		if continuationGate() {
			out.continueRun.Store(run)
		} else {
			out.scheduleRun.Store(run)
		}
		trigger := fmt.Sprintf("INSERT ON history_node FOR EACH ROW WHEN (NEW.node_id = 4 AND NEW.tree_id = decode(replace('%s','-',''),'hex'))", run.RunId)
		if processTakeover() {
			trigger = fmt.Sprintf("UPDATE ON executions FOR EACH ROW WHEN (NEW.next_event_id = 6 AND NEW.run_id = decode(replace('%s','-',''),'hex'))", run.RunId)
		}
		if err := installWriteGate(ctx, trigger); err != nil {
			return err
		}
	}
	if out.lag != nil {
		out.lag.run.Store(run)
	}
	back := &adminRound{ctx: ctx, workflow: req.WorkflowId, forward: run.RunId, version: 2, timerClose: 11, ready: make(chan struct{}), done: make(chan error, 1)}
	back.tip.Store(5)
	if !evicted {
		if err := open(standby.adminRounds, back); err != nil {
			return err
		}
	}
	taskPoll := &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity}
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, taskPoll)
	if err != nil || task.GetStartedEventId() != 3 || !proto.Equal(task.GetWorkflowExecution(), run) {
		return fmt.Errorf("initial task: %v %v", task, err)
	}
	attrs := &command.ScheduleActivityTaskCommandAttributes{
		ActivityId: "checkpoint", ActivityType: &common.ActivityType{Name: "resume"}, TaskQueue: req.TaskQueue,
		HeartbeatTimeout: durationpb.New(20 * time.Second), StartToCloseTimeout: durationpb.New(time.Minute), ScheduleToCloseTimeout: durationpb.New(100 * time.Second),
		RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(2 * time.Second), BackoffCoefficient: 1, MaximumAttempts: 2},
	}
	if os.Getenv("SNAPSHOT_TOKEN_CASE") == "activity-delayed" {
		attrs.HeartbeatTimeout = durationpb.New(12 * time.Second)
	}
	if blocked {
		attrs.HeartbeatTimeout = durationpb.New(40 * time.Second)
	}
	schedule := &command.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: attrs}}
	if continuationGate() {
		schedule = &command.Command{CommandType: enums.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION, Attributes: &command.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
			ContinueAsNewWorkflowExecutionCommandAttributes: &command.ContinueAsNewWorkflowExecutionCommandAttributes{WorkflowType: req.WorkflowType, TaskQueue: req.TaskQueue, Input: successorInput(), WorkflowTaskTimeout: req.WorkflowTaskTimeout},
		}}
	}
	if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Identity: req.Identity, Commands: []*command.Command{schedule}}); err != nil {
		return err
	}
	if historyBlocked {
		var owner hs.HistoryServiceClient
		var oldRange int64
		if evicted {
			owner = clients[1]
			oldRange, err = standbyRange(ctx)
			if err != nil || oldRange <= 0 {
				return fmt.Errorf("initial standby range=%d: %v", oldRange, err)
			}
		}
		var replace *restoreCluster
		if processTakeover() {
			replace = standby
		}
		if err := disconnectBlockedWrite(ctx, out, disconnect, "history_node", owner, replace); err != nil {
			return err
		}
		if evicted {
			commit := commitGate()
			if err := drainHistoryWrite(ctx, oldRange, owner, run, read); err != nil {
				return err
			}
			if continuationGate() {
				first, err := fullLocalHistory(ctx, active.workflow, name, run)
				if err != nil || len(first.GetEvents()) != 5 {
					return fmt.Errorf("source predecessor: %v %v", first, err)
				}
				nextID := first.Events[4].GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId()
				if nextID == "" || nextID == run.RunId {
					return fmt.Errorf("invalid successor %q", nextID)
				}
				next := &common.WorkflowExecution{WorkflowId: run.WorkflowId, RunId: nextID}
				second, err := fullLocalHistory(ctx, active.workflow, name, next)
				if err != nil || len(second.GetEvents()) != 2 || second.Events[0].GetWorkflowExecutionStartedEventAttributes().GetContinuedExecutionRunId() != run.RunId {
					return fmt.Errorf("source successor: %v %v", second, err)
				}
				query := fmt.Sprintf(`WITH ids AS (SELECT decode(replace('%s','-',''),'hex') AS prev, decode(replace('%s','-',''),'hex') AS succ)
SELECT (SELECT count(*) FROM history_node WHERE tree_id=prev AND node_id=4),
 (SELECT count(*) FROM history_tree WHERE tree_id=succ),
 (SELECT coalesce(string_agg(node_id::text, ',' ORDER BY node_id),'none') FROM history_node WHERE tree_id=succ),
 (SELECT next_event_id FROM executions WHERE run_id=prev),
 coalesce((SELECT next_event_id FROM executions WHERE run_id=succ),0),
 (SELECT CASE run_id WHEN prev THEN 'old' WHEN succ THEN 'new' ELSE 'other' END FROM current_executions WHERE workflow_id='%s'),
 (SELECT deadlocks FROM pg_stat_database WHERE datname=current_database())
FROM ids`, run.RunId, nextID, run.WorkflowId)
				// The linked batch contains only the start. The next task
				// schedules the successor's workflow task in its own node.
				const published = "1|1|1,2|6|3|new|0"
				before := "0|0|none|4|0|old|0"
				if processTakeover() || (commit && os.Getenv("RESTORE_RUST_PEERS") == "receiver") {
					before = "1|1|1|6|2|new|0"
				}
				if err := awaitRestoreFor(ctx, 20*time.Second, "continuation takeover", func(call context.Context) error {
					if _, err := read(call, owner, run); err != nil {
						return err
					}
					current, err := standbyRange(call)
					if err != nil || current <= oldRange {
						return fmt.Errorf("range %d -> %d: %v", oldRange, current, err)
					}
					return nil
				}); err != nil {
					return err
				}
				rows, err := standbyHeartbeatSQL(ctx, query)
				fmt.Printf("continuation before replay rows=%s task=%d ack=%d\n", rows, out.last.Load(), out.ack.Load())
				if err != nil || rows != before || out.ack.Load() != 0 {
					return fmt.Errorf("unexpected continuation state %s: %v", rows, err)
				}
				// The separate successor schedule may update current_executions,
				// but must never rewrite the closed predecessor or either start.
				stable := fmt.Sprintf(`WITH ids AS (SELECT decode(replace('%s','-',''),'hex') AS prev, decode(replace('%s','-',''),'hex') AS succ)
SELECT (SELECT xmin FROM executions WHERE run_id=prev),
 (SELECT xmin FROM history_node WHERE tree_id=prev AND node_id=4),
 (SELECT xmin FROM history_tree WHERE tree_id=succ),
 (SELECT xmin FROM history_node WHERE tree_id=succ AND node_id=1)
FROM ids`, run.RunId, nextID)
				var versions string
				if processTakeover() {
					versions, err = standbyHeartbeatSQL(ctx, stable)
					if err != nil || strings.Count(versions, "|") != 3 || strings.Contains(versions, "||") {
						return fmt.Errorf("invalid takeover versions %q: %v", versions, err)
					}
				}
				replay := &adminRound{ctx: ctx, workflow: run.WorkflowId, successor: nextID, ready: make(chan struct{}), done: make(chan error, 1)}
				replay.continueRun.Store(run)
				if err := open(relay.adminRounds, replay); err != nil {
					return err
				}
				select {
				case err := <-replay.done:
					if out.last.Load() <= 0 || replay.startID.Load() != out.last.Load() || replay.last.Load() <= replay.startID.Load() || replay.ack.Load() <= replay.last.Load() {
						return fmt.Errorf("continuation replay task=%d ack=%d: %v", replay.last.Load(), replay.ack.Load(), err)
					}
				case <-time.After(15 * time.Second):
					return fmt.Errorf("missing continuation ACK")
				}
				after, err := standbyHeartbeatSQL(ctx, query)
				fmt.Printf("continuation replay rows=%s task=%d ack=%d\n", after, replay.last.Load(), replay.ack.Load())
				if err != nil || after != published {
					return fmt.Errorf("partial or duplicate continuation: %s %v", after, err)
				}
				if processTakeover() {
					now, err := standbyHeartbeatSQL(ctx, stable)
					if err != nil || now != versions || out.ack.Load() != 0 {
						return fmt.Errorf("replayed writes %q -> %q old ACK=%d: %v", versions, now, out.ack.Load(), err)
					}
					fmt.Printf("stable continuation versions=%s\n", now)
				}
				got, err := fullLocalHistory(ctx, standby.workflow, name, run)
				if err != nil || !proto.Equal(got, first) {
					return fmt.Errorf("replayed predecessor: %v %v", got, err)
				}
				got, err = fullLocalHistory(ctx, standby.workflow, name, next)
				if err != nil || !proto.Equal(got, second) {
					return fmt.Errorf("replayed successor: %v %v", got, err)
				}
				return nil
			}
			nodes, err := standbyHeartbeatSQL(ctx, fmt.Sprintf("SELECT count(*) FROM history_node WHERE node_id=4 AND tree_id=decode(replace('%s','-',''),'hex')", run.RunId))
			wantNodes := "0"
			if commit && os.Getenv("RESTORE_RUST_PEERS") == "receiver" {
				wantNodes = "1"
			}
			if err != nil || nodes != wantNodes || out.ack.Load() != 0 {
				return fmt.Errorf("retired shard nodes=%s ack=%d: %v", nodes, out.ack.Load(), err)
			}
			if err := awaitRestoreFor(ctx, 25*time.Second, "standby shard takeover", func(call context.Context) error {
				state, err := read(call, owner, run)
				next, activities := int64(4), 0
				if nodes == "1" {
					next, activities = 6, 1
				}
				if err != nil || state.GetNextEventId() != next || len(state.GetActivityInfos()) != activities {
					return fmt.Errorf("pre-replay next=%d: %v", state.GetNextEventId(), err)
				}
				current, err := standbyRange(call)
				if err != nil || current <= oldRange {
					return fmt.Errorf("standby range %d -> %d: %v", oldRange, current, err)
				}
				fmt.Printf("standby range %d -> %d before replay, next=%d nodes=%s\n", oldRange, current, next, nodes)
				return nil
			}); err != nil {
				return err
			}
			if err := open(standby.adminRounds, back); err != nil {
				return err
			}
		}
		taskID := out.last.Load()
		out = &adminRound{ctx: ctx, workflow: req.WorkflowId, checkpoint: true, ready: make(chan struct{}), done: make(chan error, 1)}
		out.scheduleRun.Store(run)
		if err := open(relay.adminRounds, out); err != nil {
			return err
		}
		if err := awaitRestoreFor(ctx, 12*time.Second, "replayed scheduled activity", func(context.Context) error {
			if taskID <= 0 || out.startID.Load() != taskID || out.startAck.Load() <= taskID {
				return fmt.Errorf("history replay want=%d got=%d ack=%d", taskID, out.startID.Load(), out.startAck.Load())
			}
			return nil
		}); err != nil {
			return err
		}
		want, err := fullLocalHistory(ctx, active.workflow, name, run)
		if err != nil || len(want.GetEvents()) != 5 {
			return fmt.Errorf("source schedule history: %v %v", want, err)
		}
		got, err := fullLocalHistory(ctx, standby.workflow, name, run)
		if err != nil || !proto.Equal(got, want) {
			return fmt.Errorf("standby schedule history: %v %v", got, err)
		}
		rows, err := standbyHeartbeatSQL(ctx, fmt.Sprintf("SELECT count(*) FROM history_node WHERE node_id=4 AND tree_id=decode(replace('%s','-',''),'hex')", run.RunId))
		if err != nil || rows != "1" {
			return fmt.Errorf("replayed schedule nodes=%s: %v", rows, err)
		}
		fmt.Printf("recovered schedule task=%d ack=%d with one durable node\n", taskID, out.startAck.Load())
		if os.Getenv("SNAPSHOT_TOKEN_CASE") == "history-commit" {
			deadlocks, err := standbyHeartbeatSQL(ctx, "SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()")
			if err != nil || deadlocks != "0" {
				return fmt.Errorf("takeover deadlocks=%s: %v", deadlocks, err)
			}
		}
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: "original"}
	first, err := active.workflow.PollActivityTaskQueue(ctx, poll)
	if err != nil || first.GetAttempt() != 1 || first.ActivityId != attrs.ActivityId || !proto.Equal(first.WorkflowExecution, run) {
		return fmt.Errorf("original activity: %v %v", first, err)
	}
	beat := func(client hs.HistoryServiceClient, token []byte, n int32) error {
		_, err := client.RecordActivityTaskHeartbeat(ctx, &hs.RecordActivityTaskHeartbeatRequest{NamespaceId: ns, HeartbeatRequest: &wf.RecordActivityTaskHeartbeatRequest{
			Namespace: name, TaskToken: token, Identity: poll.Identity, Details: activityBeat(run, n),
		}})
		return err
	}
	complete := func(client hs.HistoryServiceClient, token []byte, n int32) error {
		_, err := client.RespondActivityTaskCompleted(ctx, &hs.RespondActivityTaskCompletedRequest{NamespaceId: ns, CompleteRequest: &wf.RespondActivityTaskCompletedRequest{
			Namespace: name, TaskToken: token, Identity: poll.Identity, Result: activityBeat(run, n),
		}})
		return err
	}
	source, target := clients[0], clients[1]
	if err := beat(source, first.TaskToken, 1); err != nil {
		return err
	}
	// Either disconnect after checkpoint 1 or hold checkpoint 2 on the live stream.
	if out.lag != nil {
		if err := awaitRestoreFor(ctx, 12*time.Second, "checkpoint 1 acknowledged", func(context.Context) error {
			if out.startID.Load() <= 0 || out.startAck.Load() <= out.startID.Load() {
				return fmt.Errorf("missing checkpoint 1 ACK task=%d ack=%d", out.startID.Load(), out.startAck.Load())
			}
			return nil
		}); err != nil {
			return err
		}
	} else {
		select {
		case <-out.done:
		case <-time.After(12 * time.Second):
			return fmt.Errorf("missing heartbeat ACK task=%d ack=%d", out.last.Load(), out.ack.Load())
		}
		if out.last.Load() <= 0 || out.ack.Load() <= out.last.Load() {
			return fmt.Errorf("unacknowledged checkpoint")
		}
	}
	if err := recordWorkerEffect(dir, run.RunId, "original"); err != nil {
		return err
	}
	if err := beat(source, first.TaskToken, 2); err != nil {
		return err
	}
	check := func(client hs.HistoryServiceClient, attempt, checkpoint int32) (*pb.ActivityInfo, error) {
		state, err := read(ctx, client, run)
		info := state.GetActivityInfos()[5]
		if err != nil || state.GetNextEventId() != 6 || len(state.GetActivityInfos()) != 1 || info.GetAttempt() != attempt || info.StartedEventId == 0 || !proto.Equal(info.LastHeartbeatDetails, activityBeat(run, checkpoint)) {
			return nil, fmt.Errorf("expected attempt=%d checkpoint=%d, got %v: %v", attempt, checkpoint, info, err)
		}
		return info, nil
	}
	prior, err := check(source, 1, 2)
	if err != nil {
		return err
	}
	replica, err := check(target, 1, 1)
	if err != nil {
		return err
	}
	due := replica.LastHeartbeatUpdateTime.AsTime().Add(attrs.HeartbeatTimeout.AsDuration())
	if lag := out.lag; lag != nil {
		select {
		case held := <-lag.held:
			if !held.Equal(prior.LastHeartbeatUpdateTime.AsTime()) || !held.After(replica.LastHeartbeatUpdateTime.AsTime()) || out.last.Load() < out.startAck.Load() {
				return fmt.Errorf("unexpected delayed heartbeat timestamp=%v task=%d ack=%d", held, out.last.Load(), out.startAck.Load())
			}
			fmt.Printf("held checkpoint 2 task=%d timestamp=%v\n", out.last.Load(), held)
		case err := <-out.done:
			return fmt.Errorf("early heartbeat stream end: %v", err)
		case <-time.After(8 * time.Second):
			return fmt.Errorf("checkpoint 2 not observed")
		}
	}
	resume := int32(1)
	if blocked {
		// Sequence increments survive rollback. Only the first write sleeps
		// and fails, leaving the sender responsible for replaying its task.
		err := installWriteGate(ctx, fmt.Sprintf("INSERT OR UPDATE ON activity_info_maps FOR EACH ROW WHEN (NEW.workflow_id = '%s' AND NEW.schedule_id = 5)", run.WorkflowId))
		if err != nil {
			return err
		}
		close(out.lag.release)
		if err := disconnectBlockedWrite(ctx, out, disconnect, "activity_info_maps", nil, nil); err != nil {
			return err
		}
		replay := &adminRound{ctx: ctx, workflow: req.WorkflowId, checkpoint: true, ready: make(chan struct{}), done: make(chan error, 1)}
		replay.lag = &heartbeatLag{held: make(chan time.Time, 1), release: make(chan struct{})}
		replay.lag.run.Store(run)
		close(replay.lag.release)
		if err := open(relay.adminRounds, replay); err != nil {
			return err
		}
		select {
		case err := <-replay.done:
			if replay.last.Load() != out.last.Load() || replay.ack.Load() <= replay.last.Load() {
				return fmt.Errorf("replay task=%d ack=%d: %v", replay.last.Load(), replay.ack.Load(), err)
			}
		case <-time.After(10 * time.Second):
			return fmt.Errorf("missing replay ACK")
		}
		got, err := check(target, 1, 2)
		if err != nil || !got.LastHeartbeatUpdateTime.AsTime().Equal(prior.LastHeartbeatUpdateTime.AsTime()) {
			return fmt.Errorf("replayed checkpoint mismatch: %v %v", got, err)
		}
		due = got.LastHeartbeatUpdateTime.AsTime().Add(attrs.HeartbeatTimeout.AsDuration())
		resume = 2
		fmt.Printf("recovered checkpoint 2 task=%d ack=%d\n", replay.last.Load(), replay.ack.Load())
	}
	if err := promoteValidity(ctx, active, standby, clients, name, ns, req.WorkflowId); err != nil {
		return err
	}
	reject := func(client hs.HistoryServiceClient, want codes.Code) error {
		if err := beat(client, first.TaskToken, 99); status.Code(err) != want {
			return fmt.Errorf("stale heartbeat want %s: %v", want, err)
		}
		if err := complete(client, first.TaskToken, 99); status.Code(err) != want {
			return fmt.Errorf("stale completion want %s: %v", want, err)
		}
		return nil
	}
	if err := reject(source, codes.FailedPrecondition); err != nil {
		return err
	}
	if got, err := check(source, 1, 2); err != nil || !proto.Equal(got, prior) || !time.Now().Before(due) {
		return fmt.Errorf("demoted state changed or deadline passed: %v", err)
	}
	poll.Identity = "replacement"
	second, err := standby.workflow.PollActivityTaskQueue(ctx, poll)
	for retry := 0; evicted && retry < 2 && err == nil && proto.Equal(second, &wf.PollActivityTaskQueueResponse{}) && time.Now().Before(due); retry++ {
		fmt.Printf("empty poll before retry due after shard takeover, remaining=%v\n", time.Until(due))
		second, err = standby.workflow.PollActivityTaskQueue(ctx, poll)
	}
	if err != nil || second.GetAttempt() != 2 || second.ActivityId != attrs.ActivityId || !proto.Equal(second.WorkflowExecution, run) ||
		!proto.Equal(second.HeartbeatDetails, activityBeat(run, resume)) || second.StartedTime.AsTime().Before(due) {
		return fmt.Errorf("replacement due=%v got=%v: %v", due, second, err)
	}
	retry, err := check(target, 2, resume)
	if err != nil || retry.GetRetryLastFailure().GetTimeoutFailureInfo().GetTimeoutType() != enums.TIMEOUT_TYPE_HEARTBEAT {
		return fmt.Errorf("missing heartbeat timeout: %v %v", retry, err)
	}
	if err := reject(target, codes.NotFound); err != nil {
		return err
	}
	if got, err := check(target, 2, resume); err != nil || !proto.Equal(got, retry) {
		return fmt.Errorf("old token changed replacement: %v", err)
	}
	if err := recordWorkerEffect(dir, run.RunId, "replacement"); err != nil {
		return err
	}
	if err := beat(target, second.TaskToken, 3); err != nil {
		return err
	}
	progress, err := check(target, 2, 3)
	if err != nil {
		return err
	}
	if lag := out.lag; lag != nil && !blocked {
		if out.ack.Load() != 0 || !progress.LastHeartbeatUpdateTime.AsTime().After(prior.LastHeartbeatUpdateTime.AsTime()) {
			return fmt.Errorf("replacement progress did not precede delayed ACK")
		}
		if os.Getenv("SNAPSHOT_TOKEN_CASE") == "activity-delayed-20" && lag.idle.Load() < 2 {
			return fmt.Errorf("missing repeated committed status during hold: %d", lag.idle.Load())
		}
		close(lag.release)
		fmt.Printf("released old task %d after checkpoint 3 at %v\n", out.last.Load(), progress.LastHeartbeatUpdateTime.AsTime())
		select {
		case err := <-out.done:
			if out.ack.Load() <= out.last.Load() {
				return fmt.Errorf("delayed heartbeat unacknowledged: %v", err)
			}
		case <-time.After(10 * time.Second):
			return fmt.Errorf("missing delayed heartbeat ACK")
		}
		if err := reject(target, codes.NotFound); err != nil {
			return err
		}
		if got, err := check(target, 2, 3); err != nil || !proto.Equal(got, progress) {
			return fmt.Errorf("delayed heartbeat changed replacement: %v %v", got, err)
		}
		fmt.Printf("checkpoint 2 acknowledged at %d, replacement checkpoint 3 unchanged\n", out.ack.Load())
	}
	if err := complete(target, second.TaskToken, 3); err != nil {
		return err
	}
	if err := complete(target, second.TaskToken, 3); status.Code(err) != codes.NotFound {
		return fmt.Errorf("replacement duplicate: %v", err)
	}
	last, err := standby.workflow.PollWorkflowTaskQueue(ctx, taskPoll)
	if err != nil || last.GetStartedEventId() != 9 || !proto.Equal(last.GetWorkflowExecution(), run) {
		return fmt.Errorf("completion task: %v %v", last, err)
	}
	finish := &command.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}}
	if _, err := standby.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: last.TaskToken, Identity: req.Identity, Commands: []*command.Command{finish}}); err != nil {
		return err
	}
	winner, err := fullLocalHistory(ctx, standby.workflow, name, run)
	if err != nil || len(winner.GetEvents()) != 11 || winner.Events[5].GetActivityTaskStartedEventAttributes().GetAttempt() != 2 ||
		!proto.Equal(winner.Events[6].GetActivityTaskCompletedEventAttributes().GetResult(), activityBeat(run, 3)) || winner.Events[10].GetWorkflowExecutionCompletedEventAttributes() == nil {
		return fmt.Errorf("replacement history: %v %v", winner, err)
	}
	if err := awaitRestoreFor(ctx, 30*time.Second, "automatic activity convergence", func(call context.Context) error {
		got, err := fullLocalHistory(call, active.workflow, name, run)
		if err != nil || !proto.Equal(got, winner) || back.tip.Load() != 11 || back.last.Load() <= 0 || back.ack.Load() <= back.last.Load() {
			return fmt.Errorf("activity stream tip=%d task=%d ack=%d history=%d: %v", back.tip.Load(), back.last.Load(), back.ack.Load(), len(got.GetEvents()), err)
		}
		for _, client := range clients {
			state, err := read(call, client, run)
			if err != nil || state.GetNextEventId() != 12 || len(state.GetActivityInfos()) != 0 {
				return fmt.Errorf("pending activity after close: %v", err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for file, want := range map[string]string{"calls": "original\nreplacement\n", run.RunId: "original\n"} {
		data, err := os.ReadFile(filepath.Join(dir, file))
		if err != nil || string(data) != want {
			return fmt.Errorf("effect %s: %q %v", file, data, err)
		}
	}
	fmt.Printf("verified heartbeat timeout, recovered checkpoint %d, stale rejection, two attempts and one keyed effect\n", resume)
	return nil
}
