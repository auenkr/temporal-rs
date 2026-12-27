package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	versions "go.temporal.io/server/api/history/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

type snapshotBarrier struct {
	runID   string
	ready   chan struct{}
	release chan struct{}
}

func deliverOwnerBatch(ctx context.Context, target hs.HistoryServiceClient, ns string, run *common.WorkflowExecution, events []*history.HistoryEvent, next *snapshotRun) error {
	encode := func(batch []*history.HistoryEvent) (*common.DataBlob, error) {
		data, err := proto.Marshal(&history.History{Events: batch})
		return &common.DataBlob{EncodingType: enums.ENCODING_TYPE_PROTO3, Data: data}, err
	}
	last := events[len(events)-1]
	req := &hs.ReplicateEventsV2Request{NamespaceId: ns, WorkflowExecution: run, VersionHistoryItems: []*versions.VersionHistoryItem{{EventId: last.EventId, Version: last.Version}}}
	var err error
	req.Events, err = encode(events)
	if err != nil {
		return err
	}
	if next != nil {
		req.NewRunId = next.run.RunId
		req.NewRunEvents, err = encode(next.events.Events)
		if err != nil {
			return err
		}
	}
	_, err = target.ReplicateEventsV2(ctx, req)
	return err
}

func changeSnapshotOwner(ctx context.Context, active, standby *restoreCluster, target hs.HistoryServiceClient, relay *gapRelay, name, ns string, old, root *snapshotRun, send func(*pb.WorkflowMutableState) error, phase string) (*snapshotRun, error) {
	start := old.events.Events[0].GetWorkflowExecutionStartedEventAttributes()
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: start.TaskQueue, Identity: "snapshot-owner"})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), old.run) {
		return nil, fmt.Errorf("owner task: %v", err)
	}
	cmd := &command.Command{CommandType: enums.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION, Attributes: &command.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
		ContinueAsNewWorkflowExecutionCommandAttributes: &command.ContinueAsNewWorkflowExecutionCommandAttributes{WorkflowType: start.WorkflowType, TaskQueue: start.TaskQueue, WorkflowTaskTimeout: start.WorkflowTaskTimeout},
	}}
	_, err = active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: "snapshot-owner", TaskToken: task.TaskToken, Commands: []*command.Command{cmd}})
	if err != nil {
		return nil, err
	}
	old.events, err = fullLocalHistory(ctx, active.workflow, name, old.run)
	if err != nil || len(old.events.GetEvents()) != 5 {
		return nil, fmt.Errorf("owner close: %v", err)
	}
	id := old.events.Events[4].GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId()
	if id == "" {
		return nil, fmt.Errorf("missing owner successor")
	}
	next := &snapshotRun{run: &common.WorkflowExecution{WorkflowId: old.run.WorkflowId, RunId: id}}
	if err := awaitRestore(ctx, "owner successor scheduled", func(ctx context.Context) error {
		next.events, err = fullLocalHistory(ctx, active.workflow, name, next.run)
		if err != nil || len(next.events.GetEvents()) != 2 {
			return fmt.Errorf("owner successor: %v", err)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if err := deliverOwnerBatch(ctx, target, ns, old.run, old.events.Events[2:3], nil); err != nil {
		return nil, err
	}
	if phase != "handoff" {
		return commitSnapshotOwner(ctx, standby, old, root, next, phase, send, func() error {
			return moveSnapshotOwner(ctx, target, ns, old, next)
		})
	}
	gate := &snapshotBarrier{root.run.RunId, make(chan struct{}), make(chan struct{})}
	relay.snapshotBarrier.Store(gate)
	defer relay.snapshotBarrier.Store(nil)
	result := make(chan error, 1)
	go func() { result <- send(root.state) }()
	select {
	case <-gate.ready:
	case err := <-result:
		return nil, fmt.Errorf("snapshot returned before barrier: %v", err)
	case <-time.After(10 * time.Second):
		close(gate.release)
		return nil, fmt.Errorf("snapshot barrier timed out")
	}
	move := moveSnapshotOwner(ctx, target, ns, old, next)
	close(gate.release)
	delivery := <-result
	if move != nil || delivery != nil {
		return nil, fmt.Errorf("owner change: %v snapshot: %v", move, delivery)
	}
	fmt.Printf("held snapshot %s while owner changed %s -> %s\n", root.run.RunId, old.run.RunId, next.run.RunId)
	return next, nil
}

func moveSnapshotOwner(ctx context.Context, target hs.HistoryServiceClient, ns string, old, next *snapshotRun) error {
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	initial := *next
	delayed := next.events.Events[0].GetWorkflowExecutionStartedEventAttributes().GetFirstWorkflowTaskBackoff().AsDuration() > 0
	if delayed {
		initial.events = &history.History{Events: next.events.Events[:1]}
	}
	if err := deliverOwnerBatch(wait, target, ns, old.run, old.events.Events[3:], &initial); err != nil {
		return err
	}
	if delayed {
		if err := deliverOwnerBatch(wait, target, ns, next.run, next.events.Events[1:], nil); err != nil {
			return err
		}
	}
	current, err := target.GetMutableState(wait, &hs.GetMutableStateRequest{NamespaceId: ns, Execution: &common.WorkflowExecution{WorkflowId: old.run.WorkflowId}})
	if err != nil || !proto.Equal(current.GetExecution(), next.run) {
		return fmt.Errorf("owner before release: %v %v", current.GetExecution(), err)
	}
	return nil
}

func commitSnapshotOwner(ctx context.Context, standby *restoreCluster, old, root, next *snapshotRun, phase string, send func(*pb.WorkflowMutableState) error, move func() error) (*snapshotRun, error) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || standby.name != "standby" {
		return nil, fmt.Errorf("commit barrier requires disposable Actions standby")
	}
	db := &workerCluster{restoreCluster: standby}
	rootID, oldID := uuid.MustParse(root.run.RunId), uuid.MustParse(old.run.RunId)
	nextID := uuid.MustParse(next.run.RunId)
	table, filter := "executions", "NEW.run_id"
	if phase == "append" {
		table, filter = "history_node", "NEW.node_id=1 AND NEW.tree_id"
	}
	_, err := db.sql(ctx, fmt.Sprintf(`CREATE TABLE snapshot_wait (blocker int, waiter int, statement text);
CREATE FUNCTION pause_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE deadline timestamptz := clock_timestamp() + interval '8 seconds';
BEGIN
  IF NOT EXISTS (SELECT 1 FROM current_executions WHERE shard_id=NEW.shard_id AND run_id=decode('%x','hex')) THEN
    RAISE EXCEPTION 'snapshot displaced running owner';
  END IF;
  PERFORM pg_advisory_xact_lock(92107, 4402);
  LOOP
    IF TG_TABLE_NAME='history_node' THEN
      INSERT INTO snapshot_wait SELECT pg_backend_pid(), NULL, 'successor committed before history append'
        FROM current_executions WHERE shard_id=NEW.shard_id AND run_id=decode('%x','hex');
    ELSE
      PERFORM pg_stat_clear_snapshot();
      INSERT INTO snapshot_wait SELECT pg_backend_pid(), pid, query FROM pg_stat_activity
        WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE 'SELECT run_id FROM current_executions%%'
        AND pg_backend_pid()=ANY(pg_blocking_pids(pid));
    END IF;
    IF FOUND THEN RETURN NEW; END IF;
    IF clock_timestamp() > deadline THEN RAISE EXCEPTION 'ownership barrier timed out'; END IF;
    PERFORM pg_sleep(0.01);
  END LOOP;
END $$;
CREATE TRIGGER pause_snapshot AFTER INSERT ON %s FOR EACH ROW
WHEN (NEW.shard_id=1 AND %s=decode('%x','hex')) EXECUTE FUNCTION pause_snapshot()`, oldID[:], nextID[:], table, filter, rootID[:]))
	if err != nil {
		return nil, err
	}
	defer db.sql(ctx, `DROP TRIGGER pause_snapshot ON `+table+`; DROP FUNCTION pause_snapshot(); DROP TABLE snapshot_wait`)
	result := make(chan error, 1)
	go func() { result <- send(root.state) }()
	wait, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	if err := awaitRestore(wait, "snapshot insert held before commit", func(attempt context.Context) error {
		count, err := db.sql(attempt, fmt.Sprintf(`SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=92107 AND objid=4402 AND granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database()) AND NOT EXISTS (SELECT 1 FROM executions WHERE shard_id=1 AND run_id=decode('%x','hex'))`, rootID[:]))
		if err != nil || count != "1" {
			return fmt.Errorf("missing uncommitted insert %q: %v", count, err)
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("%v delivery: %v", err, <-result)
	}
	if phase == "commit" {
		probe, done := context.WithTimeout(ctx, 5*time.Second)
		row, err := db.sql(probe, fmt.Sprintf(`SELECT run_id FROM current_executions WHERE shard_id=1 AND run_id=decode('%x','hex') FOR UPDATE`, oldID[:]))
		done()
		if err != nil || row == "" {
			return nil, fmt.Errorf("owner lock probe %q: %v snapshot: %v", row, err, <-result)
		}
	}
	moved := move()
	delivery := <-result
	if moved != nil || delivery != nil {
		return nil, fmt.Errorf("commit owner change: %v snapshot: %v", moved, delivery)
	}
	proof, err := db.sql(ctx, `SELECT blocker, waiter, left(statement, 250) FROM snapshot_wait`)
	if err != nil || proof == "" {
		return nil, fmt.Errorf("missing committed blocker proof: %v", err)
	}
	fmt.Printf("snapshot %s serialized %s -> %s: %s\n", phase, old.run.RunId, next.run.RunId, proof)
	return next, nil
}
