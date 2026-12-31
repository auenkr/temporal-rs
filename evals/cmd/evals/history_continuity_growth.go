package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/protobuf/proto"
)

func (f *continuityFixture) signalDuringImport(ctx context.Context, active *restoreCluster, db *workerCluster, req *admin.ImportWorkflowExecutionRequest, staged *string) error {
	id, err := uuid.Parse(req.Execution.RunId)
	if err != nil {
		return err
	}
	rows, err := db.sql(ctx, fmt.Sprintf(`WITH k AS (SELECT decode('%x','hex') AS id)
SELECT (SELECT count(*) FROM executions WHERE run_id=id),
 (SELECT count(*) FROM current_executions WHERE run_id=id),
 (SELECT encode(branch_id,'hex') || ':' || xmin::text FROM history_tree WHERE tree_id=id),
 (SELECT node_id::text || ':' || encode(branch_id,'hex') || ':' || xmin::text FROM history_node WHERE tree_id=id)
FROM k`, id[:]))
	fields := strings.Split(rows, "|")
	if err != nil || len(fields) != 4 || fields[0] != "0" || fields[1] != "0" || fields[2] == "" || !strings.HasPrefix(fields[3], "1:") {
		return fmt.Errorf("expected unpublished prefix rows=%q: %v", rows, err)
	}
	_, err = active.workflow.SignalWorkflowExecution(ctx, &wf.SignalWorkflowExecutionRequest{
		Namespace: f.name, WorkflowExecution: req.Execution, SignalName: "during-backfill", RequestId: uuid.NewString(),
	})
	if err == nil {
		*staged = rows
	}
	return err
}

func (f *continuityFixture) awaitGrowth(ctx context.Context, active, standby *restoreCluster, source, target admin.AdminServiceClient, pair *historyPair) error {
	run := f.runs[0]
	current, err := fullLocalHistory(ctx, active.workflow, f.name, run)
	if err != nil || len(current.GetEvents()) != 3 || current.Events[2].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "during-backfill" {
		return fmt.Errorf("expected exactly one new signal: %v", err)
	}
	var prefix history.History
	if proto.Unmarshal(pair.Source, &prefix) != nil || !proto.Equal(&prefix, &history.History{Events: current.Events[:2]}) {
		return fmt.Errorf("source prefix changed")
	}
	id, err := uuid.Parse(run.RunId)
	if err != nil {
		return err
	}
	db := &workerCluster{restoreCluster: active}
	rows, err := db.sql(ctx, fmt.Sprintf(`SELECT next_event_id, (SELECT max(task_id) FROM replication_tasks WHERE shard_id=1)
FROM executions WHERE run_id=decode('%x','hex')`, id[:]))
	next, last, ok := strings.Cut(rows, "|")
	if err != nil || !ok || next != "4" {
		return fmt.Errorf("source boundary rows=%q: %v", rows, err)
	}
	cutoff, err := strconv.ParseInt(last, 10, 64)
	if err != nil || cutoff <= 0 {
		return fmt.Errorf("missing post-signal task boundary %q", last)
	}
	pair.SourceNext = 4
	if pair.Source, err = proto.Marshal(current); err != nil {
		return err
	}
	// Finish the bounded prefix first. Re-export against the new boundary
	// even if native replication already delivered the signal.
	if err := awaitRestore(ctx, "signal reader progress", func(call context.Context) error {
		_, position, err := pollCheckpoint(call)
		if err != nil || position <= cutoff {
			return fmt.Errorf("reader next=%d cutoff=%d: %v", position, cutoff, err)
		}
		return nil
	}); err != nil {
		return err
	}
	got, err := fullLocalHistory(ctx, standby.workflow, f.name, run)
	if err != nil || (!proto.Equal(got, &prefix) && !proto.Equal(got, current)) {
		return fmt.Errorf("unexpected intermediate history: %v", err)
	}
	if err := importKnownRun(ctx, source, target, f.name, run, *pair, nil); err != nil {
		return fmt.Errorf("refresh growing history: %w", err)
	}
	fmt.Printf("signal during backfill verified intermediate=%d sourceNext=4 cutoff=%d\n", len(got.Events), cutoff)
	return nil
}
