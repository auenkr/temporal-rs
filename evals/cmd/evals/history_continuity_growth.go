package main

import (
	"context"
	"encoding/hex"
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
	if f.stall != nil {
		f.stall.paused.Store(true)
		if err := f.writeSignals(ctx, active, 1, 2); err != nil {
			return err
		}
		*staged = rows
		return nil
	}
	_, err = active.workflow.SignalWorkflowExecution(ctx, &wf.SignalWorkflowExecutionRequest{
		Namespace: f.name, WorkflowExecution: req.Execution, SignalName: "during-backfill", RequestId: uuid.NewString(),
	})
	if err == nil {
		*staged = rows
	}
	return err
}

func (f *continuityFixture) awaitGrowth(ctx context.Context, active, standby *restoreCluster, source, target admin.AdminServiceClient, pair *historyPair, staged string, abandoned *string) error {
	if f.stall != nil {
		return f.finishStall(ctx, active, standby, source, target, pair)
	}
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
	// A concurrent native backfill may stage its own prefix even when
	// the Admin commit succeeds. Identify it before replay by content.
	dst := &workerCluster{restoreCluster: standby}
	snapshot := func() (string, error) {
		return dst.sql(ctx, fmt.Sprintf(`SELECT string_agg(encode(b.branch_id,'hex') || ':' || b.xmin::text || ':' || n.xmin::text || ':' || encode(n.data,'hex'), ',' ORDER BY b.branch_id)
FROM history_tree b JOIN history_node n USING (shard_id,tree_id,branch_id)
WHERE b.tree_id=decode('%x','hex') AND n.node_id=1`, id[:]))
	}
	before, err := snapshot()
	if err != nil {
		return err
	}
	prefixes := strings.Split(before, ",")
	if len(prefixes) > 2 {
		return fmt.Errorf("unexpected prefix count %d", len(prefixes))
	}
	found := false
	for _, row := range prefixes {
		fields := strings.Split(row, ":")
		if len(fields) != 4 {
			return fmt.Errorf("invalid prefix row")
		}
		data, err := hex.DecodeString(fields[3])
		var decoded history.History
		if err != nil || proto.Unmarshal(data, &decoded) != nil || !proto.Equal(&prefix, &decoded) {
			return fmt.Errorf("physical prefix differs from original export")
		}
		evidence := fmt.Sprintf("0|0|%s:%s|1:%s:%s", fields[0], fields[1], fields[0], fields[2])
		found = found || evidence == staged
		if len(prefixes) == 2 {
			count, err := dst.sql(ctx, fmt.Sprintf("SELECT count(*) FROM history_node WHERE tree_id=decode('%x','hex') AND branch_id=decode('%s','hex')", id[:], fields[0]))
			if err != nil {
				return err
			}
			if count == "1" {
				*abandoned = evidence
			}
		}
	}
	if !found || (len(prefixes) == 2 && (*abandoned == "" || !proto.Equal(got, current))) {
		return fmt.Errorf("missing original stage or ambiguous sibling")
	}
	if err := importKnownRun(ctx, source, target, f.name, run, *pair, nil); err != nil {
		return fmt.Errorf("refresh growing history: %w", err)
	}
	if after, err := snapshot(); err != nil || after != before {
		return fmt.Errorf("refresh rewrote staged prefixes: %v", err)
	}
	fmt.Printf("signal during backfill verified intermediate=%d sourceNext=4 cutoff=%d prefixes=%d\n", len(got.Events), cutoff, len(prefixes))
	return nil
}
