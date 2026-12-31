package mysqlcontinue

import (
	"database/sql"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/service/history/tasks"
)

// Compare every intermediate state, including an execution whose pointer has
// already been removed and the stale predecessor's independently owned rows.
func deleteRuns(t *testing.T, db *sql.DB, store p.ExecutionStore,
	seed func(int32, int64, int64) *p.InternalUpdateWorkflowExecutionRequest,
) {
	ctx := t.Context()
	var req *p.InternalUpdateWorkflowExecutionRequest
	for _, shard := range []int32{201, 200} {
		_, err := db.ExecContext(ctx, storeQuery(db, "INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (?, 10, ?, 'Proto3')"), shard, []byte{0})
		require.NoError(t, err)
		req = seed(shard, 10, 0)
		addUpdateEffects(req)
		req.NewWorkflowSnapshot.SignalRequestedIDs = map[string]struct{}{"successor": {}}
		require.NoError(t, store.UpdateWorkflowExecution(ctx, req))
	}
	old, next := req.UpdateWorkflowMutation, req.NewWorkflowSnapshot
	pointer := p.DeleteCurrentWorkflowExecutionRequest{
		ShardID: 200, NamespaceID: old.NamespaceID, WorkflowID: old.WorkflowID, RunID: next.RunID,
	}
	history := readRows(t, db, "history_node", 200)
	trees := readRows(t, db, "history_tree", 200)
	tasks := readRows(t, db, "replication_tasks", 200)
	for step, runs := range []int{2, 2, 1, 1, 1, 1, 0, 0} {
		gate := int32(200 + step)
		switch step {
		case 0:
			err := store.DeleteCurrentWorkflowExecution(ctx, &pointer)
			require.ErrorAs(t, err, new(*serviceerror.Internal))
			require.EqualError(t, err, "ArchetypeID not specified")
		case 1, 4, 5:
			pointer.ArchetypeID = chasm.WorkflowArchetypeID
			pointer.RunID = old.RunID
			if step >= 4 {
				pointer.RunID = next.RunID
			}
			require.NoError(t, store.DeleteCurrentWorkflowExecution(ctx, &pointer))
		default:
			key := p.DeleteWorkflowExecutionRequest(pointer)
			require.NoError(t, store.DeleteWorkflowExecution(ctx, &key))
		}
		require.NoError(t, os.WriteFile(marker(gate, "start"), nil, 0600))
		awaitFile(t, gate, "done")
		compare(t, db, 200, 201, false)
		for _, table := range []string{"signals_requested_sets", "replication_tasks"} {
			require.Equal(t, readRows(t, db, table, 200), readRows(t, db, table, 201))
		}
		require.Len(t, readRows(t, db, "executions", 200), runs)
		require.Len(t, readRows(t, db, "signals_requested_sets", 200), runs)
		current := readRows(t, db, "current_executions", 200)
		if step < 4 {
			require.Len(t, current, 1)
			require.Equal(t, append(make([]byte, 15), 3), current[0][2])
		} else {
			require.Empty(t, current)
		}
		require.Equal(t, history, readRows(t, db, "history_node", 200))
		require.Equal(t, trees, readRows(t, db, "history_tree", 200))
		require.Equal(t, tasks, readRows(t, db, "replication_tasks", 200))
		t.Logf("delete step=%d runs=%d pointers=%d matched Go", step, runs, len(current))
	}
}

func deleteRecovery(t *testing.T, db *sql.DB, store, interrupted, lost p.ExecutionStore,
	seed func(int32, int64, int64) *p.InternalUpdateWorkflowExecutionRequest,
) {
	ctx := t.Context()
	// Each run gets one row per table. Keep the generated buffered event IDs
	// in the snapshots by comparing each shard against its own starting rows.
	maps := map[string]string{
		"activity_info_maps": "schedule_id", "child_execution_info_maps": "initiated_id",
		"request_cancel_info_maps": "initiated_id", "signal_info_maps": "initiated_id",
		"timer_info_maps": "timer_id",
	}
	for _, shard := range []int32{210, 211, 212, 220, 221, 222} {
		exec := func(query string) {
			_, err := db.ExecContext(ctx, storeQuery(db, query), shard)
			require.NoError(t, err)
		}
		exec("INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (?, 10, 'x', 'Proto3')")
		req := seed(shard, 10, 0)
		addUpdateEffects(req)
		req.NewWorkflowSnapshot.SignalRequestedIDs = map[string]struct{}{"successor": {}}
		require.NoError(t, store.UpdateWorkflowExecution(ctx, req))
		const keys = "shard_id, namespace_id, workflow_id, run_id"
		const source = " FROM executions WHERE shard_id=?"
		for table, column := range maps {
			value := "42"
			if column == "timer_id" {
				value = "'timer'"
			}
			exec("INSERT INTO " + table + " (" + keys + ", " + column + ", data, data_encoding) SELECT " + keys + ", " + value + ", data, data_encoding" + source)
		}
		exec("INSERT INTO buffered_events (" + keys + ", data, data_encoding) SELECT " + keys + ", data, data_encoding" + source)
		exec("INSERT INTO chasm_node_maps (" + keys + ", chasm_path, metadata, metadata_encoding, data, data_encoding) SELECT " + keys + ", run_id, state, state_encoding, data, data_encoding" + source)
		before := make(map[string][][][]byte)
		for _, table := range []string{"executions", "signals_requested_sets", "buffered_events", "chasm_node_maps", "activity_info_maps", "child_execution_info_maps", "request_cancel_info_maps", "signal_info_maps", "timer_info_maps"} {
			rows := readRows(t, db, table, shard)
			require.Len(t, rows, 2)
			require.Equal(t, append(make([]byte, 15), 2), rows[0][2])
			require.Equal(t, append(make([]byte, 15), 3), rows[1][2])
			before[table] = rows
		}
		kept := make(map[string][][][]byte)
		for _, table := range []string{"current_executions", "history_node", "history_tree", "replication_tasks"} {
			kept[table] = readRows(t, db, table, shard)
			require.NotEmpty(t, kept[table])
		}
		check := func(first int) {
			for table, rows := range before {
				require.Equal(t, rows[first:], readRows(t, db, table, shard), table)
			}
			for table, rows := range kept {
				require.Equal(t, rows, readRows(t, db, table, shard), table)
			}
		}
		old := req.UpdateWorkflowMutation
		key := &p.DeleteWorkflowExecutionRequest{ShardID: shard, NamespaceID: old.NamespaceID, WorkflowID: old.WorkflowID, RunID: old.RunID, ArchetypeID: chasm.WorkflowArchetypeID}
		runRust := func() {
			require.NoError(t, os.WriteFile(marker(shard, "start"), nil, 0600))
			awaitFile(t, shard, "done")
		}
		if shard >= 220 {
			if shard == 222 {
				runRust()
			} else {
				err := lost.DeleteWorkflowExecution(ctx, key)
				require.ErrorAs(t, err, new(*serviceerror.Unavailable))
				require.EqualError(t, err, "DeleteWorkflowExecution: failed to commit transaction: lost execution delete reply")
			}
			check(1)
			// Advance B to C before replaying the deletion of A.
			req.UpdateWorkflowMutation.Tasks[tasks.CategoryReplication][0].Key = tasks.NewImmediateKey(43)
			req.UpdateWorkflowMutation.UpsertSignalRequestedIDs = nil
			advanceSuccessor(t, store, req)
			advanced := make(map[string][][][]byte)
			for table, rows := range before {
				advanced[table] = readRows(t, db, table, shard)
				if table != "executions" && table != "signals_requested_sets" {
					require.Equal(t, rows[1:], advanced[table], table)
				}
			}
			for table := range kept {
				advanced[table] = readRows(t, db, table, shard)
			}
			for _, table := range []string{"executions", "signals_requested_sets"} {
				require.Len(t, advanced[table], 2)
				require.Equal(t, append(make([]byte, 15), 3), advanced[table][0][2])
				require.Equal(t, append(make([]byte, 15), 4), advanced[table][1][2])
			}
			require.Len(t, advanced["current_executions"], 1)
			require.Equal(t, append(make([]byte, 15), 4), advanced["current_executions"][0][2])
			require.Len(t, advanced["history_node"], 4)
			require.Len(t, advanced["history_tree"], 2)
			require.Len(t, advanced["replication_tasks"], 2)
			if shard == 221 {
				runRust()
			} else {
				require.NoError(t, store.DeleteWorkflowExecution(ctx, key))
			}
			for table, rows := range advanced {
				require.Equal(t, rows, readRows(t, db, table, shard), table)
				if shard != 220 && table != "buffered_events" {
					require.Equal(t, readRows(t, db, table, 220), rows, table)
				}
			}
			t.Logf("lost delete reply shard=%d delayed retry preserved B and C across 13 tables", shard)
			continue
		}
		if shard == 212 {
			runRust()
		} else {
			err := interrupted.DeleteWorkflowExecution(ctx, key)
			require.ErrorAs(t, err, new(*serviceerror.Unavailable))
			require.EqualError(t, err, "DeleteWorkflowExecution: failed to execute DeleteFromExecutions: interrupted after execution delete")
		}
		check(0)
		if shard == 211 {
			runRust()
		} else {
			require.NoError(t, store.DeleteWorkflowExecution(ctx, key))
		}
		check(1)
		require.NoError(t, store.DeleteWorkflowExecution(ctx, key))
		check(1)
		t.Logf("delete recovery shard=%d rollback and retries preserved all successor rows", shard)
	}
}
