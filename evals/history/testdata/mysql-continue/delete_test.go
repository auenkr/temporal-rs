package mysqlcontinue

import (
	"database/sql"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	p "go.temporal.io/server/common/persistence"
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
