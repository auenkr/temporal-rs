package mysqlcontinue

import (
	"database/sql"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	enums "go.temporal.io/server/api/enums/v1"
	p "go.temporal.io/server/common/persistence"
)

// Go seeds every predecessor. Shard 60 is an untouched single Go commit,
// 61 is the Go replay oracle, and 62-65 cross the implementation boundary.
func lostResponse(t *testing.T, db *sql.DB, store, lost p.ExecutionStore,
	seed func(int32, int64, int64) *p.InternalUpdateWorkflowExecutionRequest,
) {
	ctx := t.Context()
	runRust := func(shard int32) {
		require.NoError(t, os.WriteFile(marker(shard, "start"), nil, 0600))
		awaitFile(t, shard, "done")
	}
	for shard := int32(60); shard <= 65; shard++ {
		_, err := db.ExecContext(ctx, "INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (?, 10, X'00', 'Proto3')", shard)
		require.NoError(t, err)
		req := seed(shard, 10, 0)
		req.UpdateWorkflowMutation.DBRecordVersion = 2
		switch {
		case shard == 60:
			require.NoError(t, store.UpdateWorkflowExecution(ctx, req))
			checkSuccessor(t, db, shard)
			continue
		case shard <= 63:
			err := lost.UpdateWorkflowExecution(ctx, req)
			require.ErrorAs(t, err, new(*serviceerror.Unavailable))
			require.ErrorContains(t, err, "lost Continue-As-New reply")
		default:
			runRust(shard)
		}
		// Observe the real commit on a different connection before ownership moves.
		compare(t, db, 60, shard, false)
		result, err := db.ExecContext(ctx, "UPDATE shards SET range_id=11 WHERE shard_id=? AND range_id=10", shard)
		require.NoError(t, err)
		n, err := result.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 1, n)
		req.RangeID = 11
		if shard == 62 || shard == 63 {
			runRust(shard)
		} else {
			var conflict *p.CurrentWorkflowConditionFailedError
			require.ErrorAs(t, store.UpdateWorkflowExecution(ctx, req), &conflict)
			require.Equal(t, req.NewWorkflowSnapshot.RunID, conflict.RunID)
			require.Equal(t, enums.WORKFLOW_EXECUTION_STATE_RUNNING, conflict.State)
		}
		checkSuccessor(t, db, shard)
		compare(t, db, 60, shard, false)
		t.Logf("lost response shard %d replay identified the committed successor and preserved all rows", shard)
	}
}

func checkSuccessor(t *testing.T, db *sql.DB, shard int32) {
	t.Helper()
	var runs, current, nodes, trees int
	err := db.QueryRowContext(t.Context(), `SELECT
		(SELECT COUNT(*) FROM executions WHERE shard_id=?),
		(SELECT COUNT(*) FROM current_executions c JOIN executions e
			USING (shard_id,namespace_id,workflow_id,run_id)
			WHERE shard_id=? AND run_id=UNHEX(LPAD('3',32,'0')) AND e.db_record_version=1),
		(SELECT COUNT(*) FROM history_node WHERE shard_id=? AND txn_id=-7
			AND ((node_id=1 AND data=X'01') OR (node_id=6 AND data=X'06'))),
		(SELECT COUNT(*) FROM history_tree WHERE shard_id=? AND data=X'03')`,
		shard, shard, shard, shard).Scan(&runs, &current, &nodes, &trees)
	require.NoError(t, err)
	require.Equal(t, []int{2, 1, 2, 1}, []int{runs, current, nodes, trees})
}
