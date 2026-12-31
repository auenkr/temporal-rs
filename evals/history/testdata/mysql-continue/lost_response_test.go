package mysqlcontinue

import (
	"database/sql"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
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
	for _, shard := range []int32{60, 61, 62, 63, 64, 65, 70, 71, 72, 73, 74, 75} {
		delayed := shard >= 70
		lane := shard % 10
		baseline := shard - lane
		_, err := db.ExecContext(ctx, "INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (?, 10, X'00', 'Proto3')", shard)
		require.NoError(t, err)
		req := seed(shard, 10, 0)
		req.UpdateWorkflowMutation.DBRecordVersion = 2
		switch {
		case lane == 0:
			require.NoError(t, store.UpdateWorkflowExecution(ctx, req))
			checkSuccessor(t, db, shard)
			if !delayed {
				continue
			}
		case lane <= 3:
			err := lost.UpdateWorkflowExecution(ctx, req)
			require.ErrorAs(t, err, new(*serviceerror.Unavailable))
			require.ErrorContains(t, err, "lost Continue-As-New reply")
		default:
			runRust(shard)
		}
		// Observe the real commit on a different connection before ownership moves.
		compare(t, db, 60, shard, false)
		if delayed {
			advanceSuccessor(t, store, req)
			checkLatest(t, db, shard)
			if lane == 0 {
				continue
			}
			compare(t, db, baseline, shard, false)
		}
		result, err := db.ExecContext(ctx, "UPDATE shards SET range_id=11 WHERE shard_id=? AND range_id=10", shard)
		require.NoError(t, err)
		n, err := result.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 1, n)
		req.RangeID = 11
		if lane == 2 || lane == 3 {
			runRust(shard)
		} else {
			var conflict *p.CurrentWorkflowConditionFailedError
			require.ErrorAs(t, store.UpdateWorkflowExecution(ctx, req), &conflict)
			if delayed {
				require.Equal(t, latestRun, conflict.RunID)
				require.Equal(t, req.UpdateWorkflowMutation.RunID, conflict.FirstExecutionRunID)
				require.EqualValues(t, 19, conflict.LastWriteVersion)
				require.Len(t, conflict.RequestIDs, 2)
				require.Equal(t, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, conflict.RequestIDs["latest-start"].GetEventType())
				require.EqualValues(t, 1, conflict.RequestIDs["latest-start"].GetEventId())
				require.EqualValues(t, 5, conflict.RequestIDs["attached"].GetEventId())
			} else {
				require.Equal(t, req.NewWorkflowSnapshot.RunID, conflict.RunID)
			}
			require.Equal(t, enums.WORKFLOW_EXECUTION_STATE_RUNNING, conflict.State)
		}
		if delayed {
			checkLatest(t, db, shard)
		} else {
			checkSuccessor(t, db, shard)
		}
		compare(t, db, baseline, shard, false)
		t.Logf("lost response shard %d replay identified the latest run and preserved all rows", shard)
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

const latestRun = "00000000-0000-0000-0000-000000000004"

// Continue B to C without mutating the A-to-B request that will be replayed.
// C models a legacy blob missing its start entry but retaining an attached ID.
func advanceSuccessor(t *testing.T, store p.ExecutionStore, original *p.InternalUpdateWorkflowExecutionRequest) {
	t.Helper()
	req := *original
	middle := original.NewWorkflowSnapshot
	serializer := serialization.NewSerializer()
	encode := func(state *pb.WorkflowExecutionState) *commonpb.DataBlob {
		data, err := serializer.WorkflowExecutionStateToBlob(state)
		require.NoError(t, err)
		return data
	}
	req.UpdateWorkflowMutation.RunID = middle.RunID
	req.UpdateWorkflowMutation.ExecutionState = &pb.WorkflowExecutionState{
		RunId: middle.RunID, State: enums.WORKFLOW_EXECUTION_STATE_COMPLETED,
		FirstExecutionRunId: original.UpdateWorkflowMutation.RunID,
	}
	req.UpdateWorkflowMutation.ExecutionStateBlob = encode(req.UpdateWorkflowMutation.ExecutionState)
	next := *middle
	next.RunID = latestRun
	next.LastWriteVersion = 19
	next.ExecutionState = &pb.WorkflowExecutionState{
		RunId: latestRun, State: enums.WORKFLOW_EXECUTION_STATE_RUNNING,
		FirstExecutionRunId: original.UpdateWorkflowMutation.RunID, CreateRequestId: "latest-start",
		RequestIds: map[string]*pb.RequestIDInfo{"attached": {EventId: 5}},
	}
	next.ExecutionStateBlob = encode(next.ExecutionState)
	req.NewWorkflowSnapshot = &next
	closeNode := *original.UpdateWorkflowNewEvents[0]
	closeNode.BranchInfo = original.NewWorkflowNewEvents[0].BranchInfo
	closeNode.Node.PrevTransactionID = 7
	closeNode.Node.TransactionID = 8
	startNode := *original.NewWorkflowNewEvents[0]
	startNode.BranchInfo = &pb.HistoryBranch{
		TreeId: "00000000-0000-0000-0000-00000000001f", BranchId: "00000000-0000-0000-0000-000000000029",
	}
	startNode.Node.TransactionID = 9
	req.UpdateWorkflowNewEvents = []*p.InternalAppendHistoryNodesRequest{&closeNode}
	req.NewWorkflowNewEvents = []*p.InternalAppendHistoryNodesRequest{&startNode}
	require.NoError(t, store.UpdateWorkflowExecution(t.Context(), &req))
}

func checkLatest(t *testing.T, db *sql.DB, shard int32) {
	t.Helper()
	var runs, current, nodes, trees int
	err := db.QueryRowContext(t.Context(), `SELECT
		(SELECT COUNT(*) FROM executions WHERE shard_id=?),
		(SELECT COUNT(*) FROM current_executions WHERE shard_id=? AND run_id=UUID_TO_BIN(?)
			AND last_write_version=19 AND create_request_id='latest-start'),
		(SELECT COUNT(*) FROM history_node WHERE shard_id=?),
		(SELECT COUNT(*) FROM history_tree WHERE shard_id=?)`,
		shard, shard, latestRun, shard, shard).Scan(&runs, &current, &nodes, &trees)
	require.NoError(t, err)
	require.Equal(t, []int{3, 1, 4, 2}, []int{runs, current, nodes, trees})
}
