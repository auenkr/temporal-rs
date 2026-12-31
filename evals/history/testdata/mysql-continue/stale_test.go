package mysqlcontinue

import (
	"database/sql"
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	enums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
)

func staleWrites(t *testing.T, db *sql.DB, store p.ExecutionStore,
	seed func(int32, int64, int64) *p.InternalUpdateWorkflowExecutionRequest,
) {
	ctx := t.Context()
	const binary, text = enumspb.ENCODING_TYPE_PROTO3, enumspb.ENCODING_TYPE_JSON
	for i, pair := range [][2]enumspb.EncodingType{{binary, binary}, {text, binary}, {binary, text}, {text, text}} {
		shard := int32(90 + i)
		_, err := db.ExecContext(ctx, storeQuery(db, "INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (?, 10, ?, 'Proto3')"), shard, []byte{0})
		require.NoError(t, err)
		req := seed(shard, 10, 0)
		current := req.UpdateWorkflowMutation
		other := *req.NewWorkflowSnapshot
		state := &pb.WorkflowExecutionState{
			RunId: current.RunID, FirstExecutionRunId: "chain-root", CreateRequestId: "start",
			State: enums.WORKFLOW_EXECUTION_STATE_RUNNING, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			RequestIds: map[string]*pb.RequestIDInfo{"attached": {
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, EventId: 17, BufferedEventPosition: 3,
			}},
		}
		data, err := serialization.EncodeWithEncoding(state, pair[0])
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, storeQuery(db, `UPDATE current_executions SET create_request_id='column', data=?, data_encoding=?,
			state=3, status=4, last_write_version=91, start_time='2025-01-02 03:04:05.123456' WHERE shard_id=?`),
			data.Data, data.EncodingType.String(), shard)
		require.NoError(t, err)
		current.ExecutionStateBlob, err = serialization.EncodeWithEncoding(current.ExecutionState, pair[1])
		require.NoError(t, err)
		other.ExecutionStateBlob, err = serialization.EncodeWithEncoding(other.ExecutionState, pair[1])
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(marker(shard, "current"), current.ExecutionStateBlob.Data, 0600))
		require.NoError(t, os.WriteFile(marker(shard, "other"), other.ExecutionStateBlob.Data, 0600))
		stale := current
		stale.RunID, stale.ExecutionState, stale.ExecutionStateBlob = other.RunID, other.ExecutionState, other.ExecutionStateBlob
		reset := other
		reset.RunID, reset.ExecutionState, reset.ExecutionStateBlob = current.RunID, current.ExecutionState, current.ExecutionStateBlob
		before := creationRows(t, db, shard)
		var expected []any
		record := func(err error) { expected = append(expected, conflictDetails(t, err)) }
		update := &p.InternalUpdateWorkflowExecutionRequest{
			ShardID: shard, RangeID: 10, ArchetypeID: chasm.WorkflowArchetypeID,
			Mode: p.UpdateWorkflowModeUpdateCurrent, UpdateWorkflowMutation: stale,
		}
		record(store.UpdateWorkflowExecution(ctx, update))
		update.Mode, update.UpdateWorkflowMutation = p.UpdateWorkflowModeBypassCurrent, current
		record(store.UpdateWorkflowExecution(ctx, update))
		resolve := &p.InternalConflictResolveWorkflowExecutionRequest{
			ShardID: shard, RangeID: 10, ArchetypeID: chasm.WorkflowArchetypeID,
			Mode: p.ConflictResolveWorkflowModeUpdateCurrent, ResetWorkflowSnapshot: other,
		}
		record(store.ConflictResolveWorkflowExecution(ctx, resolve))
		resolve.ResetWorkflowSnapshot, resolve.CurrentWorkflowMutation = reset, &stale
		record(store.ConflictResolveWorkflowExecution(ctx, resolve))
		resolve.Mode, resolve.CurrentWorkflowMutation = p.ConflictResolveWorkflowModeBypassCurrent, nil
		record(store.ConflictResolveWorkflowExecution(ctx, resolve))
		require.Equal(t, before, creationRows(t, db, shard))
		require.NoError(t, os.WriteFile(marker(shard, "start"), nil, 0600))
		awaitFile(t, shard, "done")
		actual, err := os.ReadFile(marker(shard, "json"))
		require.NoError(t, err)
		want, err := json.Marshal(expected)
		require.NoError(t, err)
		require.JSONEq(t, string(want), string(actual))
		require.Equal(t, before, creationRows(t, db, shard))
		t.Logf("current=%s incoming=%s matched five Go conflicts and unchanged rows", pair[0], pair[1])
	}
}
