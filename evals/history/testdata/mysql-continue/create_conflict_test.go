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

// Use the very same rows for both stores. No history append precedes these
// attempts, so a rejected create must leave both tables byte-for-byte intact.
func creationConflicts(t *testing.T, db *sql.DB, store p.ExecutionStore,
	seed func(int32, int64, int64) *p.InternalUpdateWorkflowExecutionRequest,
) {
	ctx := t.Context()
	serializer := serialization.NewSerializer()
	blob := func(start string, ids map[string]*pb.RequestIDInfo) []byte {
		data, err := serializer.WorkflowExecutionStateToBlob(&pb.WorkflowExecutionState{
			RunId: "different-blob-run", FirstExecutionRunId: "chain-root",
			State: enums.WORKFLOW_EXECUTION_STATE_RUNNING, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			CreateRequestId: start, RequestIds: ids,
		})
		require.NoError(t, err)
		return data.Data
	}
	attached := &pb.RequestIDInfo{EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, EventId: 17, BufferedEventPosition: 3}
	cases := []struct {
		name, column, encoding string
		data                   []byte
	}{
		{"null payload", "column", "Proto3", nil},
		{"empty payload", "column", "Proto3", []byte{}},
		{"no encoding", "column", "", blob("ignored", nil)},
		{"empty legacy column", "", "", nil},
		{"missing map", "column", "Proto3", blob("start", nil)},
		{"empty blob ID", "column", "Proto3", blob("", nil)},
		{"attached only", "", "Proto3", blob("start", map[string]*pb.RequestIDInfo{"other": attached})},
		{"explicit start wins", "column", "Proto3", blob("start", map[string]*pb.RequestIDInfo{"start": attached})},
		{"empty key retained", "column", "Proto3", blob("", map[string]*pb.RequestIDInfo{"": attached})},
	}
	for i, tc := range cases {
		shard := int32(80 + i)
		_, err := db.ExecContext(ctx, storeQuery(db, "INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (?, 10, ?, 'Proto3')"), shard, []byte{0})
		require.NoError(t, err)
		fixture := seed(shard, 10, 0)
		_, err = db.ExecContext(ctx, storeQuery(db, `UPDATE current_executions SET create_request_id=?, data=?, data_encoding=?,
			state=3, status=4, last_write_version=91, start_time='2025-01-02 03:04:05.123456' WHERE shard_id=?`),
			tc.column, tc.data, tc.encoding, shard)
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, storeQuery(db, "UPDATE executions SET last_write_version=37 WHERE shard_id=?"), shard)
		require.NoError(t, err)
		before := creationRows(t, db, shard)
		var expected []any
		for _, mode := range []p.CreateWorkflowMode{p.CreateWorkflowModeBrandNew, p.CreateWorkflowModeUpdateCurrent, p.CreateWorkflowModeBypassCurrent} {
			req := &p.InternalCreateWorkflowExecutionRequest{
				ShardID: shard, RangeID: 10, Mode: mode, ArchetypeID: chasm.WorkflowArchetypeID,
				NewWorkflowSnapshot: *fixture.NewWorkflowSnapshot,
			}
			if mode == p.CreateWorkflowModeUpdateCurrent {
				req.PreviousRunID = fixture.UpdateWorkflowMutation.RunID
				req.PreviousLastWriteVersion = 91 // joined execution version is 37
			}
			if mode == p.CreateWorkflowModeBypassCurrent {
				req.NewWorkflowSnapshot.RunID = fixture.UpdateWorkflowMutation.RunID
				req.NewWorkflowSnapshot.ExecutionState = fixture.UpdateWorkflowMutation.ExecutionState
				req.NewWorkflowSnapshot.ExecutionStateBlob = fixture.UpdateWorkflowMutation.ExecutionStateBlob
			}
			_, err = store.CreateWorkflowExecution(ctx, req)
			expected = append(expected, conflictDetails(t, err))
		}
		require.Equal(t, before, creationRows(t, db, shard))
		require.NoError(t, os.WriteFile(marker(shard, "start"), nil, 0600))
		awaitFile(t, shard, "done")
		actual, err := os.ReadFile(marker(shard, "json"))
		require.NoError(t, err)
		want, err := json.Marshal(expected)
		require.NoError(t, err)
		require.JSONEq(t, string(want), string(actual), tc.name)
		require.Equal(t, before, creationRows(t, db, shard))
		t.Logf("creation conflict %s matched Go for three modes", tc.name)
	}
}

func creationRows(t *testing.T, db *sql.DB, shard int32) [][][]byte {
	t.Helper()
	var result [][][]byte
	for _, table := range []string{"current_executions", "executions"} {
		result = append(result, readRows(t, db, table, shard)...)
	}
	return result
}

func conflictDetails(t *testing.T, err error) []any {
	t.Helper()
	var conflict *p.CurrentWorkflowConditionFailedError
	require.ErrorAs(t, err, &conflict)
	require.NotNil(t, conflict.StartTime)
	ids := map[string][3]int64{}
	for key, info := range conflict.RequestIDs {
		ids[key] = [3]int64{int64(info.EventType), info.EventId, int64(info.BufferedEventPosition)}
	}
	return []any{conflict.Msg, conflict.RunID, conflict.FirstExecutionRunID,
		int32(conflict.State), int32(conflict.Status), conflict.LastWriteVersion, conflict.StartTime.UnixMicro(), ids}
}
