package mysqlcontinue

import (
	"database/sql"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"google.golang.org/protobuf/proto"
)

func staleWrites(t *testing.T, db *sql.DB, store p.ExecutionStore,
	seed func(int32, int64, int64) *p.InternalUpdateWorkflowExecutionRequest,
) {
	ctx := t.Context()
	const binary, text = enumspb.ENCODING_TYPE_PROTO3, enumspb.ENCODING_TYPE_JSON
	pairs := [][2]enumspb.EncodingType{{binary, binary}, {text, binary}, {binary, text}, {text, text}}
	for i := range 9 {
		pair := [2]enumspb.EncodingType{text, text}
		if i < len(pairs) {
			pair = pairs[i]
		}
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
		if shard >= 94 {
			state.CreateRequestId = "Running"
			state.Status = enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW
			state.RequestIds["WorkflowExecutionSignaled"] = state.RequestIds["attached"]
			delete(state.RequestIds, "attached")
		}
		data, err := serialization.EncodeWithEncoding(state, pair[0])
		require.NoError(t, err)
		if shard >= 94 && shard != 95 {
			data.Data = legacyEnums(data.Data, shard)
			if shard != 98 {
				var decoded pb.WorkflowExecutionState
				require.NoError(t, serialization.Decode(data, &decoded))
				require.True(t, proto.Equal(state, &decoded))
			}
		}
		if shard >= 94 {
			require.NoError(t, os.WriteFile(marker(shard, "stored"), data.Data, 0600))
		}
		_, err = db.ExecContext(ctx, storeQuery(db, `UPDATE current_executions SET create_request_id='column', data=?, data_encoding=?,
			state=3, status=4, last_write_version=91, start_time='2025-01-02 03:04:05.123456' WHERE shard_id=?`),
			data.Data, data.EncodingType.String(), shard)
		require.NoError(t, err)
		current.ExecutionStateBlob, err = serialization.EncodeWithEncoding(current.ExecutionState, pair[1])
		require.NoError(t, err)
		other.ExecutionStateBlob, err = serialization.EncodeWithEncoding(other.ExecutionState, pair[1])
		require.NoError(t, err)
		if shard >= 95 {
			current.ExecutionStateBlob.Data = legacyEnums(current.ExecutionStateBlob.Data, shard)
			other.ExecutionStateBlob.Data = legacyEnums(other.ExecutionStateBlob.Data, shard)
			require.NoError(t, serialization.Decode(current.ExecutionStateBlob, current.ExecutionState))
			require.NoError(t, serialization.Decode(other.ExecutionStateBlob, other.ExecutionState))
		}
		require.NoError(t, os.WriteFile(marker(shard, "current"), current.ExecutionStateBlob.Data, 0600))
		require.NoError(t, os.WriteFile(marker(shard, "other"), other.ExecutionStateBlob.Data, 0600))
		stale := current
		stale.RunID, stale.ExecutionState, stale.ExecutionStateBlob = other.RunID, other.ExecutionState, other.ExecutionStateBlob
		reset := other
		reset.RunID, reset.ExecutionState, reset.ExecutionStateBlob = current.RunID, current.ExecutionState, current.ExecutionStateBlob
		before := creationRows(t, db, shard)
		var expected []any
		record := func(err error) {
			if shard == 98 {
				require.ErrorAs(t, err, new(*serviceerror.Unavailable))
				expected = append(expected, "Unavailable")
				return
			}
			expected = append(expected, conflictDetails(t, err))
		}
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
		t.Logf("shard=%d current=%s incoming=%s matched five Go outcomes and unchanged rows", shard, pair[0], pair[1])
	}
}

// Replace only canonical enum values. The fixture also has literal request IDs
// that look like aliases and must survive untouched.
func legacyEnums(data []byte, shard int32) []byte {
	state, status, event := "Running", "ContinuedAsNew", "WorkflowExecutionSignaled"
	switch shard {
	case 96:
		state, status, event = "running", "continuedAsNew", "workflowExecutionSignaled"
	case 97:
		state, status, event = "RUNNING", "CONTINUED_AS_NEW", "WORKFLOW_EXECUTION_SIGNALED"
	case 98:
		event = "NotARealEvent"
	}
	s := strings.NewReplacer(
		"WORKFLOW_EXECUTION_STATE_RUNNING", state,
		"WORKFLOW_EXECUTION_STATE_COMPLETED", "Completed",
		"WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW", status,
		"EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED", event,
	).Replace(string(data))
	if shard == 97 {
		s = strings.NewReplacer("requestIds", "request_ids", "eventType", "event_type").Replace(s)
	}
	return []byte(s)
}
