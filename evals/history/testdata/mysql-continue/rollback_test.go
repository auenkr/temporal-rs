package mysqlcontinue

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/service/history/tasks"
)

// The pointer check succeeds. Fail later in the current mutation or successor
// insert, after replacing the reset run's task, signal set and buffered events.
func conflictRollback(t *testing.T, db *sql.DB, store p.ExecutionStore,
	seed func(int32, int64, int64) *p.InternalUpdateWorkflowExecutionRequest,
) {
	ctx := t.Context()
	serializer := serialization.NewSerializer()
	task := func(id int64) map[tasks.Category][]p.InternalHistoryTask {
		return map[tasks.Category][]p.InternalHistoryTask{tasks.CategoryReplication: {{
			Key: tasks.NewImmediateKey(id), Blob: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{byte(id)}},
		}}}
	}
	prepare := func(shard int32) *p.InternalConflictResolveWorkflowExecutionRequest {
		_, err := db.ExecContext(ctx, storeQuery(db, "INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (?, 10, ?, 'Proto3')"), shard, []byte{0})
		require.NoError(t, err)
		fixture := seed(shard, 10, 0)
		snapshot := func(id int, state enums.WorkflowExecutionState) p.InternalWorkflowSnapshot {
			s := *fixture.NewWorkflowSnapshot
			s.RunID = fmt.Sprintf("00000000-0000-0000-0000-%012x", id)
			s.ExecutionState = &pb.WorkflowExecutionState{RunId: s.RunID, State: state}
			s.ExecutionStateBlob, err = serializer.WorkflowExecutionStateToBlob(s.ExecutionState)
			require.NoError(t, err)
			return s
		}
		base := snapshot(3, enums.WORKFLOW_EXECUTION_STATE_COMPLETED)
		base.SignalRequestedIDs = map[string]struct{}{"before": {}}
		for _, run := range []p.InternalWorkflowSnapshot{base, snapshot(4, enums.WORKFLOW_EXECUTION_STATE_COMPLETED)} {
			_, err = store.CreateWorkflowExecution(ctx, &p.InternalCreateWorkflowExecutionRequest{
				ShardID: shard, RangeID: 10, Mode: p.CreateWorkflowModeBypassCurrent,
				ArchetypeID: chasm.WorkflowArchetypeID, NewWorkflowSnapshot: run,
			})
			require.NoError(t, err)
		}
		_, err = db.ExecContext(ctx, storeQuery(db, `INSERT INTO buffered_events (shard_id,namespace_id,workflow_id,run_id,data,data_encoding)
			SELECT shard_id,namespace_id,workflow_id,run_id,data,data_encoding FROM executions WHERE shard_id=? AND run_id=?`),
			shard, append(make([]byte, 15), 3))
		require.NoError(t, err)
		base.DBRecordVersion, base.NextEventID = 2, 8
		base.SignalRequestedIDs = map[string]struct{}{"after": {}}
		base.Tasks = task(41)
		current := fixture.UpdateWorkflowMutation
		current.Tasks = task(42)
		next := snapshot(5, enums.WORKFLOW_EXECUTION_STATE_RUNNING)
		return &p.InternalConflictResolveWorkflowExecutionRequest{
			ShardID: shard, RangeID: 10, Mode: p.ConflictResolveWorkflowModeUpdateCurrent,
			ArchetypeID: chasm.WorkflowArchetypeID, ResetWorkflowSnapshot: base,
			CurrentWorkflowMutation: &current, NewWorkflowSnapshot: &next,
		}
	}
	tables := []string{"executions", "current_executions", "signals_requested_sets", "buffered_events", "replication_tasks"}
	rows := func(shard int32) map[string][][][]byte {
		r := make(map[string][][][]byte)
		for _, table := range tables {
			r[table] = readRows(t, db, table, shard)
		}
		return r
	}
	req := prepare(100)
	before := rows(100)
	require.Len(t, before["buffered_events"], 1)
	require.Len(t, before["signals_requested_sets"], 1)
	for step, version := range []int64{math.MinInt64, 0, 3, 2, 2, 2} {
		gate := int32(100 + step)
		req.CurrentWorkflowMutation.DBRecordVersion = version
		req.CurrentWorkflowMutation.Condition = 5
		var expected any
		if step == 5 {
			req = prepare(101)
			req.CurrentWorkflowMutation.DBRecordVersion = 2
			require.NoError(t, store.ConflictResolveWorkflowExecution(ctx, req))
			expected = "committed"
		} else {
			attempt := *req
			current := *req.CurrentWorkflowMutation
			next := *req.NewWorkflowSnapshot
			if step == 3 {
				current.Tasks = task(41)
			}
			if step == 4 {
				next.RunID = "00000000-0000-0000-0000-000000000004"
				next.ExecutionState = &pb.WorkflowExecutionState{RunId: next.RunID, State: enums.WORKFLOW_EXECUTION_STATE_RUNNING}
				var err error
				next.ExecutionStateBlob, err = serializer.WorkflowExecutionStateToBlob(next.ExecutionState)
				require.NoError(t, err)
			}
			attempt.CurrentWorkflowMutation, attempt.NewWorkflowSnapshot = &current, &next
			err := store.ConflictResolveWorkflowExecution(ctx, &attempt)
			switch e := err.(type) {
			case *serviceerror.Unavailable:
				require.Contains(t, []int{0, 3}, step)
				expected = "Unavailable"
			case *p.WorkflowConditionFailedError:
				expected = []any{e.Msg, e.NextEventID, e.DBRecordVersion}
			default:
				t.Fatalf("step %d unexpected Go response: %v", step, err)
			}
			require.Equal(t, before, rows(100))
		}
		require.NoError(t, os.WriteFile(marker(gate, "start"), nil, 0600))
		awaitFile(t, gate, "done")
		actual, err := os.ReadFile(marker(gate, "json"))
		require.NoError(t, err)
		want, err := json.Marshal(expected)
		require.NoError(t, err)
		require.JSONEq(t, string(want), string(actual))
		if step < 5 {
			require.Equal(t, before, rows(100))
		} else {
			after := rows(100)
			require.Equal(t, rows(101), after)
			require.Len(t, after["executions"], 4)
			require.Len(t, after["replication_tasks"], 2)
			require.Empty(t, after["buffered_events"])
			require.Equal(t, []byte("after"), after["signals_requested_sets"][0][3])
			require.Equal(t, append(make([]byte, 15), 5), after["current_executions"][0][2])
		}
		t.Logf("late conflict step=%d Go and Rust matched %s with identical rows", step, want)
	}
}

func updateBoundary(t *testing.T, db *sql.DB, store p.ExecutionStore,
	seed func(int32, int64, int64) *p.InternalUpdateWorkflowExecutionRequest,
) {
	ctx := t.Context()
	for _, shard := range []int32{110, 120, 130, 140, 150, 160} {
		// Ordinary update, ordinary continuation, guarded continuation.
		exhausted := shard >= 140
		guarded := shard == 130 || shard == 160
		initial := int64(math.MaxInt64 - 1)
		if exhausted {
			initial = math.MaxInt64
		}
		var req *p.InternalUpdateWorkflowExecutionRequest
		for _, id := range []int32{shard, shard + 1} {
			_, err := db.ExecContext(ctx, storeQuery(db, "INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (?, 10, ?, 'Proto3')"), id, []byte{0})
			require.NoError(t, err)
			req = seed(id, 10, 0)
			_, err = db.ExecContext(ctx, storeQuery(db, "UPDATE executions SET db_record_version=? WHERE shard_id=?"), initial, id)
			require.NoError(t, err)
		}
		if shard == 110 || shard == 140 {
			req.NewWorkflowSnapshot, req.NewWorkflowNewEvents = nil, nil
		}
		before := readRows(t, db, "executions", shard)
		pointer := readRows(t, db, "current_executions", shard)
		for step, version := range []int64{math.MinInt64, math.MaxInt64} {
			if exhausted {
				var stored int64
				require.NoError(t, db.QueryRowContext(ctx, storeQuery(db, "SELECT db_record_version FROM executions WHERE shard_id=?"), shard+1).Scan(&stored))
				require.Equal(t, int64(math.MaxInt64), stored)
				version = stored + 1
			}
			failed := exhausted || step == 0
			req.UpdateWorkflowMutation.DBRecordVersion = version
			err := store.UpdateWorkflowExecution(ctx, req)
			if failed {
				require.ErrorAs(t, err, new(*serviceerror.Unavailable))
			} else {
				require.NoError(t, err)
			}
			gate := shard + int32(step)
			require.NoError(t, os.WriteFile(marker(gate, "start"), nil, 0600))
			awaitFile(t, gate, "done")
			compare(t, db, shard+1, shard, guarded && failed)
			if failed {
				require.Equal(t, before, readRows(t, db, "executions", shard))
				require.Equal(t, pointer, readRows(t, db, "current_executions", shard))
			} else {
				require.NotEqual(t, before, readRows(t, db, "executions", shard))
			}
			if exhausted {
				require.Len(t, readRows(t, db, "history_node", shard+1), 1+len(req.NewWorkflowNewEvents))
				require.Len(t, readRows(t, db, "history_tree", shard+1), len(req.NewWorkflowNewEvents))
			}
			t.Logf("update boundary shard=%d stored=%d attempt=%d requested=%d failed=%t matched Go", shard, initial, step+1, version, failed)
		}
	}
}

// Each lane uses one shard throughout the failed attempt and cross-store retry.
func commitRecovery(t *testing.T, db *sql.DB, store, aborted p.ExecutionStore,
	seed func(int32, int64, int64) *p.InternalUpdateWorkflowExecutionRequest,
) {
	ctx := t.Context()
	for _, base := range []int32{170, 180} {
		for shard := base; shard <= base+2; shard++ {
			_, err := db.ExecContext(ctx, storeQuery(db, "INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (?, 10, ?, 'Proto3')"), shard, []byte{0})
			require.NoError(t, err)
			req := seed(shard, 10, 0)
			addUpdateEffects(req)
			if base == 170 {
				req.NewWorkflowSnapshot, req.NewWorkflowNewEvents = nil, nil
			}
			if shard == base {
				require.NoError(t, store.UpdateWorkflowExecution(ctx, req))
				continue
			}
			runRust := func() {
				require.NoError(t, os.WriteFile(marker(shard, "start"), nil, 0600))
				awaitFile(t, shard, "done")
			}
			before := readRows(t, db, "executions", shard)
			pointer := readRows(t, db, "current_executions", shard)
			if shard == base+1 {
				err := aborted.UpdateWorkflowExecution(ctx, req)
				require.ErrorAs(t, err, new(*serviceerror.Unavailable))
				require.ErrorContains(t, err, "injected mutable state commit failure")
			} else {
				runRust()
			}
			require.Equal(t, before, readRows(t, db, "executions", shard))
			require.Equal(t, pointer, readRows(t, db, "current_executions", shard))
			for _, table := range []string{"history_node", "history_tree"} {
				require.Equal(t, readRows(t, db, table, base), readRows(t, db, table, shard))
			}
			require.Len(t, readRows(t, db, "history_node", shard), 1+len(req.NewWorkflowNewEvents))
			for _, table := range []string{"signals_requested_sets", "replication_tasks"} {
				require.Empty(t, readRows(t, db, table, shard))
			}
			_, err = db.ExecContext(ctx, storeQuery(db, "UPDATE shards SET range_id=11 WHERE shard_id=?"), shard)
			require.NoError(t, err)
			if shard == base+1 {
				runRust()
			} else {
				req.RangeID = 11
				require.NoError(t, store.UpdateWorkflowExecution(ctx, req))
			}
			compare(t, db, base, shard, false)
			for _, table := range []string{"signals_requested_sets", "replication_tasks"} {
				want := readRows(t, db, table, base)
				require.Len(t, want, 1)
				require.Equal(t, want, readRows(t, db, table, shard))
			}
			t.Logf("shard=%d mixed retry after commit failure matched single Go write", shard)
		}
	}
}

func addUpdateEffects(req *p.InternalUpdateWorkflowExecutionRequest) {
	req.UpdateWorkflowMutation.DBRecordVersion = 2
	req.UpdateWorkflowMutation.UpsertSignalRequestedIDs = map[string]struct{}{"recovered": {}}
	req.UpdateWorkflowMutation.Tasks = map[tasks.Category][]p.InternalHistoryTask{tasks.CategoryReplication: {{
		Key: tasks.NewImmediateKey(42), Blob: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{42}},
	}}}
}

func lostUpdate(t *testing.T, db *sql.DB, store, lost p.ExecutionStore,
	seed func(int32, int64, int64) *p.InternalUpdateWorkflowExecutionRequest,
) {
	ctx := t.Context()
	serializer := serialization.NewSerializer()
	var oracle []byte
	for shard := int32(190); shard <= 193; shard++ {
		_, err := db.ExecContext(ctx, storeQuery(db, "INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (?, 10, ?, 'Proto3')"), shard, []byte{0})
		require.NoError(t, err)
		req := seed(shard, 10, 0)
		addUpdateEffects(req)
		req.NewWorkflowSnapshot, req.NewWorkflowNewEvents = nil, nil
		m := &req.UpdateWorkflowMutation
		m.ExecutionState.State = enums.WORKFLOW_EXECUTION_STATE_RUNNING
		m.ExecutionStateBlob, err = serializer.WorkflowExecutionStateToBlob(m.ExecutionState)
		require.NoError(t, err)
		if shard == 190 {
			require.NoError(t, store.UpdateWorkflowExecution(ctx, req))
			continue
		}
		check := func() {
			compare(t, db, 190, shard, false)
			for _, table := range []string{"history_node", "signals_requested_sets", "replication_tasks"} {
				rows := readRows(t, db, table, shard)
				require.Len(t, rows, 1)
				require.Equal(t, readRows(t, db, table, 190), rows)
			}
		}
		runRust := func() {
			require.NoError(t, os.WriteFile(marker(shard, "start"), nil, 0600))
			awaitFile(t, shard, "done")
		}
		if shard == 193 {
			runRust()
		} else {
			err := lost.UpdateWorkflowExecution(ctx, req)
			require.ErrorAs(t, err, new(*serviceerror.Unavailable))
			require.ErrorContains(t, err, "lost Continue-As-New reply")
		}
		check()
		_, err = db.ExecContext(ctx, storeQuery(db, "UPDATE shards SET range_id=11 WHERE shard_id=? AND range_id=10"), shard)
		require.NoError(t, err)
		if shard == 192 {
			runRust()
			actual, err := os.ReadFile(marker(shard, "json"))
			require.NoError(t, err)
			require.JSONEq(t, string(oracle), string(actual))
		} else {
			req.RangeID = 11
			var conflict *p.WorkflowConditionFailedError
			require.ErrorAs(t, store.UpdateWorkflowExecution(ctx, req), &conflict)
			require.EqualValues(t, 7, conflict.NextEventID)
			require.EqualValues(t, 2, conflict.DBRecordVersion)
			actual, err := json.Marshal([]any{conflict.Msg, conflict.NextEventID, conflict.DBRecordVersion})
			require.NoError(t, err)
			if shard == 191 {
				oracle = actual
			} else {
				require.JSONEq(t, string(oracle), string(actual))
			}
		}
		check()
		t.Logf("ordinary lost reply shard=%d preserved single Go write, replay=%s", shard, oracle)
	}
}
