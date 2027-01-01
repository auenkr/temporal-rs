package mysqlcontinue

import (
	"database/sql"
	"fmt"
	"os"
	"testing"

	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	enums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	storeSQL "go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/mysql"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/resolver"
)

func TestMySQLContinue(t *testing.T) {
	runWorkflowStore(t, sqlplugin.PluginNameMySQL)
}

func TestPostgresCreationConflicts(t *testing.T) {
	runWorkflowStore(t, sqlplugin.PluginNamePostgreSQL)
}

func TestSQLRollback(t *testing.T) {
	require.Contains(t, []string{sqlplugin.PluginNameMySQL, sqlplugin.PluginNamePostgreSQL}, os.Getenv("RESET_FENCE_STORE"))
	runWorkflowStore(t, os.Getenv("RESET_FENCE_STORE"))
}

func TestSQLStaleWrites(t *testing.T) {
	require.Contains(t, []string{sqlplugin.PluginNameMySQL, sqlplugin.PluginNamePostgreSQL}, os.Getenv("RESET_FENCE_STORE"))
	runWorkflowStore(t, os.Getenv("RESET_FENCE_STORE"))
}

func runWorkflowStore(t *testing.T, plugin string) {
	require.Equal(t, plugin, os.Getenv("RESET_FENCE_STORE"))
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.NotEmpty(t, os.Getenv("CONTINUE_GATE"))
	ctx := t.Context()
	driver, dsn := "mysql", "root:temporal@tcp(127.0.0.1:33306)/reset_fences"
	addr, user := "127.0.0.1:33306", "root"
	if plugin == sqlplugin.PluginNamePostgreSQL {
		driver, dsn = "postgres", "postgres://temporal:temporal@127.0.0.1:5432/reset_fences?sslmode=disable"
		addr, user = "127.0.0.1:5432", "temporal"
	}
	db, err := sql.Open(driver, dsn)
	require.NoError(t, err)
	defer db.Close()
	logger := log.NewNoopLogger()
	conn, err := storeSQL.NewSQLDB(sqlplugin.DbKindMain, &config.SQL{
		PluginName: plugin, DatabaseName: "reset_fences",
		ConnectProtocol: "tcp", ConnectAddr: addr,
		User: user, Password: "temporal", MaxConns: 4, MaxIdleConns: 2,
	}, resolver.NewNoopResolver(), logger, metrics.NoopMetricsHandler)
	require.NoError(t, err)
	defer conn.Close()
	serializer := serialization.NewSerializer()
	store, err := storeSQL.NewSQLExecutionStore(conn, logger, serializer)
	require.NoError(t, err)

	seed := func(shard int32, owner, index int64) *p.InternalUpdateWorkflowExecutionRequest {
		workflow := fmt.Sprintf("continue-%d", index)
		id := func(n int64) string { return fmt.Sprintf("00000000-0000-0000-0000-%012x", 100*index+n) }
		blob := func(b byte) *commonpb.DataBlob {
			return &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{b}}
		}
		snapshot := func(run int64, state enums.WorkflowExecutionState) p.InternalWorkflowSnapshot {
			s := &pb.WorkflowExecutionState{RunId: id(run), State: state}
			data, err := serializer.WorkflowExecutionStateToBlob(s)
			require.NoError(t, err)
			return p.InternalWorkflowSnapshot{
				NamespaceID: "00000000-0000-0000-0000-000000000001", WorkflowID: workflow, RunID: id(run),
				ExecutionState: s, ExecutionStateBlob: data, ExecutionInfoBlob: blob(1),
				DBRecordVersion: 1, NextEventID: 6,
			}
		}
		_, err := store.CreateWorkflowExecution(ctx, &p.InternalCreateWorkflowExecutionRequest{
			ShardID: shard, RangeID: owner, Mode: p.CreateWorkflowModeBrandNew, ArchetypeID: chasm.WorkflowArchetypeID,
			NewWorkflowSnapshot: snapshot(2, enums.WORKFLOW_EXECUTION_STATE_RUNNING),
		})
		require.NoError(t, err)
		node := func(n int64) []*p.InternalAppendHistoryNodesRequest {
			return []*p.InternalAppendHistoryNodesRequest{{
				ShardID: shard, IsNewBranch: n == 1, TreeInfo: blob(3),
				BranchInfo: &pb.HistoryBranch{TreeId: id(10 + n), BranchId: id(20 + n)},
				Node:       p.InternalHistoryNode{NodeID: n, TransactionID: 7, Events: blob(byte(n))},
			}}
		}
		old := snapshot(2, enums.WORKFLOW_EXECUTION_STATE_COMPLETED)
		next := snapshot(3, enums.WORKFLOW_EXECUTION_STATE_RUNNING)
		return &p.InternalUpdateWorkflowExecutionRequest{
			ShardID: shard, RangeID: owner, Mode: p.UpdateWorkflowModeUpdateCurrent, ArchetypeID: chasm.WorkflowArchetypeID,
			UpdateWorkflowMutation: p.InternalWorkflowMutation{
				NamespaceID: "00000000-0000-0000-0000-000000000001", WorkflowID: workflow, RunID: id(2),
				ExecutionState: old.ExecutionState, ExecutionStateBlob: old.ExecutionStateBlob,
				ExecutionInfoBlob: blob(2), NextEventID: 7, DBRecordVersion: 3,
			},
			UpdateWorkflowNewEvents: node(6), NewWorkflowSnapshot: &next, NewWorkflowNewEvents: node(1),
		}
	}
	if os.Getenv("SQL_ROLLBACK") == "true" {
		cfg := config.SQL{PluginName: plugin, DatabaseName: "reset_fences", ConnectProtocol: "tcp", ConnectAddr: addr, User: user, Password: "temporal", MaxConns: 4, MaxIdleConns: 2}
		userDataBoundary(t, db, cfg)
		metadataBoundaries(t, db, cfg)
		conflictRollback(t, db, store, seed)
		updateBoundary(t, db, store, seed)
		aborted, err := storeSQL.NewSQLExecutionStore(&gatedDB{DB: conn, abortCommit: true}, logger, serializer)
		require.NoError(t, err)
		commitRecovery(t, db, store, aborted, seed)
		lost, err := storeSQL.NewSQLExecutionStore(&gatedDB{DB: conn, loseAck: true}, logger, serializer)
		require.NoError(t, err)
		lostUpdate(t, db, store, lost, seed)
		deleteRuns(t, db, store, seed)
		interrupted, err := storeSQL.NewSQLExecutionStore(&gatedDB{DB: conn, abortDelete: true}, logger, serializer)
		require.NoError(t, err)
		deleteRecovery(t, db, store, interrupted, lost, seed)
		listConcrete(t, db, store, p.NewExecutionManager(store, serializer, nil, logger, nil, nil))
		return
	}
	if os.Getenv("STALE_WRITES") == "true" {
		staleWrites(t, db, store, seed)
		return
	}
	if plugin == sqlplugin.PluginNamePostgreSQL {
		creationConflicts(t, db, store, seed)
		return
	}
	deadlocks := deadlockCount(t, db)
	for _, shard := range []int32{31, 32, 33, 34} {
		overlap(t, db, shard, shard >= 33, shard%2 == 0)
		awaitFile(t, shard, "done")
	}
	loadTest(t, db, store, seed, func(gate int32) p.ExecutionStore {
		gated, err := storeSQL.NewSQLExecutionStore(&gatedDB{DB: conn, gate: gate}, logger, serializer)
		require.NoError(t, err)
		return gated
	})
	lost, err := storeSQL.NewSQLExecutionStore(&gatedDB{DB: conn, loseAck: true}, logger, serializer)
	require.NoError(t, err)
	lostResponse(t, db, store, lost, seed)
	creationConflicts(t, db, store, seed)
	for _, shard := range []int32{21, 23, 41, 43} {
		_, err := db.ExecContext(ctx, "INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (?, 10, X'00', 'Proto3')", shard)
		require.NoError(t, err)
		req := seed(shard, 10, 0)
		next := req.NewWorkflowSnapshot
		if shard >= 41 {
			req.UpdateWorkflowMutation.DBRecordVersion = 2
			gated, err := storeSQL.NewSQLExecutionStore(&gatedDB{DB: conn}, logger, serializer)
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() { done <- gated.UpdateWorkflowExecution(ctx, req) }()
			overlap(t, db, shard, shard == 43, false)
			require.NoError(t, <-done)
			req.NewWorkflowSnapshot = nil
			req.UpdateWorkflowNewEvents, req.NewWorkflowNewEvents = nil, nil
			req.UpdateWorkflowMutation.RunID = next.RunID
			req.UpdateWorkflowMutation.ExecutionState = next.ExecutionState
			req.UpdateWorkflowMutation.ExecutionStateBlob = next.ExecutionStateBlob
			require.ErrorAs(t, store.UpdateWorkflowExecution(ctx, req), new(*p.ShardOwnershipLostError))
			req.RangeID = 11
			require.NoError(t, store.UpdateWorkflowExecution(ctx, req))
			compare(t, db, shard, shard-10, false)
			compare(t, db, shard, shard-9, false)
			continue
		}
		if shard == 21 {
			require.ErrorAs(t, store.UpdateWorkflowExecution(ctx, req), new(*p.WorkflowConditionFailedError))
			compare(t, db, shard, 11, false)
			compare(t, db, shard, 17, true)
			req.UpdateWorkflowMutation.DBRecordVersion = 2
			require.NoError(t, store.UpdateWorkflowExecution(ctx, req))
			compare(t, db, shard, 12, false)
		} else {
			_, err = db.ExecContext(ctx, "UPDATE shards SET range_id=11 WHERE shard_id=?", shard)
			require.NoError(t, err)
			req.UpdateWorkflowMutation.DBRecordVersion = 2
			require.ErrorAs(t, store.UpdateWorkflowExecution(ctx, req), new(*p.ShardOwnershipLostError))
			compare(t, db, shard, 13, false)
			compare(t, db, shard, 14, true)
			req.RangeID = 11
			require.NoError(t, store.UpdateWorkflowExecution(ctx, req))
			compare(t, db, shard, 15, false)
			compare(t, db, shard, 16, false)
		}
	}
	require.Equal(t, deadlocks, deadlockCount(t, db), "unexpected InnoDB deadlock")
}

// Compare every persisted column except the fixture's shard key. Scan into
// []byte so SQL NULL remains distinct from an empty string or blob.
func compare(t *testing.T, db *sql.DB, goShard, rustShard int32, guardedFailure bool) {
	t.Helper()
	for _, table := range []string{"executions", "current_executions", "history_node", "history_tree"} {
		want, got := readRows(t, db, table, goShard), readRows(t, db, table, rustShard)
		if guardedFailure && (table == "history_node" || table == "history_tree") {
			require.NotEmpty(t, want)
			require.Empty(t, got)
		} else {
			require.Equal(t, want, got, "%s Go shard %d Rust shard %d", table, goShard, rustShard)
		}
		t.Logf("%s Go shard %d rows=%d Rust shard %d rows=%d", table, goShard, len(want), rustShard, len(got))
	}
}

func storeQuery(db *sql.DB, query string) string {
	if _, ok := db.Driver().(*pq.Driver); ok {
		return sqlx.Rebind(sqlx.DOLLAR, query)
	}
	return query
}

func readRows(t *testing.T, db *sql.DB, table string, shard int32) [][][]byte {
	rows, err := db.QueryContext(t.Context(), storeQuery(db, "SELECT * FROM "+table+" WHERE shard_id=? ORDER BY 2,3,4"), shard)
	require.NoError(t, err)
	defer rows.Close()
	cols, err := rows.Columns()
	require.NoError(t, err)
	require.Equal(t, "shard_id", cols[0])
	var result [][][]byte
	for rows.Next() {
		values := make([][]byte, len(cols))
		ptrs := make([]any, len(cols))
		for i := range values {
			ptrs[i] = &values[i]
		}
		require.NoError(t, rows.Scan(ptrs...))
		result = append(result, values[1:])
	}
	require.NoError(t, rows.Err())
	return result
}
