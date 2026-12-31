package tests

import (
	"context"
	stdsql "database/sql"
	"os"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/searchattribute/sadefs"
)

// TestRustMySQLChasmWriteOrder reads the CHASM index directly. Workflow
// visibility alias resolution can otherwise resolve the custom column instead.
func TestRustMySQLChasmWriteOrder(t *testing.T) {
	if os.Getenv("RUST_STORE_DB") != "mysql" {
		t.Skip("MySQL has a separate CHASM index table")
	}
	s := newRustVisibilitySuite(selectedDatabase(t), allRust)
	s.SetT(t)
	s.SetupSuite()
	t.Cleanup(s.TearDownSuite)
	s.ctx, s.cancel = context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(s.cancel)
	cluster := s.DefaultTestCluster.Config()
	cfg := cluster.DataStores[cluster.VisibilityStore].SQL
	dsn := mysql.NewConfig()
	dsn.User, dsn.Passwd = cfg.User, cfg.Password
	dsn.Net, dsn.Addr, dsn.DBName = "tcp", cfg.ConnectAddr, cfg.DatabaseName
	db, err := stdsql.Open("mysql", dsn.FormatDSN())
	require.NoError(t, err)
	defer db.Close()

	stores := []manager.AdminVisibilityManager{s.goManager, s.VisibilityMgr.(manager.AdminVisibilityManager)}
	start := time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)
	type state struct {
		main, index     string
		mainID, indexID int64
	}
	original := state{"start", "start", 30, 0}
	stale := state{"start", "stale", 30, 10}
	converged := state{"fresh", "fresh", 40, 40}
	closed := state{"closed", "closed", 50, 50}
	events := []struct {
		kind, label string
		id          int64
		want        state
	}{
		{"start", "start", 30, original},
		{"upsert", "stale", 10, stale},
		{"start", "delayed", 5, stale},
		{"close", "equal", 10, stale},
		{"start", "duplicate", 60, stale},
		{"upsert", "fresh", 40, converged},
		{"close", "late", 35, converged},
		{"close", "closed", 50, closed},
		{"start", "replayed", 30, closed},
	}
	for lane, name := range []string{"GoOnly", "GoFirst", "RustFirst"} {
		t.Run(name, func(t *testing.T) {
			ns := namespace.ID(uuid.NewString())
			run := uuid.NewString()
			for step, e := range events {
				writer := stores[0]
				if lane != 0 {
					writer = stores[(lane-1+step)%2]
				}
				base := &manager.VisibilityRequestBase{
					NamespaceID: ns, TaskID: e.id, WorkflowTypeName: e.label, TaskQueue: "queue",
					Execution: &commonpb.WorkflowExecution{WorkflowId: name, RunId: run},
					StartTime: start, ExecutionTime: start, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
					SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
						"TemporalKeyword01": sadefs.MustEncodeValue(e.label, enumspb.INDEXED_VALUE_TYPE_KEYWORD),
						"Keyword01":         sadefs.MustEncodeValue("unrelated", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
					}},
				}
				switch e.kind {
				case "start":
					require.NoError(t, writer.RecordWorkflowExecutionStarted(s.ctx,
						&manager.RecordWorkflowExecutionStartedRequest{VisibilityRequestBase: base}))
				case "upsert":
					require.NoError(t, writer.UpsertWorkflowExecution(s.ctx,
						&manager.UpsertWorkflowExecutionRequest{VisibilityRequestBase: base}))
				case "close":
					base.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
					require.NoError(t, writer.RecordWorkflowExecutionClosed(s.ctx,
						&manager.RecordWorkflowExecutionClosedRequest{
							VisibilityRequestBase: base, CloseTime: start.Add(time.Minute), ExecutionDuration: time.Minute,
						}))
				}

				var got state
				err := db.QueryRowContext(s.ctx, `SELECT ev.search_attributes->>'$.TemporalKeyword01',
					c.TemporalKeyword01, ev._version, c._version
					FROM executions_visibility ev JOIN chasm_search_attributes c USING (namespace_id, run_id)
					WHERE ev.namespace_id = ? AND ev.run_id = ?`, ns.String(), run).
					Scan(&got.main, &got.index, &got.mainID, &got.indexID)
				require.NoError(t, err, e.label)
				require.Equal(t, e.want, got, e.label)

				// Probe every candidate, including superseded values. The
				// namespace has one run, so no other match can be legitimate.
				for _, candidate := range events {
					var matched string
					err := db.QueryRowContext(s.ctx, `SELECT run_id FROM chasm_search_attributes
						FORCE INDEX (by_temporal_keyword_01)
						WHERE namespace_id = ? AND TemporalKeyword01 = ?`, ns.String(), candidate.label).Scan(&matched)
					if candidate.label == e.want.index {
						require.NoError(t, err, e.label)
						require.Equal(t, run, matched)
					} else {
						require.ErrorIs(t, err, stdsql.ErrNoRows, "after %s searching %s", e.label, candidate.label)
					}
				}
			}
		})
	}
}
