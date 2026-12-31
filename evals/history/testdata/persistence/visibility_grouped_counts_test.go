package tests

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/namespace"
	persistencetests "go.temporal.io/server/common/persistence/persistence-tests"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/persistence/visibility/manager"
)

func TestRustVisibilityGroupedCounts(t *testing.T) {
	t.Run("default", func(t *testing.T) { compareGroupedCounts(t, selectedDatabase(t)) })
	if os.Getenv("RUST_STORE_DB") == "postgresql" {
		t.Run("pgx", func(t *testing.T) {
			compareGroupedCounts(t, rustDatabase{options: func() *persistencetests.TestBaseOptions {
				return persistencetests.GetPostgreSQLTestClusterOption(postgresql.PluginNamePGX, nil)
			}})
		})
	}
}

func compareGroupedCounts(t *testing.T, db rustDatabase) {
	s := newRustVisibilitySuite(db, allRust)
	s.SetT(t)
	s.SetupSuite()
	t.Cleanup(s.TearDownSuite)
	s.ctx, s.cancel = context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(s.cancel)
	ns := namespace.ID(uuid.NewString())
	start := time.Date(2025, 3, 1, 12, 0, 0, 123456000, time.UTC)
	s.writeRecords(t, s.goManager, ns, "go", start)
	s.writeRecords(t, s.VisibilityMgr.(manager.AdminVisibilityManager), ns, "rust", start)

	// Each writer leaves two open rows (one missing Keyword01) and one
	// completed, failed and timed-out row. All have NULL namespace division.
	for _, tc := range []struct {
		filter string
		groups map[string]int64
	}{
		{"CloseTime is null", map[string]int64{"Running": 4}},
		{"CloseTime is not null", map[string]int64{"Completed": 2, "Failed": 2, "TimedOut": 2}},
		{"ExecutionStatus is null", map[string]int64{}},
		{"ExecutionStatus is not null and Keyword01 is null", map[string]int64{"Running": 2}},
		{"ExecutionStatus in (1, 'Completed', 3, 'Running')", map[string]int64{"Running": 4, "Completed": 2, "Failed": 2}},
		{"ExecutionStatus not in ('Running', 2)", map[string]int64{"Failed": 2, "TimedOut": 2}},
		{"CloseTime is null and ExecutionStatus in (2, 'Failed')", map[string]int64{}},
		{"(Keyword01 is null or ExecutionStatus in ('Failed', 7)) and ExecutionStatus != 2", map[string]int64{"Running": 2, "Failed": 2, "TimedOut": 2}},
		{"CloseTime is not null and ExecutionStatus in (1, 'WORKFLOW_EXECUTION_STATUS_COMPLETED')", map[string]int64{"Completed": 2}},
	} {
		t.Run(tc.filter, func(t *testing.T) {
			var total int64
			for _, count := range tc.groups {
				total += count
			}
			for _, field := range []string{"ExecutionStatus", "TemporalNamespaceDivision"} {
				req := &manager.CountWorkflowExecutionsRequest{NamespaceID: ns, Query: tc.filter + " group by " + field}
				want, err := s.goManager.CountWorkflowExecutions(s.ctx, req)
				require.NoError(t, err, req.Query)
				got, err := s.VisibilityMgr.CountWorkflowExecutions(s.ctx, req)
				require.NoError(t, err, req.Query)
				require.Equal(t, total, want.Count, req.Query)
				require.Equal(t, want.Count, got.Count, req.Query)
				require.Equal(t, sortedMessages(t, want.Groups), sortedMessages(t, got.Groups), req.Query)
				expected := tc.groups
				if field == "TemporalNamespaceDivision" && total > 0 {
					expected = map[string]int64{"": total}
				}
				buckets := make(map[string]int64)
				for _, group := range got.Groups {
					require.Len(t, group.GroupValues, 1)
					var key *string
					require.NoError(t, json.Unmarshal(group.GroupValues[0].Data, &key))
					require.NotNil(t, key)
					require.NotContains(t, buckets, *key)
					buckets[*key] = group.Count
				}
				require.Equal(t, expected, buckets, req.Query)
			}
		})
	}
	for _, filter := range []string{"ExecutionStatus in (1, null)", "ExecutionStatus in ('Running', 77)", "ExecutionStatus = null"} {
		req := &manager.CountWorkflowExecutionsRequest{NamespaceID: ns, Query: filter + " group by ExecutionStatus"}
		_, want := s.goManager.CountWorkflowExecutions(s.ctx, req)
		_, got := s.VisibilityMgr.CountWorkflowExecutions(s.ctx, req)
		require.Error(t, want, req.Query)
		requireSameError(t, want, got)
	}
}
