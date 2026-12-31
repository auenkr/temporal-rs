package tests

import (
	"context"
	"fmt"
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

func TestRustVisibilityDatetimeFilter(t *testing.T) {
	t.Run("default", func(t *testing.T) { compareDatetimeFilter(t, selectedDatabase(t)) })
	if os.Getenv("RUST_STORE_DB") == "postgresql" {
		t.Run("pgx", func(t *testing.T) {
			compareDatetimeFilter(t, rustDatabase{options: func() *persistencetests.TestBaseOptions {
				return persistencetests.GetPostgreSQLTestClusterOption(postgresql.PluginNamePGX, nil)
			}})
		})
	}
}

func compareDatetimeFilter(t *testing.T, db rustDatabase) {
	s := newRustVisibilitySuite(db, allRust)
	s.SetT(t)
	s.SetupSuite()
	t.Cleanup(s.TearDownSuite)
	s.ctx, s.cancel = context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(s.cancel)
	ns := namespace.ID(uuid.NewString())
	// SQLite's generated Datetime01 column retains milliseconds. Use the
	// same precision everywhere to isolate offset parsing and SQL NULLs.
	start := time.Date(2025, 3, 1, 12, 0, 0, 123000000, time.UTC)
	s.writeRecords(t, s.goManager, ns, "go", start)
	s.writeRecords(t, s.VisibilityMgr.(manager.AdminVisibilityManager), ns, "rust", start)

	// Both writers omit Datetime01 on row zero. Each subsequent row i
	// carries start + i minutes + i seconds.
	const first = "'2025-03-02T12:01:01.123+24:00'"
	for _, tc := range []struct {
		query string
		rows  []int
	}{
		{"Datetime01 = " + first, []int{1}},
		{"Datetime01 = '2025-02-28T12:01:01.123-24:00'", []int{1}},
		{"Datetime01 = '2025-03-02T12:01:01,123+23:60'", []int{1}},
		{"Datetime01 = '2025-03-02T13:01:01.123+24:60'", []int{1}},
		{"Datetime01 != " + first, []int{2, 3, 4}},
		{"Datetime01 is null or Datetime01 = " + first, []int{0, 1}},
		{"Datetime01 is not null and Datetime01 <= " + first, []int{1}},
		{"Datetime01 between " + first + " and '2025-02-28T12:03:03.123-24:00'", []int{1, 2, 3}},
		{"Datetime01 not between " + first + " and '2025-02-28T12:03:03.123-24:00'", []int{4}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			var expected []string
			for _, i := range tc.rows {
				expected = append(expected, fmt.Sprintf("go-%d", i), fmt.Sprintf("rust-%d", i))
			}
			for _, reader := range []manager.VisibilityManager{s.goManager, s.VisibilityMgr} {
				page, err := reader.ListWorkflowExecutions(s.ctx, &manager.ListWorkflowExecutionsRequestV2{
					NamespaceID: ns, Query: tc.query, PageSize: 11,
				})
				require.NoError(t, err)
				var ids []string
				for _, row := range page.Executions {
					ids = append(ids, row.GetExecution().GetWorkflowId())
				}
				require.ElementsMatch(t, expected, ids)
				count, err := reader.CountWorkflowExecutions(s.ctx, &manager.CountWorkflowExecutionsRequest{
					NamespaceID: ns, Query: tc.query,
				})
				require.NoError(t, err)
				require.EqualValues(t, len(expected), count.Count)
			}
		})
	}
	for _, offset := range []string{"+25:00", "-24:61"} {
		query := "Datetime01 is null or Datetime01 = '2025-03-01T12:01:01.123" + offset + "'"
		_, err := s.goManager.CountWorkflowExecutions(s.ctx, &manager.CountWorkflowExecutionsRequest{
			NamespaceID: ns, Query: query,
		})
		require.ErrorContains(t, err, "unable to parse datetime")
		s.compare(t, ns, query)
	}
}
