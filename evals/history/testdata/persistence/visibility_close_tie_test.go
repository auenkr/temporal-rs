package tests

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/namespace"
	persistencetests "go.temporal.io/server/common/persistence/persistence-tests"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/persistence/visibility/manager"
)

func TestRustVisibilityCloseTie(t *testing.T) {
	t.Run("default", func(t *testing.T) { compareCloseTie(t, selectedDatabase(t)) })
	if os.Getenv("RUST_STORE_DB") == "postgresql" {
		t.Run("pgx", func(t *testing.T) {
			compareCloseTie(t, rustDatabase{options: func() *persistencetests.TestBaseOptions {
				return persistencetests.GetPostgreSQLTestClusterOption(postgresql.PluginNamePGX, nil)
			}})
		})
	}
}

func compareCloseTie(t *testing.T, db rustDatabase) {
	s := newRustVisibilitySuite(db, allRust)
	s.SetT(t)
	s.SetupSuite()
	t.Cleanup(s.TearDownSuite)
	s.ctx, s.cancel = context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(s.cancel)
	ns := namespace.ID(uuid.NewString())
	stores := []manager.AdminVisibilityManager{s.goManager, s.VisibilityMgr.(manager.AdminVisibilityManager)}
	start := time.Date(2025, 3, 1, 12, 0, 0, 123456000, time.UTC)
	maxClose := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
	// Rows 1..5 share the SQL sort key, alternating NULL and a real
	// maxClose. The lowest run ID has a normal close and must come last.
	closed := map[int]time.Time{0: start.Add(time.Hour), 2: maxClose, 4: maxClose}
	runID := func(i int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", i) }
	for pos, i := range []int{4, 1, 3, 2, 0, 5} {
		writer := stores[pos%2]
		base := &manager.VisibilityRequestBase{
			NamespaceID: ns,
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: fmt.Sprintf("close-tie-%d", i), RunId: runID(i),
			},
			WorkflowTypeName: "close-tie", TaskQueue: "queue", TaskID: 10,
			StartTime: start, ExecutionTime: start, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		}
		require.NoError(t, writer.RecordWorkflowExecutionStarted(s.ctx,
			&manager.RecordWorkflowExecutionStartedRequest{VisibilityRequestBase: base}))
		if closeTime, ok := closed[i]; ok {
			base.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
			base.TaskID++
			require.NoError(t, stores[1-pos%2].RecordWorkflowExecutionClosed(s.ctx,
				&manager.RecordWorkflowExecutionClosedRequest{
					VisibilityRequestBase: base, CloseTime: closeTime, ExecutionDuration: time.Hour,
				}))
		}
	}

	for _, test := range []struct {
		query string
		order []int
	}{
		{"", []int{1, 2, 3, 4, 5, 0}},
		{"CloseTime is null", []int{1, 3, 5}},
		{"CloseTime is not null", []int{2, 4, 0}},
		{"WorkflowType = 'close-tie'", []int{1, 2, 3, 4, 5, 0}},
		{"WorkflowType = 'missing-migration-type'", nil},
	} {
		// Migration forwards an opaque token independently of the next page size.
		for _, sizes := range [][]int{{1}, {2}, {4}, {1, 3, 2, 1000}, {2, 1, 1000}} {
			for first := range stores {
				req := &manager.ListWorkflowExecutionsRequestV2{NamespaceID: ns, Query: test.query}
				offset := 0
				for page := 0; ; page++ {
					size := sizes[page%len(sizes)]
					req.PageSize = size
					want, err := stores[0].ListWorkflowExecutions(s.ctx, req)
					require.NoError(t, err)
					got, err := stores[1].ListWorkflowExecutions(s.ctx, req)
					require.NoError(t, err)
					n := min(size, len(test.order)-offset)
					require.Len(t, want.Executions, n, "query %q offset %d", test.query, offset)
					require.Len(t, got.Executions, n)
					for j, row := range want.Executions {
						i := test.order[offset+j]
						require.Equal(t, runID(i), row.GetExecution().GetRunId())
						requireSameMessage(t, row, got.Executions[j])
						if closeTime, ok := closed[i]; ok {
							require.NotNil(t, row.GetCloseTime())
							require.True(t, closeTime.Equal(row.GetCloseTime().AsTime()))
						} else {
							require.Nil(t, row.GetCloseTime())
						}
					}
					requireSamePageToken(t, page == 0, want.NextPageToken, got.NextPageToken)
					req.NextPageToken = want.NextPageToken
					if (first+page)%2 == 1 {
						req.NextPageToken = got.NextPageToken
					}
					require.Equal(t, n == size, len(req.NextPageToken) > 0)
					offset += n
					if len(req.NextPageToken) == 0 {
						require.Equal(t, len(test.order), offset)
						if len(sizes) > 1 {
							t.Logf("migration visibility query=%q first=%d sizes=%v pages=%d rows=%d terminal=%d", test.query, first, sizes, page+1, offset, n)
						}
						break
					}
					if n == size {
						cursor, err := sqlplugin.DeserializeVisibilityPageToken(req.NextPageToken)
						require.NoError(t, err)
						last := test.order[offset-1]
						require.Equal(t, runID(last), cursor.RunID)
						require.True(t, start.Equal(cursor.StartTime))
						expected := maxClose
						if last == 0 {
							expected = closed[0]
						}
						require.True(t, expected.Equal(cursor.CloseTime))
					}
				}
			}
		}
	}
}
