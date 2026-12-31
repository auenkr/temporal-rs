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
	"google.golang.org/grpc/status"
)

func TestRustVisibilityCursorYear(t *testing.T) {
	compareVisibilityCursorYear(t, selectedDatabase(t))
}

func TestRustVisibilityCursorYearPGX(t *testing.T) {
	if os.Getenv("RUST_STORE_DB") != "postgresql" {
		t.Skip("PostgreSQL pgx only")
	}
	compareVisibilityCursorYear(t, rustDatabase{options: func() *persistencetests.TestBaseOptions {
		return persistencetests.GetPostgreSQLTestClusterOption(postgresql.PluginNamePGX, nil)
	}})
}

func compareVisibilityCursorYear(t *testing.T, db rustDatabase) {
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

	req := &manager.ListWorkflowExecutionsRequestV2{NamespaceID: ns, PageSize: 11}
	all, err := s.goManager.ListWorkflowExecutions(s.ctx, req)
	require.NoError(t, err)
	require.Len(t, all.Executions, 10)
	// Each pair shares both time keys. Only the ascending run ID separates it.
	for i := 0; i < len(all.Executions); i += 2 {
		a, b := all.Executions[i], all.Executions[i+1]
		require.True(t, a.GetStartTime().AsTime().Equal(b.GetStartTime().AsTime()))
		require.Equal(t, a.GetCloseTime() == nil, b.GetCloseTime() == nil)
		if a.GetCloseTime() != nil {
			require.True(t, a.GetCloseTime().AsTime().Equal(b.GetCloseTime().AsTime()))
		}
		require.Less(t, a.GetExecution().GetRunId(), b.GetExecution().GetRunId())
	}
	// Alternate stores at every boundary, including the empty page following
	// an exact multiple and a short final page. Bound the walk by the oracle.
	readers := []manager.VisibilityManager{s.goManager, s.VisibilityMgr}
	for first := range readers {
		for _, size := range []int{1, 3} {
			req := &manager.ListWorkflowExecutionsRequestV2{NamespaceID: ns, PageSize: size}
			seen := make(map[string]bool)
			for page, offset := 0, 0; offset <= len(all.Executions); page, offset = page+1, offset+size {
				got, err := readers[(first+page)%2].ListWorkflowExecutions(s.ctx, req)
				require.NoError(t, err)
				n := min(size, len(all.Executions)-offset)
				require.Len(t, got.Executions, n)
				for i, row := range got.Executions {
					requireSameMessage(t, all.Executions[offset+i], row)
					id := row.GetExecution().GetRunId()
					require.False(t, seen[id], "duplicate run %s", id)
					seen[id] = true
				}
				require.Equal(t, n == size, len(got.NextPageToken) > 0)
				req.NextPageToken = got.NextPageToken
			}
			require.Len(t, seen, len(all.Executions))
		}
	}
	for _, source := range []manager.VisibilityManager{s.goManager, s.VisibilityMgr} {
		req := &manager.ListWorkflowExecutionsRequestV2{NamespaceID: ns, PageSize: 1}
		first, err := source.ListWorkflowExecutions(s.ctx, req)
		require.NoError(t, err)
		require.Len(t, first.Executions, 1)
		requireSameMessage(t, all.Executions[0], first.Executions[0])
		var cursor map[string]string
		require.NoError(t, json.Unmarshal(first.NextPageToken, &cursor))
		for _, test := range []struct {
			stamp string
			valid bool
		}{
			{"0000-01-01T00:00:00+01:00", false},
			{"9999-12-31T23:59:59-01:00", false},
			{"0000-01-01T01:00:00+01:00", true},
			{"9999-12-31T22:59:59-01:00", true},
		} {
			cursor["QueryTime"] = test.stamp
			token, err := json.Marshal(cursor)
			require.NoError(t, err)
			// Nine rows remain. Even an exactly full last page emits a cursor.
			for _, size := range []int{3, 9, 10} {
				req.PageSize, req.NextPageToken = size, token
				want, goErr := s.goManager.ListWorkflowExecutions(s.ctx, req)
				got, rustErr := s.VisibilityMgr.ListWorkflowExecutions(s.ctx, req)
				if !test.valid && size <= 9 {
					require.ErrorContains(t, goErr, "year outside of range")
					require.Error(t, rustErr)
					require.Equal(t, status.Code(goErr), status.Code(rustErr))
					require.EqualError(t, rustErr, "Other: "+goErr.Error())
					continue
				}
				require.NoError(t, goErr)
				require.NoError(t, rustErr)
				require.Len(t, want.Executions, min(size, 9))
				require.Len(t, got.Executions, len(want.Executions))
				for i, row := range want.Executions {
					requireSameMessage(t, all.Executions[i+1], row)
					requireSameMessage(t, row, got.Executions[i])
				}
				require.Equal(t, size <= 9, len(want.NextPageToken) > 0)
				requireSamePageToken(t, false, want.NextPageToken, got.NextPageToken)
				if size == 3 {
					req.NextPageToken = got.NextPageToken
					next, err := s.goManager.ListWorkflowExecutions(s.ctx, req)
					require.NoError(t, err)
					require.Len(t, next.Executions, 3)
					req.NextPageToken = want.NextPageToken
					other, err := s.VisibilityMgr.ListWorkflowExecutions(s.ctx, req)
					require.NoError(t, err)
					require.Len(t, other.Executions, 3)
					for i, row := range next.Executions {
						requireSameMessage(t, all.Executions[i+4], row)
						requireSameMessage(t, row, other.Executions[i])
					}
					requireSamePageToken(t, false, next.NextPageToken, other.NextPageToken)
				}
			}
		}
	}
}
