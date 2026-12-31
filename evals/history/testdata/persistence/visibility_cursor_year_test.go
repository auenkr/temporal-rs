package tests

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"google.golang.org/grpc/status"
)

func TestRustVisibilityCursorYear(t *testing.T) {
	s := newRustVisibilitySuite(selectedDatabase(t), allRust)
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
