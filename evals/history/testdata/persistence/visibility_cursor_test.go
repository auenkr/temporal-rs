package tests

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
)

func TestRustVisibilityCamelCursor(t *testing.T) {
	s := newRustVisibilitySuite(selectedDatabase(t), allRust)
	s.SetT(t)
	s.SetupSuite()
	defer s.TearDownSuite()
	s.ctx, s.cancel = context.WithTimeout(context.Background(), time.Minute)
	defer s.cancel()

	namespaceID := namespace.ID(uuid.NewString())
	start := time.Date(2025, 3, 1, 12, 0, 0, 123456000, time.UTC)
	s.writeRecords(t, s.goManager, namespaceID, "first", start)
	s.writeRecords(t, s.goManager, namespaceID, "second", start)
	request := &manager.ListWorkflowExecutionsRequestV2{NamespaceID: namespaceID, PageSize: 1}
	seen := make(map[string]bool)
	for page := 0; page <= 10; page++ {
		want, err := s.goManager.ListWorkflowExecutions(s.ctx, request)
		require.NoError(t, err)
		got, err := s.VisibilityMgr.ListWorkflowExecutions(s.ctx, request)
		require.NoError(t, err)
		requireSamePageToken(t, page == 0, want.NextPageToken, got.NextPageToken)
		if page == 10 {
			require.Empty(t, want.Executions)
			require.Empty(t, got.Executions)
			require.Empty(t, want.NextPageToken)
			break
		}
		require.Len(t, want.Executions, 1)
		require.Len(t, got.Executions, 1)
		requireSameMessage(t, want.Executions[0], got.Executions[0])
		runID := want.Executions[0].GetExecution().GetRunId()
		require.False(t, seen[runID])
		seen[runID] = true
		require.NotEmpty(t, want.NextPageToken)
		key := "runId"
		if page%2 == 0 {
			key = "runID"
		}
		request.NextPageToken = []byte(strings.NewReplacer(
			`"CloseTime"`, `"closeTime"`, `"StartTime"`, `"startTime"`,
			`"RunID"`, `"`+key+`"`, `"QueryTime"`, `"queryTime"`,
		).Replace(string(want.NextPageToken)))
	}
}
