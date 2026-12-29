package restorenamespace

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.uber.org/mock/gomock"
)

func TestPageInterruption(t *testing.T) {
	dir := os.Getenv("RESTORE_RESULTS")
	token := []byte{0, 255, 193, 17}
	var checkpoint RefreshHeartbeat
	for attempt := 1; attempt <= 2; attempt++ {
		te := newActivityTestEnv(t, testActive)
		te.activities.heartbeatInterval = time.Second
		te.registry.EXPECT().GetNamespaceByID(namespace.ID(testNamespaceID)).Return(testNamespace(t, testConfigVersion, runningRestore()), nil).AnyTimes()
		beats := make(chan RefreshHeartbeat, 4)
		te.env.SetOnActivityHeartbeatListener(func(_ *activity.Info, details converter.EncodedValues) {
			var hb RefreshHeartbeat
			if err := details.Get(&hb); err == nil {
				beats <- hb
			}
		})
		if attempt == 1 {
			te.visibility.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 3}, nil)
		} else {
			te.env.SetHeartbeatDetails(checkpoint)
		}
		page := attempt - 1
		te.visibility.EXPECT().ListWorkflowExecutions(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, req *manager.ListWorkflowExecutionsRequestV2) (*manager.ListWorkflowExecutionsResponse, error) {
			require.Equal(t, "ns", req.Namespace.String())
			require.Equal(t, testNamespaceID, req.NamespaceID.String())
			require.Equal(t, headers.NewPreemptableCallerInfo("ns"), headers.GetCallerInfo(ctx))
			require.Equal(t, sadefs.QueryWithAnyNamespaceDivision(""), req.Query)
			require.EqualValues(t, 1000, req.PageSize)
			page++
			if page == 1 {
				require.Empty(t, req.NextPageToken)
				return &manager.ListWorkflowExecutionsResponse{Executions: []*workflowpb.WorkflowExecutionInfo{executionInfo("bad")}, NextPageToken: token}, nil
			}
			require.Equal(t, token, req.NextPageToken)
			if attempt == 1 {
				return nil, serviceerror.NewUnavailable("page interrupted")
			}
			return &manager.ListWorkflowExecutionsResponse{Executions: []*workflowpb.WorkflowExecutionInfo{executionInfo("gone"), executionInfo("retry")}}, nil
		}).Times(3 - attempt)
		var calls refreshLog
		calls.expect(t, te, testActive, func(id string, n int) error {
			if id == "bad" {
				return serviceerror.NewDataLoss("bad")
			}
			return nil
		})
		calls.expect(t, te, testStandby, func(id string, n int) error {
			if id == "gone" {
				return serviceerror.NewNotFound("gone")
			}
			if id == "retry" && n == 1 {
				return serviceerror.NewUnavailable("down")
			}
			return nil
		})
		result, err := te.env.ExecuteActivity(RefreshExecutionsActivityName, testInput)
		if attempt == 1 {
			require.Error(t, err)
			select {
			case checkpoint = <-beats:
			case <-time.After(2 * time.Second):
				t.Fatal("missing checkpoint")
			}
			require.Equal(t, token, checkpoint.PageToken)
			require.EqualValues(t, 1, checkpoint.ProcessedCount)
			require.EqualValues(t, 1, checkpoint.SkippedCount)
			require.False(t, checkpoint.ListingDone)
			require.False(t, checkpoint.RefreshStartTime.IsZero())
			raw, err := json.Marshal(checkpoint)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, "go-checkpoint.json"), raw, 0600))
			continue
		}
		require.NoError(t, err)
		var stats RefreshStats
		require.NoError(t, result.Get(&stats))
		require.Equal(t, checkpoint.RefreshStartTime, stats.RefreshStartTime)
		require.EqualValues(t, 3, stats.ProcessedCount)
		require.EqualValues(t, 3, stats.TotalEstimate)
		require.EqualValues(t, 1, stats.SkippedCount)
		require.Empty(t, calls.get("bad"))
		require.Equal(t, []string{testActive, testStandby, testStandby}, calls.get("retry"))
		raw, err := json.Marshal(stats)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, "go-stats.json"), raw, 0600))
	}
}

func TestRustCheckpoint(t *testing.T) {
	dir := os.Getenv("RESTORE_RESULTS")
	for _, name := range []string{"interrupted", "done"} {
		raw, err := os.ReadFile(filepath.Join(dir, "rust-"+name+".json"))
		require.NoError(t, err)
		var hb RefreshHeartbeat
		require.NoError(t, json.Unmarshal(raw, &hb))
		require.Equal(t, name == "done", hb.ListingDone)
		require.EqualValues(t, 3, hb.TotalEstimate)
		require.EqualValues(t, 1, hb.SkippedCount)
		if !hb.ListingDone {
			require.EqualValues(t, 1, hb.ProcessedCount)
			require.Equal(t, []byte{0, 255, 193, 17}, hb.PageToken)
			continue
		}
		require.EqualValues(t, 3, hb.ProcessedCount)
		require.Empty(t, hb.PageToken)
		te := newActivityTestEnv(t, testActive)
		te.registry.EXPECT().GetNamespaceByID(namespace.ID(testNamespaceID)).Return(testNamespace(t, testConfigVersion, runningRestore()), nil).AnyTimes()
		te.env.SetHeartbeatDetails(hb)
		result, err := te.env.ExecuteActivity(RefreshExecutionsActivityName, testInput)
		require.NoError(t, err)
		var stats RefreshStats
		require.NoError(t, result.Get(&stats))
		require.Equal(t, hb.RefreshStats, stats)
	}
}
