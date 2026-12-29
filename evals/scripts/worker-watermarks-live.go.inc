package migration

import (
	"context"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"os"
	"path/filepath"
	"testing"
)

type liveWatermarks struct {
	hs.HistoryServiceClient
	calls int
}

func (h *liveWatermarks) GetReplicationStatus(ctx context.Context, req *hs.GetReplicationStatusRequest, opts ...grpc.CallOption) (*hs.GetReplicationStatusResponse, error) {
	if len(req.RemoteClusters) != 0 || headers.GetCallerInfo(ctx) != headers.SystemPreemptableCallerInfo {
		panic("wrong History request")
	}
	h.calls++
	return h.HistoryServiceClient.GetReplicationStatus(ctx, req, opts...)
}

func TestWatermarkLive(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	h := &liveWatermarks{HistoryServiceClient: hs.NewHistoryServiceClient(conn)}
	var rows [][]any
	for _, route := range []struct {
		queue   string
		sharded bool
	}{
		{primitives.DefaultWorkerTaskQueue, false}, {primitives.DefaultWorkerTaskQueue, true}, {primitives.MigrationActivityTQ, false}, {primitives.MigrationShardedActivityTQ, true},
	} {
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestActivityEnvironment()

		a := &activities{HistoryClient: h}
		name := "GetMaxReplicationTaskIDs"
		if route.sharded {
			env.RegisterActivityWithOptions(&shardedActivities{activities: a}, activity.RegisterOptions{Name: shardedActivityPrefix})
			name = shardedActivityPrefix + name
		} else {
			env.RegisterActivity(a)
		}

		result, err := env.ExecuteActivity(name)
		require.NoError(t, err)
		var status ReplicationStatus
		require.NoError(t, result.Get(&status))
		require.Len(t, status.MaxReplicationTaskIds, 4)
		raw, err := json.Marshal(status)
		require.NoError(t, err)
		rows = append(rows, []any{route.queue, name, string(raw)})
	}
	require.Equal(t, 4, h.calls)
	data, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "go.json"), data, 0600))
}
