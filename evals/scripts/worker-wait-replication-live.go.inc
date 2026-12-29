package migration

import (
	"context"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/rpc"
	"google.golang.org/grpc"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

type liveWaitHistory struct {
	hs.HistoryServiceClient
	calls int
}

func (h *liveWaitHistory) GetReplicationStatus(ctx context.Context, req *hs.GetReplicationStatusRequest, opts ...grpc.CallOption) (*hs.GetReplicationStatusResponse, error) {
	if len(req.RemoteClusters) != 1 || req.RemoteClusters[0] != "evals-absent" || headers.GetCallerInfo(ctx) != headers.SystemPreemptableCallerInfo {
		panic("wrong History request")
	}
	h.calls++
	return h.HistoryServiceClient.GetReplicationStatus(ctx, req, opts...)
}

func TestWaitLive(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	conn, err := rpc.Dial("127.0.0.1:7234", nil, log.NewNoopLogger(), metrics.NoopMetricsHandler)
	require.NoError(t, err)
	defer conn.Close()
	h := &liveWaitHistory{HistoryServiceClient: hs.NewHistoryServiceClient(conn)}
	var rows [][]any
	for _, route := range []struct {
		queue   string
		sharded bool
	}{
		{primitives.DefaultWorkerTaskQueue, false}, {primitives.DefaultWorkerTaskQueue, true}, {primitives.MigrationActivityTQ, false}, {primitives.MigrationShardedActivityTQ, true},
	} {
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestActivityEnvironment()

		a := &activities{HistoryClient: h, Logger: log.NewNoopLogger(), MetricsHandler: metrics.NoopMetricsHandler}
		name := "WaitReplication"
		if route.sharded {
			env.RegisterActivityWithOptions(&shardedActivities{activities: a}, activity.RegisterOptions{Name: shardedActivityPrefix})
			name = shardedActivityPrefix + name
		} else {
			env.RegisterActivity(a)
		}

		var beats atomic.Int32
		env.SetOnActivityHeartbeatListener(func(_ *activity.Info, _ converter.EncodedValues) { beats.Add(1) })
		counts := []int32{4, 5}
		if os.Getenv("CHECK_DISABLED") == "1" {
			counts = counts[:1]
		}
		for _, count := range counts {
			h.calls = 0
			_, err := env.ExecuteActivity(name, WaitReplicationRequest{Namespace: "evals-migration-wait", RemoteCluster: "evals-absent", ShardCount: count})
			var app *temporal.ApplicationError
			require.ErrorAs(t, err, &app)
			require.False(t, app.NonRetryable())
			require.Equal(t, 1, h.calls)
			require.Zero(t, beats.Load())
			rows = append(rows, []any{route.queue, name, count, app.Type(), app.NonRetryable(), app.Message()})
		}
	}
	data, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "go.json"), data, 0600))
}
