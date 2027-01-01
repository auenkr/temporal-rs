package migration

import (
	"context"
	"fmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestWaitHeartbeatWorker(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	require.Equal(t, "temporal_wait_"+os.Getenv("HISTORY_KIND"), os.Getenv("DBNAME"))
	require.Equal(t, "temporal_visibility_wait_"+os.Getenv("HISTORY_KIND"), os.Getenv("VISIBILITY_DBNAME"))
	const ns = "evals-migration-wait"
	cli, err := client.Dial(client.Options{HostPort: "127.0.0.1:7233", Namespace: ns, Identity: "wait-go"})
	require.NoError(t, err)
	defer cli.Close()
	desc, err := cli.WorkflowService().DescribeNamespace(t.Context(), &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	require.NoError(t, uuid.Validate(os.Getenv("WAIT_NS_ID")))
	require.NoError(t, uuid.Validate(os.Getenv("WAIT_NONCE")))
	require.Equal(t, ns, desc.NamespaceInfo.Name)
	require.Equal(t, os.Getenv("WAIT_NS_ID"), desc.NamespaceInfo.Id)
	require.Equal(t, os.Getenv("WAIT_NONCE"), desc.NamespaceInfo.Description)
	stop := filepath.Join(os.Getenv("RESULTS"), "stop-live-go")
	require.NoFileExists(t, stop)

	h := &gatedWait{}
	a := &activities{HistoryClient: h, Logger: log.NewNoopLogger(), MetricsHandler: metrics.NoopMetricsHandler}
	var workers []worker.Worker
	for _, q := range []string{primitives.DefaultWorkerTaskQueue, primitives.MigrationActivityTQ, primitives.MigrationShardedActivityTQ} {
		w := worker.New(cli, q, worker.Options{DisableWorkflowWorker: true, BackgroundActivityContext: headers.SetCallerType(context.Background(), headers.CallerTypePreemptable)})
		if q != primitives.MigrationShardedActivityTQ {
			w.RegisterActivityWithOptions(a.WaitReplication, activity.RegisterOptions{Name: "WaitReplication"})
		}
		if q != primitives.MigrationActivityTQ {
			w.RegisterActivityWithOptions((&shardedActivities{activities: a}).WaitReplication, activity.RegisterOptions{Name: shardedActivityPrefix + "WaitReplication"})
		}
		require.NoError(t, w.Start())
		workers = append(workers, w)
	}
	require.Eventually(t, func() bool { _, err := os.Stat(stop); return err == nil }, 100*time.Second, 100*time.Millisecond)
	for _, w := range workers {
		w.Stop()
	}
	switch os.Getenv("WAIT_PHASE") {
	case "receiver":
		require.Equal(t, int32(1), h.calls.Load())
	case "cancel":
		require.GreaterOrEqual(t, h.calls.Load(), int32(2))
	default:
		require.Equal(t, int32(8), h.calls.Load())
	}
}

// Only the status source is simulated. The SDK sends heartbeats to Frontend.
type gatedWait struct {
	hs.HistoryServiceClient
	calls atomic.Int32
}

func (h *gatedWait) GetReplicationStatus(ctx context.Context, req *hs.GetReplicationStatusRequest, opts ...grpc.CallOption) (*hs.GetReplicationStatusResponse, error) {
	n := h.calls.Add(1) - 1
	switch os.Getenv("WAIT_PHASE") {
	case "cancel":
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return (&waitHistory{mode: "lag"}).GetReplicationStatus(ctx, req, opts...)
	case "receiver":
		return (&waitHistory{mode: "lag", calls: 1}).GetReplicationStatus(ctx, req, opts...)
	case "sender", "timeout":
		if n > 0 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
	}
	if n >= 8 {
		panic("extra status read")
	}
	if n%2 == 1 {
		gate := filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("release-go-%d", n/2))
		for {
			if _, err := os.Stat(gate); err == nil {
				break
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	return (&waitHistory{mode: "lag", calls: int(n % 2)}).GetReplicationStatus(ctx, req, opts...)
}
