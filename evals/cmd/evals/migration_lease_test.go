//go:build migrationpoll

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	workerpb "go.temporal.io/api/worker/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/protobuf/proto"
)

// Observe the actual group while the fixture is polling. Never manufacture
// Worker heartbeats, which would mask missing registrations.
func checkMigrationLeases(t *testing.T, ctx context.Context, p targetProbe, ns string, pid int) func() {
	t.Helper()
	svc := p.cli.WorkflowService()
	desc, err := svc.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	require.True(t, desc.GetNamespaceInfo().GetCapabilities().GetWorkerHeartbeats())
	queues := []string{primitives.DefaultWorkerTaskQueue, primitives.DLQActivityTQ, "temporal-sys-processor-parent-close-policy", primitives.MigrationActivityTQ, primitives.MigrationShardedActivityTQ}
	group := ""
	first := map[string]*workerpb.WorkerHeartbeat{}
	renewed := map[string]*workerpb.WorkerHeartbeat{}
	deadline := time.Now().Add(135 * time.Second)
	for len(renewed) < len(queues) && time.Now().Before(deadline) {
		list, err := svc.ListWorkers(ctx, &ws.ListWorkersRequest{Namespace: ns, IncludeSystemWorkers: true, PageSize: 100})
		require.NoError(t, err)
		for _, item := range list.GetWorkersInfo() {
			hb := item.GetWorkerHeartbeat()
			if hb.GetWorkerIdentity() != p.owner {
				continue
			}
			q := hb.GetTaskQueue()
			require.Contains(t, queues, q)
			require.Equal(t, fmt.Sprint(pid), hb.GetHostInfo().GetProcessId())
			require.Equal(t, enums.WORKER_STATUS_RUNNING, hb.GetStatus())
			require.NotEmpty(t, hb.GetWorkerInstanceKey())
			require.NotNil(t, hb.GetStartTime())
			require.NotNil(t, hb.GetHeartbeatTime())
			if group == "" {
				group = uuid.MustParse(hb.GetHostInfo().GetWorkerGroupingKey()).String()
			}
			require.Equal(t, group, hb.GetHostInfo().GetWorkerGroupingKey())
			prior := first[q]
			if prior == nil {
				for _, other := range first {
					require.NotEqual(t, other.WorkerInstanceKey, hb.WorkerInstanceKey)
				}
				first[q] = hb
				continue
			}
			require.Equal(t, prior.WorkerInstanceKey, hb.WorkerInstanceKey)
			require.True(t, proto.Equal(prior.StartTime, hb.StartTime))
			if renewed[q] == nil && !proto.Equal(prior.HeartbeatTime, hb.HeartbeatTime) {
				require.InDelta(t, 60, hb.HeartbeatTime.AsTime().Sub(prior.HeartbeatTime.AsTime()).Seconds(), 5)
				renewed[q] = hb
			}
		}
		if len(renewed) < len(queues) {
			time.Sleep(time.Second)
		}
	}
	require.Len(t, renewed, len(queues))
	query := fmt.Sprintf("SELECT count(*) FROM current_chasm_executions WHERE namespace_id=uuid_send('%s'::uuid) AND business_id='%s' AND state=2 AND status=1", uuid.MustParse(desc.NamespaceInfo.Id), uuid.MustParse(group))
	rows, err := targetSQL(ctx, query)
	require.NoError(t, err)
	require.Equal(t, "1", rows)
	return func() {
		for _, q := range queues {
			prior := renewed[q]
			d, err := svc.DescribeWorker(ctx, &ws.DescribeWorkerRequest{Namespace: ns, WorkerInstanceKey: prior.WorkerInstanceKey})
			require.NoError(t, err)
			last := d.GetWorkerInfo().GetWorkerHeartbeat()
			require.Equal(t, enums.WORKER_STATUS_SHUTTING_DOWN, last.GetStatus(), q)
			require.Equal(t, group, last.GetHostInfo().GetWorkerGroupingKey())
			require.Equal(t, prior.WorkerIdentity, last.GetWorkerIdentity())
			require.Equal(t, prior.WorkerInstanceKey, last.GetWorkerInstanceKey())
			require.True(t, proto.Equal(prior.StartTime, last.StartTime))
			require.Equal(t, q, last.TaskQueue)
			require.True(t, last.HeartbeatTime.AsTime().After(prior.HeartbeatTime.AsTime()))
			t.Logf("verified migration lease pid=%d group=%s queue=%s key=%s renewed=%s shutdown=%s", pid, group, q, last.WorkerInstanceKey, prior.HeartbeatTime.AsTime(), last.HeartbeatTime.AsTime())
		}
	}
}
