package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type watermarkRoute struct{ Queue, Method string }

func watermarkDriver(ctx workflow.Context, r watermarkRoute) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{TaskQueue: r.Queue, StartToCloseTimeout: 20 * time.Second, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}})
	return workflow.ExecuteActivity(ctx, r.Method).Get(ctx, nil)
}

func TestMigrationWatermarkOwners(t *testing.T) {
	history := os.Getenv("HISTORY_KIND")
	require.Contains(t, []string{cluster.Go, cluster.Rust}, history)
	for key, want := range map[string]string{"GITHUB_ACTIONS": "true", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "DBNAME": "temporal_wm_owner_" + history, "VISIBILITY_DBNAME": "temporal_visibility_wm_owner_" + history, "EVALS_SCENARIO": "history_handoff"} {
		require.Equal(t, want, os.Getenv(key))
	}
	require.NotEmpty(t, os.Getenv("LEGACY_DLQ_CONFIG"))
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	dir := os.Getenv("RESULTS")
	ns := "evals-migration-" + uuid.NewString()
	cfg := filepath.Join(dir, "non-eager.yaml")
	require.NoError(t, os.WriteFile(cfg, []byte("worker.perNamespaceWorkerCount:\n  - value: 0\nsystem.enableActivityEagerExecution:\n  - value: false\n"), 0600))
	t.Setenv("DYNAMIC_CONFIG", cfg)
	env, err := serverEnvironment()
	require.NoError(t, err)
	impl := map[string]string{"history": history, "frontend": cluster.Go, "matching": cluster.Go, "worker": cluster.Rust}
	scoped := map[string][]string{"worker": {"TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE=" + ns, "TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1", "TEMPORAL_WORKER_MIGRATION_COUNTS=1", "TEMPORAL_WORKER_MIGRATION_WATERMARK_NAMESPACE=" + ns, "EVALS_SEED_WORKER_NAMESPACE=" + ns}}
	c, err := cluster.Start(ctx, cluster.Config{Impl: impl, Env: env, ServiceEnv: scoped, LogDir: dir, Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}})
	require.NoError(t, err)
	defer c.Kill()
	peers := c.PIDs()
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, err)
	defer cli.Close()
	_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, e := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: ns})
		return e == nil
	}, 45*time.Second, 250*time.Millisecond)
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	hc := hs.NewHistoryServiceClient(conn)
	snapshot := func() map[int32]int64 {
		var ids map[int32]int64
		require.Eventually(t, func() bool {
			call, stop := context.WithTimeout(ctx, 2*time.Second)
			defer stop()
			resp, e := hc.GetReplicationStatus(call, &hs.GetReplicationStatusRequest{})
			if e != nil || len(resp.Shards) != 4 {
				return false
			}
			ids = map[int32]int64{}
			for _, s := range resp.Shards {
				if s.ShardId < 1 || s.ShardId > 4 {
					return false
				}
				ids[s.ShardId] = s.MaxReplicationTaskId
			}
			return len(ids) == 4
		}, 45*time.Second, 500*time.Millisecond)
		return ids
	}
	const driverQueue = "private-watermark-driver"
	driver := worker.New(cli, driverQueue, worker.Options{LocalActivityWorkerOnly: true, DisableEagerActivities: true})
	driver.RegisterWorkflow(watermarkDriver)
	require.NoError(t, driver.Start())
	defer driver.Stop()
	const def = primitives.DefaultWorkerTaskQueue
	routes := []watermarkRoute{{def, "GetMaxReplicationTaskIDs"}, {primitives.MigrationActivityTQ, "GetMaxReplicationTaskIDs"}, {def, "ShardedGetMaxReplicationTaskIDs"}, {primitives.MigrationShardedActivityTQ, "ShardedGetMaxReplicationTaskIDs"}}
	host, err := os.Hostname()
	require.NoError(t, err)
	identity := "temporal-system@" + host
	for phase, kind := range []string{cluster.Go, cluster.Rust, cluster.Go} {
		old := c.PIDs()["worker"]
		require.NoError(t, c.StopService("worker"))
		_, err = os.Stat(fmt.Sprintf("/proc/%d", old))
		require.True(t, os.IsNotExist(err))
		var runs []client.WorkflowRun
		for _, route := range routes {
			r, e := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: driverQueue, WorkflowExecutionTimeout: 2 * time.Minute}, watermarkDriver, route)
			require.NoError(t, e)
			require.Eventually(t, func() bool {
				d, e := cli.DescribeWorkflowExecution(ctx, r.GetID(), r.GetRunID())
				return e == nil && len(d.PendingActivities) == 1 && d.PendingActivities[0].GetState() == enums.PENDING_ACTIVITY_STATE_SCHEDULED
			}, 20*time.Second, 200*time.Millisecond)
			runs = append(runs, r)
		}
		before := snapshot()
		impl["worker"] = kind
		require.NoError(t, c.StartService(ctx, "worker"))
		pids := c.PIDs()
		require.NotEqual(t, old, pids["worker"])
		for svc, k := range impl {
			if svc != "worker" {
				require.Equal(t, peers[svc], pids[svc])
			}
			_, e := verifiedExecutable(pids[svc], k)
			require.NoError(t, e)
		}
		for i, r := range runs {
			require.NoError(t, r.Get(ctx, nil))
			it := cli.GetWorkflowHistory(ctx, r.GetID(), r.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var scheduled, started, completed int64
			for it.HasNext() {
				ev, e := it.Next()
				require.NoError(t, e)
				if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
					require.Zero(t, scheduled)
					scheduled = ev.EventId
					require.Equal(t, routes[i].Queue, a.TaskQueue.Name)
					require.Equal(t, routes[i].Method, a.ActivityType.Name)
					require.Empty(t, a.Input.GetPayloads())
					require.EqualValues(t, 1, a.RetryPolicy.MaximumAttempts)
				}
				if a := ev.GetActivityTaskStartedEventAttributes(); a != nil {
					require.Zero(t, started)
					started = ev.EventId
					require.Positive(t, scheduled)
					require.Equal(t, scheduled, a.ScheduledEventId)
					require.EqualValues(t, 1, a.Attempt)
					require.Equal(t, identity, a.Identity)
				}
				if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil {
					require.Zero(t, completed)
					completed = ev.EventId
					require.Positive(t, started)
					require.Equal(t, scheduled, a.ScheduledEventId)
					require.Equal(t, started, a.StartedEventId)
					require.Equal(t, identity, a.Identity)
					require.Len(t, a.Result.GetPayloads(), 1)
					want, e := json.Marshal(map[string]any{"MaxReplicationTaskIds": before})
					require.NoError(t, e)
					require.JSONEq(t, string(want), string(a.Result.Payloads[0].Data))
				}
			}
			require.Positive(t, completed)
			t.Logf("watermark phase=%d worker=%s pid=%d history=%s queue=%s method=%s run=%s ids=%v", phase, kind, pids["worker"], history, routes[i].Queue, routes[i].Method, r.GetRunID(), before)
		}
		require.Equal(t, before, snapshot())
	}
}
