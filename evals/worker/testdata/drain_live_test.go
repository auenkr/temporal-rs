//go:build migrationpoll

package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/primitives"
	serverworker "go.temporal.io/server/service/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"net"
	"slices"
)

func drainRow(t *testing.T, ctx context.Context, run client.WorkflowRun) *persistence.ActivityInfo {
	t.Helper()
	cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "drain_reader", "-d", os.Getenv("DBNAME"), "-v", "wid="+run.GetID(), "-v", "rid="+run.GetRunID())
	cmd.Env = append(os.Environ(), "PGPASSWORD=reader", "PGOPTIONS=-c default_transaction_read_only=on")
	cmd.Stdin = strings.NewReader("SELECT encode(data,'hex') FROM activity_info_maps WHERE workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid);")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
	if len(out) == 0 {
		return nil
	}
	b, err := hex.DecodeString(strings.TrimSpace(string(out)))
	require.NoError(t, err)
	var info persistence.ActivityInfo
	require.NoError(t, proto.Unmarshal(b, &info))
	return &info
}

func drainThroughWatch(t *testing.T, ctx context.Context, addr string, stop func() error) []string {
	t.Helper()
	stream, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	watch, err := health.NewHealthClient(conn).Watch(stream, &health.HealthCheckRequest{Service: serverworker.ServiceName})
	require.NoError(t, err)
	a, err := watch.Recv()
	require.NoError(t, err)
	require.Equal(t, health.HealthCheckResponse_SERVING, a.Status)
	done := make(chan error, 1)
	go func() { done <- stop() }()
	b, err := watch.Recv()
	cancel()
	require.NoError(t, err)
	require.Equal(t, health.HealthCheckResponse_NOT_SERVING, b.Status)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(65 * time.Second):
		t.Fatal("stop hung")
	}
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if c != nil {
		c.Close()
	}
	require.Error(t, err)
	return []string{a.Status.String(), b.Status.String(), "closed"}
}

func TestLiveDrain(t *testing.T) {
	history := os.Getenv("HISTORY_KIND")
	require.Contains(t, []string{cluster.Go, cluster.Rust}, history)
	for k, v := range map[string]string{"GITHUB_ACTIONS": "true", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "DBNAME": "temporal_drain_" + history, "VISIBILITY_DBNAME": "temporal_visibility_drain_" + history} {
		require.Equal(t, v, os.Getenv(k))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	ns := "evals-migration-" + uuid.NewString()
	dir := os.Getenv("RESULTS")
	cfg := filepath.Join(dir, "non-eager.yaml")
	require.NoError(t, os.WriteFile(cfg, []byte("system.enableActivityEagerExecution:\n  - value: false\n"), 0600))
	t.Setenv("DYNAMIC_CONFIG", cfg)
	env, err := serverEnvironment()
	require.NoError(t, err)
	lag, status, port := startLagReader(t)
	env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns, "TEMPORAL_WORKER_MIGRATION_MOCK=1", "TEMPORAL_WORKER_MIGRATION_STATUS_PORT="+port)
	impl := map[string]string{"frontend": cluster.Go, "history": history, "matching": cluster.Go, "worker": cluster.Rust}
	c, err := cluster.Start(ctx, cluster.Config{Impl: impl, Env: env, LogDir: dir, Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}})
	require.NoError(t, err)
	defer c.Kill()
	pids := c.PIDs()
	for svc, kind := range impl {
		path, err := verifiedExecutable(pids[svc], kind)
		require.NoError(t, err)
		t.Logf("%s pid=%d exe=%s", svc, pids[svc], path)
	}
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, err)
	defer cli.Close()
	_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, err := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: ns})
		return err == nil
	}, 45*time.Second, 200*time.Millisecond)
	driver := worker.New(cli, routeProbe, worker.Options{LocalActivityWorkerOnly: true, DisableEagerActivities: true})
	driver.RegisterWorkflowWithOptions(routingWorkflow, workflow.RegisterOptions{Name: routeProbe})
	require.NoError(t, driver.Start())
	defer driver.Stop()
	const queue = primitives.MigrationShardedActivityTQ
	rustOwner := func() string { return fmt.Sprintf("temporal-system@rust-global-%d@%s", c.PIDs()["worker"], ns) }
	owner := rustOwner()
	addr := "127.0.0.1:7239"
	stop := func() error { return c.StopService("worker") }
	calls := func() []string { lag.mu.Lock(); defer lag.mu.Unlock(); return slices.Clone(lag.calls) }
	var rows [][]any
	for _, direction := range []string{"rust-go", "go-rust"} {
		lag.mu.Lock()
		lag.namespace, lag.calls, lag.firstPoll, lag.mode = ns, nil, time.Time{}, "hold"
		lag.mu.Unlock()
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: routeProbe, WorkflowExecutionTimeout: 2 * time.Minute}, routeProbe, routeInput{queue, shardedWait, "stop", ns})
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			d, e := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
			if e != nil || len(d.PendingActivities) != 1 {
				return false
			}
			a := d.PendingActivities[0]
			return a.Attempt == 1 && a.State == enums.PENDING_ACTIVITY_STATE_STARTED && a.LastWorkerIdentity == owner && a.ActivityType.Name == shardedWait && a.LastHeartbeatTime != nil && len(calls()) >= 3
		}, 45*time.Second, 50*time.Millisecond, "waiting for %s", owner)
		first := drainRow(t, ctx, run)
		require.NotNil(t, first)
		require.EqualValues(t, 1, first.Attempt)
		require.NotNil(t, first.LastHeartbeatUpdateTime)
		require.True(t, first.LastHeartbeatUpdateTime.AsTime().After(first.StartedTime.AsTime()))
		t.Logf("%s live heartbeat %s owner=%s", direction, first.LastHeartbeatUpdateTime.AsTime(), owner)
		healthTrace := drainThroughWatch(t, ctx, addr, stop)
		// The Go SDK can return from Stop before a sleeping activity reports failure.
		require.Eventually(t, func() bool {
			d, e := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
			if e != nil || len(d.PendingActivities) != 1 {
				return false
			}
			a := d.PendingActivities[0]
			return a.Attempt == 2 && a.State == enums.PENDING_ACTIVITY_STATE_SCHEDULED
		}, 12*time.Second, 100*time.Millisecond)
		checkFailure := func(f *persistence.ActivityInfo) {
			require.NotNil(t, f)
			require.EqualValues(t, 2, f.Attempt)
			require.Equal(t, first.ScheduledEventId, f.ScheduledEventId)
			require.Equal(t, "context canceled", f.RetryLastFailure.GetMessage())
			app := f.RetryLastFailure.GetApplicationFailureInfo()
			require.NotNil(t, app)
			require.Equal(t, "Canceled", app.Type)
			require.False(t, app.NonRetryable)
		}
		retry := drainRow(t, ctx, run)
		checkFailure(retry)
		frozen := calls()
		require.Equal(t, []string{"lag-source", "stop", "stop"}, frozen)
		time.Sleep(1200 * time.Millisecond)
		require.Equal(t, frozen, calls())
		checkFailure(drainRow(t, ctx, run))
		lag.mu.Lock()
		lag.mode = "resumed"
		lag.mu.Unlock()
		if direction == "rust-go" {
			owner = "evals-go-" + uuid.NewString()
			w := worker.New(cli, queue, worker.Options{Identity: owner, DisableWorkflowWorker: true})
			registerShardedWait(w, cli, status)
			require.NoError(t, w.Start())
			var end func()
			addr, end, err = serverworker.EvalLiveDrain(w)
			require.NoError(t, err)
			defer end()
			stop = func() error { end(); return nil }
		} else {
			require.NoError(t, c.StartService(ctx, "worker"))
			require.NotEqual(t, pids["worker"], c.PIDs()["worker"])
			_, err = verifiedExecutable(c.PIDs()["worker"], cluster.Rust)
			require.NoError(t, err)
			owner = rustOwner()
		}
		require.NoError(t, run.Get(ctx, nil))
		require.Equal(t, []string{"lag-source", "stop", "stop", "lag-source", "stop"}, calls())
		it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var scheduled, started, completed, closed int
		var startID int64
		for it.HasNext() {
			e, err := it.Next()
			require.NoError(t, err)
			if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
				scheduled++
				require.Equal(t, first.ScheduledEventId, e.EventId)
				require.Equal(t, shardedWait, a.ActivityType.Name)
				require.Equal(t, queue, a.TaskQueue.Name)
			}
			if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
				started++
				startID = e.EventId
				require.Equal(t, first.ScheduledEventId, a.ScheduledEventId)
				require.EqualValues(t, 2, a.Attempt)
				require.Equal(t, owner, a.Identity)
				require.Equal(t, "context canceled", a.LastFailure.GetMessage())
				require.Equal(t, "Canceled", a.LastFailure.GetApplicationFailureInfo().GetType())
				require.False(t, a.LastFailure.GetApplicationFailureInfo().GetNonRetryable())
			}
			if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
				completed++
				require.Equal(t, first.ScheduledEventId, a.ScheduledEventId)
				require.Equal(t, startID, a.StartedEventId)
				require.Equal(t, owner, a.Identity)
			}
			require.Nil(t, e.GetActivityTaskTimedOutEventAttributes())
			require.Nil(t, e.GetActivityTaskFailedEventAttributes())
			require.Nil(t, e.GetActivityTaskCanceledEventAttributes())
			require.Nil(t, e.GetWorkflowTaskFailedEventAttributes())
			if e.GetWorkflowExecutionCompletedEventAttributes() != nil {
				closed++
			}
		}
		require.Equal(t, []int{1, 1, 1, 1}, []int{scheduled, started, completed, closed})
		require.Nil(t, drainRow(t, ctx, run))
		d, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		require.NoError(t, err)
		require.Empty(t, d.PendingActivities)
		require.Equal(t, enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, d.WorkflowExecutionInfo.Status)
		for _, peer := range []string{"frontend", "matching", "history"} {
			require.Equal(t, pids[peer], c.PIDs()[peer])
		}
		t.Logf("verified drain history=%s direction=%s run=%s health=%v durable retry=%s replacement=%s completed=%d", history, direction, run.GetRunID(), healthTrace, retry.RetryLastFailure.GetApplicationFailureInfo().GetType(), owner, completed)
		rows = append(rows, []any{direction, healthTrace, retry.Attempt, retry.RetryLastFailure.GetApplicationFailureInfo().GetType(), calls(), scheduled, started, completed, closed})
	}
	data, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "trace.json"), data, 0600))
	require.NoError(t, c.StopService("worker"))
}
