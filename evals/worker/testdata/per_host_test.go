//go:build migrationpoll

package main

import (
	"context"
	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	taskqueue "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/service/worker/migration"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"
)

func TestPerHostLive(t *testing.T) {
	kind := os.Getenv("HOST_KIND")
	require.Contains(t, []string{cluster.Go, cluster.Rust}, kind)
	for k, v := range map[string]string{"GITHUB_ACTIONS": "true", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "DBNAME": "temporal_per_host_" + kind, "VISIBILITY_DBNAME": "temporal_visibility_per_host_" + kind} {
		require.Equal(t, v, os.Getenv(k))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	ns := "temporal-system"
	dir := os.Getenv("RESULTS")
	cfg := filepath.Join(dir, "non-eager.yaml")
	require.NoError(t, os.WriteFile(cfg, []byte("worker.perNamespaceWorkerCount:\n  - value: 0\nsystem.enableActivityEagerExecution:\n  - value: false\n"), 0600))
	t.Setenv("DYNAMIC_CONFIG", cfg)
	env, err := serverEnvironment()
	require.NoError(t, err)

	if kind == cluster.Rust {
		ns = "evals-migration-" + uuid.NewString()
		env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns, "TEMPORAL_WORKER_MIGRATION_MOCK=1", "TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1")
	}
	bins := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	impl := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": kind}
	c, err := cluster.Start(ctx, cluster.Config{Impl: impl, Env: env, LogDir: dir, Binaries: bins})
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
	if kind == cluster.Rust {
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
	}

	const a = "temporal-system@127.0.0.1:7239"
	const b = "temporal-system@127.0.0.1:7249"
	hostname, err := os.Hostname()
	require.NoError(t, err)
	require.NotEmpty(t, hostname)
	owner := "temporal-system@" + hostname
	probe := func(pid int) {
		if kind != cluster.Rust {
			return
		}
		in := routeInput{primitives.MigrationActivityTQ, "GetMetadata", "success", "mock-success"}
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: routeProbe, WorkflowExecutionTimeout: 60 * time.Second}, routeProbe, in)
		require.NoError(t, err)
		var out migration.MetadataResponse
		require.NoError(t, run.Get(ctx, &out))
		require.Equal(t, in.Queue, out.NamespaceID)
		require.EqualValues(t, 4, out.ShardCount)
		it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		h := &history.History{}
		for it.HasNext() {
			e, err := it.Next()
			require.NoError(t, err)
			h.Events = append(h.Events, e)
		}
		checkRouteHistory(t, h, owner, in)
		raw, err := proto.Marshal(h)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, run.GetRunID()+".pb"), raw, 0600))
		t.Logf("verified owner=%s run=%s only_worker_pid=%d", owner, run.GetRunID(), pid)
	}
	first := pids["worker"]
	probe(first)
	log, err := os.Create(filepath.Join(dir, "second.log"))
	require.NoError(t, err)
	defer log.Close()
	cmd := exec.CommandContext(ctx, bins[kind], "--allow-no-auth", "start", "--service", "worker")
	cmd.Stdout, cmd.Stderr = log, log
	cmd.Env = append(env, "WORKER_GRPC_PORT=7249", "WORKER_MEMBERSHIP_PORT=6949")
	require.NoError(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	second := cmd.Process.Pid
	require.NotEqual(t, first, second)
	_, err = verifiedExecutable(second, kind)
	require.NoError(t, err)
	const parent = "temporal-sys-processor-parent-close-policy"
	check := func(queue string, kind enums.TaskQueueType, want ...string) {
		var ids []string
		require.Eventually(t, func() bool {
			r, e := cli.WorkflowService().DescribeTaskQueue(ctx, &ws.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: &taskqueue.TaskQueue{Name: queue}, TaskQueueType: kind})
			if e != nil || len(r.Pollers) != len(want) {
				return false
			}
			ids = nil
			for _, p := range r.Pollers {
				ids = append(ids, p.Identity)
			}
			return true
		}, 35*time.Second, 250*time.Millisecond, queue)
		require.ElementsMatch(t, want, ids)
		slices.Sort(ids)
		t.Logf("queue=%s kind=%s owners=%v", queue, kind, ids)
	}
	// Matching coalesces identical pollers on the same OS host. Verify
	// both processes separately via the address-based parent processor.
	check(parent, enums.TASK_QUEUE_TYPE_WORKFLOW, a, b)
	check(parent, enums.TASK_QUEUE_TYPE_ACTIVITY, a, b)
	check(primitives.DefaultWorkerTaskQueue, enums.TASK_QUEUE_TYPE_WORKFLOW, owner)
	check(primitives.DefaultWorkerTaskQueue, enums.TASK_QUEUE_TYPE_ACTIVITY, owner)
	for _, q := range []string{"temporal-sys-dlq-activity-tq", primitives.MigrationActivityTQ, primitives.MigrationShardedActivityTQ} {
		check(q, enums.TASK_QUEUE_TYPE_ACTIVITY, owner)
	}
	require.NoError(t, c.StopService("worker"))
	probe(second)
	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	require.NoError(t, cmd.Wait())
}
