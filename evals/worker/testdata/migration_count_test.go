package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/protobuf/types/known/durationpb"
)

type migrationCountInput struct {
	Namespace, Query, Queue, Method string
}

func migrationCountProbe(ctx workflow.Context, in migrationCountInput) (int64, error) {
	if in.Method == "" {
		return 0, nil
	}
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue: in.Queue, StartToCloseTimeout: 15 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	var out struct{ WorkflowCount int64 }
	err := workflow.ExecuteActivity(ctx, in.Method, &ws.CountWorkflowExecutionsRequest{
		Namespace: in.Namespace, Query: in.Query,
	}).Get(ctx, &out)
	return out.WorkflowCount, err
}

func TestMigrationCountSwap(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	mask, err := strconv.Atoi(os.Getenv("COUNT_MASK"))
	require.NoError(t, err)
	require.True(t, mask >= 0 && mask < 16)
	require.Equal(t, fmt.Sprintf("temporal_count_%d", mask), os.Getenv("DBNAME"))
	require.Equal(t, fmt.Sprintf("temporal_visibility_count_%d", mask), os.Getenv("VISIBILITY_DBNAME"))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	impl := map[string]string{}
	for i, name := range []string{"matching", "history", "frontend", "worker"} {
		impl[name] = cluster.Go
		if mask&(1<<i) != 0 {
			impl[name] = cluster.Rust
		}
	}
	env, err := serverEnvironment()
	require.NoError(t, err)
	ns := primitives.SystemLocalNamespace
	if impl["worker"] == cluster.Rust {
		ns = "evals-migration-" + uuid.NewString()
		env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns, "TEMPORAL_WORKER_MIGRATION_COUNTS=1")
	}
	c, err := cluster.Start(ctx, cluster.Config{Impl: impl, Env: env, LogDir: os.Getenv("RESULTS"),
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}})
	require.NoError(t, err)
	defer c.Kill()
	pids := c.PIDs()
	require.Len(t, pids, 4)
	for svc, kind := range impl {
		_, err := verifiedExecutable(pids[svc], kind)
		require.NoError(t, err)
	}
	t.Logf("mask=%d services=%v pids=%v", mask, impl, pids)
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, err)
	defer cli.Close()
	if impl["worker"] == cluster.Rust {
		_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{
			Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		})
		require.NoError(t, err)
	}
	seed := uuid.NewString()
	query := "WorkflowId = '" + seed + "'"
	waitForCount := func(want int64) {
		require.Eventually(t, func() bool {
			r, err := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: ns, Query: query})
			return err == nil && r.Count == want
		}, 45*time.Second, 500*time.Millisecond)
	}
	waitForCount(0)
	const queue = "isolated-count-driver"
	driver := worker.New(cli, queue, worker.Options{LocalActivityWorkerOnly: true, DisableEagerActivities: true})
	driver.RegisterWorkflow(migrationCountProbe)
	require.NoError(t, driver.Start())
	defer driver.Stop()
	start := func(id string, in migrationCountInput) client.WorkflowRun {
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue, WorkflowExecutionTimeout: time.Minute}, migrationCountProbe, in)
		require.NoError(t, err)
		return run
	}
	require.NoError(t, start(seed, migrationCountInput{}).Get(ctx, nil))
	waitForCount(1)
	for i, route := range []migrationCountInput{
		{ns, query, primitives.MigrationActivityTQ, "CountWorkflow"},
		{ns, query, primitives.MigrationShardedActivityTQ, "ShardedCountWorkflow"},
		{ns, "WorkflowId = 'absent'", primitives.DefaultWorkerTaskQueue, "CountWorkflow"},
		{ns, "WorkflowId = 'absent'", primitives.DefaultWorkerTaskQueue, "ShardedCountWorkflow"},
	} {
		run := start(uuid.NewString(), route)
		var count int64
		require.NoError(t, run.Get(ctx, &count))
		want := int64(1)
		if i >= 2 {
			want = 0
		}
		require.Equal(t, want, count)
		it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var scheduled, started, completed int64
		for it.HasNext() {
			e, err := it.Next()
			require.NoError(t, err)
			if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
				require.Zero(t, scheduled)
				require.Equal(t, route.Method, a.ActivityType.Name)
				require.Equal(t, route.Queue, a.TaskQueue.Name)
				scheduled = e.EventId
			}
			if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
				require.Equal(t, scheduled, a.ScheduledEventId)
				require.EqualValues(t, 1, a.Attempt)
				require.True(t, len(a.Identity) > 0)
				if impl["worker"] == cluster.Rust {
					require.Equal(t, fmt.Sprintf("temporal-system@rust-global-%d@%s", pids["worker"], ns), a.Identity)
				} else {
					require.Contains(t, a.Identity, "temporal-system@")
				}
				started = e.EventId
			}
			if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
				require.Equal(t, scheduled, a.ScheduledEventId)
				require.Equal(t, started, a.StartedEventId)
				require.Len(t, a.Result.GetPayloads(), 1)
				require.JSONEq(t, fmt.Sprintf(`{"WorkflowCount":%d}`, want), string(a.Result.Payloads[0].Data))
				completed = e.EventId
			}
		}
		require.Positive(t, scheduled)
		require.Greater(t, started, scheduled)
		require.Greater(t, completed, started)
	}
	if impl["worker"] == cluster.Rust {
		var app *temporal.ApplicationError
		run := start(uuid.NewString(), migrationCountInput{"other", query, primitives.MigrationActivityTQ, "CountWorkflow"})
		require.ErrorAs(t, run.Get(ctx, nil), &app)
		require.Equal(t, "InvalidArgument", app.Type())
		require.True(t, app.NonRetryable())
		require.Equal(t, "invalid migration count scope", app.Message())
	}
	t.Logf("verified count mask=%d routes=4 worker=%s", mask, impl["worker"])
}
