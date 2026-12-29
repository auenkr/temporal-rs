package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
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

func countHandoff(ctx workflow.Context, in migrationCountInput) (int64, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue: in.Queue, StartToCloseTimeout: 12 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 2, InitialInterval: time.Second},
	})
	var out struct{ WorkflowCount int64 }
	err := workflow.ExecuteActivity(ctx, in.Method, &ws.CountWorkflowExecutionsRequest{
		Namespace: in.Namespace, Query: in.Query,
	}).Get(ctx, &out)
	return out.WorkflowCount, err
}

func TestCountHandoff(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	frontend, matching := os.Getenv("COUNT_FRONTEND"), os.Getenv("COUNT_MATCHING")
	require.Contains(t, []string{cluster.Go, cluster.Rust}, frontend)
	require.Contains(t, []string{cluster.Go, cluster.Rust}, matching)
	require.True(t, frontend == cluster.Rust || matching == cluster.Rust)
	h, first, mode := os.Getenv("COUNT_HISTORY"), os.Getenv("COUNT_FIRST"), os.Getenv("COUNT_MODE")
	require.Contains(t, []string{cluster.Go, cluster.Rust}, h)
	require.Contains(t, []string{cluster.Go, cluster.Rust}, first)
	require.Contains(t, []string{"classic", "sharded"}, mode)
	suffix := frontend + "_" + matching + "_" + h + "_" + first + "_" + mode
	require.Equal(t, "temporal_handoff_"+suffix, os.Getenv("DBNAME"))
	require.Equal(t, "temporal_visibility_handoff_"+suffix, os.Getenv("VISIBILITY_DBNAME"))
	second := cluster.Rust
	if first == cluster.Rust {
		second = cluster.Go
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	ns := "evals-migration-" + uuid.NewString()
	gate := t.TempDir()
	env, err := serverEnvironment()
	require.NoError(t, err)
	env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns, "TEMPORAL_WORKER_MIGRATION_COUNTS=1", "COUNT_GATE="+gate)
	impl := map[string]string{"frontend": frontend, "matching": matching, "history": h, "worker": first}
	t.Logf("handoff case=%s services=%v", suffix, impl)
	// Register the isolated namespace before either dedicated poller starts.
	original := cluster.Services
	cluster.Services = []string{"matching", "history", "frontend"}
	c, err := cluster.Start(ctx, cluster.Config{Impl: impl, Env: env, LogDir: os.Getenv("RESULTS"),
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}})
	cluster.Services = original
	require.NoError(t, err)
	defer c.Kill()
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, err)
	defer cli.Close()
	_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{
		Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
	})
	require.NoError(t, err)
	seed := uuid.NewString()
	query := "WorkflowId = '" + seed + "'"
	waitCount := func(want int64) {
		require.Eventually(t, func() bool {
			r, err := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: ns, Query: query})
			return err == nil && r.Count == want
		}, 45*time.Second, 500*time.Millisecond)
	}
	waitCount(0)
	reg, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	require.NotEmpty(t, reg.GetNamespaceInfo().GetId())
	require.NoError(t, c.StartService(ctx, "worker"))
	before := c.PIDs()
	for service, kind := range impl {
		_, err := verifiedExecutable(before[service], kind)
		require.NoError(t, err)
	}
	const queue = "count-handoff-driver"
	driver := worker.New(cli, queue, worker.Options{LocalActivityWorkerOnly: true, DisableEagerActivities: true})
	driver.RegisterWorkflow(migrationCountProbe)
	driver.RegisterWorkflow(countHandoff)
	require.NoError(t, driver.Start())
	defer driver.Stop()
	seedRun, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: seed, TaskQueue: queue}, migrationCountProbe, migrationCountInput{})
	require.NoError(t, err)
	require.NoError(t, seedRun.Get(ctx, nil))
	waitCount(1)
	in := migrationCountInput{ns, query, primitives.MigrationActivityTQ, "CountWorkflow"}
	if mode == "sharded" {
		in.Queue, in.Method = primitives.MigrationShardedActivityTQ, "ShardedCountWorkflow"
	}
	require.NoError(t, os.WriteFile(filepath.Join(gate, "query"), []byte(query), 0600))
	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: uuid.NewString(), TaskQueue: queue, WorkflowExecutionTimeout: 90 * time.Second,
	}, countHandoff, in)
	require.NoError(t, err)
	record := ns + "\n" + query + "\n1"
	require.Eventually(t, func() bool {
		b, err := os.ReadFile(filepath.Join(gate, "held"))
		return err == nil && string(b) == record
	}, 40*time.Second, 50*time.Millisecond)
	owner := func(kind string, pid int, identity string) {
		t.Helper()
		if kind == cluster.Rust {
			require.Equal(t, fmt.Sprintf("temporal-system@rust-global-%d@%s", pid, ns), identity)
		} else {
			require.Regexp(t, "^temporal-system@.+", identity)
			require.NotContains(t, identity, "rust-global-")
		}
	}
	describe := func() *ws.DescribeWorkflowExecutionResponse {
		t.Helper()
		d, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		require.NoError(t, err)
		require.Equal(t, enums.WORKFLOW_EXECUTION_STATUS_RUNNING, d.WorkflowExecutionInfo.Status)
		require.Len(t, d.PendingActivities, 1)
		require.Equal(t, in.Method, d.PendingActivities[0].ActivityType.Name)
		return d
	}
	a := describe().PendingActivities[0]
	require.EqualValues(t, 1, a.Attempt)
	require.Equal(t, enums.PENDING_ACTIVITY_STATE_STARTED, a.State)
	owner(first, before["worker"], a.LastWorkerIdentity)
	t.Logf("held after read run=%s owner=%s pid=%d", run.GetRunID(), a.LastWorkerIdentity, before["worker"])
	require.NoError(t, c.CrashService("worker"))
	deadline := time.Now().Add(35 * time.Second)
	for {
		pending := describe().PendingActivities[0]
		require.Equal(t, a.ActivityId, pending.ActivityId)
		if pending.Attempt == 2 {
			require.Equal(t, enums.PENDING_ACTIVITY_STATE_SCHEDULED, pending.State)
			require.Equal(t, enums.TIMEOUT_TYPE_START_TO_CLOSE, pending.LastFailure.GetTimeoutFailureInfo().GetTimeoutType())
			break
		}
		require.EqualValues(t, 1, pending.Attempt)
		require.True(t, time.Now().Before(deadline), "no persisted timeout retry: %v", pending)
		time.Sleep(200 * time.Millisecond)
	}
	_, err = os.Stat(filepath.Join(gate, "retried"))
	require.ErrorIs(t, err, os.ErrNotExist)
	impl["worker"] = second
	require.NoError(t, c.StartService(ctx, "worker"))
	after := c.PIDs()
	require.NotEqual(t, before["worker"], after["worker"])
	_, err = verifiedExecutable(after["worker"], second)
	require.NoError(t, err)
	for _, svc := range []string{"matching", "history", "frontend"} {
		require.Equal(t, before[svc], after[svc])
	}
	var result int64
	require.NoError(t, run.Get(ctx, &result))
	require.EqualValues(t, 1, result)
	b, err := os.ReadFile(filepath.Join(gate, "retried"))
	require.NoError(t, err)
	require.Equal(t, record, string(b))
	_, err = os.Stat(filepath.Join(gate, "extra"))
	require.ErrorIs(t, err, os.ErrNotExist)
	it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var scheduled, started, completed int64
	for it.HasNext() {
		e, err := it.Next()
		require.NoError(t, err)
		require.Nil(t, e.GetWorkflowTaskFailedEventAttributes())
		require.Nil(t, e.GetActivityTaskFailedEventAttributes())
		require.Nil(t, e.GetActivityTaskTimedOutEventAttributes())
		if attr := e.GetActivityTaskScheduledEventAttributes(); attr != nil {
			require.Zero(t, scheduled)
			require.Equal(t, a.ActivityId, attr.ActivityId)
			require.Equal(t, in.Queue, attr.TaskQueue.Name)
			require.Equal(t, in.Method, attr.ActivityType.Name)
			scheduled = e.EventId
		}
		if attr := e.GetActivityTaskStartedEventAttributes(); attr != nil {
			require.Zero(t, started)
			require.Equal(t, scheduled, attr.ScheduledEventId)
			require.EqualValues(t, 2, attr.Attempt)
			require.Equal(t, enums.TIMEOUT_TYPE_START_TO_CLOSE, attr.LastFailure.GetTimeoutFailureInfo().GetTimeoutType())
			owner(second, after["worker"], attr.Identity)
			started = e.EventId
		}
		if attr := e.GetActivityTaskCompletedEventAttributes(); attr != nil {
			require.Zero(t, completed)
			require.Equal(t, scheduled, attr.ScheduledEventId)
			require.Equal(t, started, attr.StartedEventId)
			require.Len(t, attr.Result.GetPayloads(), 1)
			require.JSONEq(t, `{"WorkflowCount":1}`, string(attr.Result.Payloads[0].Data))
			completed = e.EventId
		}
	}
	require.Positive(t, scheduled)
	require.Greater(t, started, scheduled)
	require.Greater(t, completed, started)
	desc, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	require.Equal(t, reg.NamespaceInfo.Id, desc.NamespaceInfo.Id)
	require.Equal(t, enums.NAMESPACE_STATE_REGISTERED, desc.NamespaceInfo.State)
	t.Logf("verified handoff %s history=%s worker=%s->%s frontend=%s matching=%s pid=%d->%d reads=2 completed=1", mode, h, first, second, frontend, matching, before["worker"], after["worker"])
}
