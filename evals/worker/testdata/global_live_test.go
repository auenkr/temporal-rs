package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/service/worker/dlq"
	"go.temporal.io/server/service/worker/migration"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type globalLiveInput struct{ Queue, Method, Namespace, Query string }

func globalLiveDriver(ctx workflow.Context, in globalLiveInput) error {
	if in.Method == "" {
		return nil
	}
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{TaskQueue: in.Queue, StartToCloseTimeout: 15 * time.Second, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}})
	var args []any
	switch strings.TrimPrefix(in.Method, "Sharded") {
	case "SeedReplicationQueueWithUserDataEntries":
		args = []any{migrationSeedInput(in.Queue, in.Namespace)}
	case "DescribeTargetCluster":
		args = []any{migration.DescribeTargetClusterRequest{TargetClusterName: in.Namespace}}
	case "GetMetadata":
		args = []any{migration.MetadataRequest{Namespace: in.Namespace}}
	case "CountWorkflow":
		args = []any{&ws.CountWorkflowExecutionsRequest{Namespace: in.Namespace, Query: in.Query}}
	case "ListWorkflows":
		args = []any{&ws.ListWorkflowExecutionsRequest{Namespace: in.Namespace, Query: in.Query, PageSize: 2}}
	case "dlq-read-tasks-activity":
		args = []any{dlq.MergeParams{Key: dlq.Key{TaskCategoryID: -1, SourceCluster: "evals", TargetCluster: "evals"}, BatchSize: 1}, []byte{}}
	default:
		panic("unsupported probe")
	}
	return workflow.ExecuteActivity(ctx, in.Method, args...).Get(ctx, nil)
}

func TestRegisteredGlobalLive(t *testing.T) {
	kind := os.Getenv("GLOBAL_KIND")
	require.Contains(t, []string{cluster.Go, cluster.Rust}, kind)
	for k, v := range map[string]string{"GITHUB_ACTIONS": "true", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "DBNAME": "temporal_glive_" + kind, "VISIBILITY_DBNAME": "temporal_visibility_glive_" + kind} {
		require.Equal(t, v, os.Getenv(k))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	ns := "temporal-system"
	dir := os.Getenv("RESULTS")
	cfg := filepath.Join(dir, "non-eager.yaml")
	require.NoError(t, os.WriteFile(cfg, []byte("system.clusterMetadataRefreshInterval:\n  - value: 1s\nworker.perNamespaceWorkerCount:\n  - value: 0\nsystem.enableActivityEagerExecution:\n  - value: false\n"), 0600))
	t.Setenv("DYNAMIC_CONFIG", cfg)
	env, err := serverEnvironment()
	require.NoError(t, err)

	if kind == cluster.Rust {
		ns = "evals-migration-" + uuid.NewString()
		env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns, "TEMPORAL_WORKER_MIGRATION_METADATA=1", "TEMPORAL_WORKER_MIGRATION_TARGET=1", "TEMPORAL_WORKER_MIGRATION_SEED_NAMESPACE="+ns, "TEMPORAL_WORKER_MIGRATION_COUNTS=1", "TEMPORAL_WORKER_MIGRATION_LIST=1", "TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1")
	}
	bins := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	impl := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": kind}
	serviceEnv := map[string][]string{}
	c, err := cluster.Start(ctx, cluster.Config{Impl: impl, ServiceEnv: serviceEnv, Env: env, LogDir: dir, Binaries: bins})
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

	}
	desc, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	nsID := desc.GetNamespaceInfo().GetId()
	require.NotEmpty(t, nsID)
	hostname, err := os.Hostname()
	require.NoError(t, err)
	owner := "temporal-system@" + hostname
	const driverQueue = "isolated-global-live-driver"
	driver := worker.New(cli, driverQueue, worker.Options{LocalActivityWorkerOnly: true, DisableEagerActivities: true})
	driver.RegisterWorkflow(globalLiveDriver)
	driver.RegisterWorkflow(seedRecoveryDriver)
	require.NoError(t, driver.Start())
	defer driver.Stop()
	start := func(queue string, wf, arg any) client.WorkflowRun {
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue, WorkflowExecutionTimeout: time.Minute}, wf, arg)
		require.NoError(t, err)
		return run
	}
	seed := start(driverQueue, globalLiveDriver, globalLiveInput{})
	require.NoError(t, seed.Get(ctx, nil))
	query := "WorkflowId = '" + seed.GetID() + "'"
	require.Eventually(t, func() bool {
		r, e := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: ns, Query: query})
		return e == nil && r.Count == 1
	}, 45*time.Second, 250*time.Millisecond)
	read := func(run client.WorkflowRun) []*history.HistoryEvent {
		h := &history.History{}
		it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for it.HasNext() {
			e, err := it.Next()
			require.NoError(t, err)
			h.Events = append(h.Events, e)
		}
		raw, err := proto.Marshal(h)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, run.GetRunID()+".pb"), raw, 0600))
		d, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		require.NoError(t, err)
		require.Empty(t, d.PendingActivities)
		return h.Events
	}
	const def = primitives.DefaultWorkerTaskQueue
	// Invalid workflow type cannot select a delete or merge path.
	invalid := start(def, dlq.WorkflowName, dlq.WorkflowParams{WorkflowType: "probe-invalid"})
	require.Error(t, invalid.Get(ctx, nil))
	events := read(invalid)
	var wft int
	for _, e := range events {
		require.Nil(t, e.GetActivityTaskScheduledEventAttributes())
		require.Nil(t, e.GetWorkflowTaskFailedEventAttributes())
		if a := e.GetWorkflowTaskStartedEventAttributes(); a != nil {
			wft++
			require.Equal(t, owner, a.Identity)
		}
	}
	require.Equal(t, 1, wft)
	f := events[len(events)-1].GetWorkflowExecutionFailedEventAttributes().GetFailure()
	require.Equal(t, "probe-invalid", f.GetMessage())
	require.Equal(t, "dlq-error-type-invalid-workflow-type", f.GetApplicationFailureInfo().GetType())
	require.True(t, f.GetApplicationFailureInfo().GetNonRetryable())
	rows := []string{"invalid DLQ workflow " + f.GetApplicationFailureInfo().GetType() + " " + owner}
	phase := "live"
	expectedCounts := targetCounts
	probe := func(q, method, target string) {
		t.Helper()
		t.Logf("probe %s %s", q, method)
		run := start(driverQueue, globalLiveDriver, globalLiveInput{q, method, target, query})
		err := run.Get(ctx, nil)
		failure := ""
		message := ""
		if method == targetMethod {
			if count, ok := expectedCounts[target]; !ok {
				failure = "TargetClusterNotRegistered"
				message = fmt.Sprintf("target cluster %q not registered in cluster metadata", target)
			} else if count <= 0 {
				failure = "InvalidTargetShardCount"
				message = fmt.Sprintf("target cluster %q has non-positive ShardCount (%d) in cluster metadata", target, count)
			}
		} else if method == seedMethod && target != ns {
			failure = "InvalidArgument"
			message = "invalid migration seed scope"
			if target == "" {
				message = "namespace is required"
			}
		} else if target != ns {
			failure = "InvalidArgument"
		} else if method == "dlq-read-tasks-activity" {
			failure = "dlq-error-type-invalid-request"
		}
		if failure == "" {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
		}
		var scheduled, started, terminal int64
		for _, e := range read(run) {
			require.Nil(t, e.GetWorkflowTaskFailedEventAttributes())
			require.Nil(t, e.GetActivityTaskTimedOutEventAttributes())
			require.Nil(t, e.GetActivityTaskCanceledEventAttributes())
			if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
				require.Zero(t, scheduled)
				scheduled = e.EventId
				require.Equal(t, q, a.TaskQueue.Name)
				require.Equal(t, method, a.ActivityType.Name)
				if method == targetMethod {
					require.Len(t, a.Input.GetPayloads(), 1)
					require.JSONEq(t, fmt.Sprintf(`{"TargetClusterName":%q}`, target), string(a.Input.Payloads[0].Data))
				}
				if method == seedMethod {
					require.Len(t, a.Input.GetPayloads(), 1)
					want, err := json.Marshal(migrationSeedInput(q, target))
					require.NoError(t, err)
					require.JSONEq(t, string(want), string(a.Input.Payloads[0].Data))
				}
				require.EqualValues(t, 1, a.RetryPolicy.MaximumAttempts)
			}
			if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
				require.Zero(t, started)
				started = e.EventId
				require.Positive(t, scheduled)
				require.Equal(t, scheduled, a.ScheduledEventId)
				require.EqualValues(t, 1, a.Attempt)
				require.Equal(t, owner, a.Identity)
			}
			if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
				require.Empty(t, failure)
				require.Zero(t, terminal)
				terminal = e.EventId
				require.Equal(t, scheduled, a.ScheduledEventId)
				require.Equal(t, started, a.StartedEventId)
				require.Equal(t, owner, a.Identity)
				if method == seedMethod {
					require.Empty(t, a.Result.GetPayloads())
					continue
				}
				require.Len(t, a.Result.GetPayloads(), 1)
				body := a.Result.Payloads[0].Data
				switch strings.TrimPrefix(method, "Sharded") {
				case "DescribeTargetCluster":
					require.JSONEq(t, fmt.Sprintf(`{"ShardCount":%d}`, expectedCounts[target]), string(body))
				case "GetMetadata":
					require.JSONEq(t, fmt.Sprintf(`{"NamespaceID":%q,"ShardCount":4}`, nsID), string(body))
				case "CountWorkflow":
					require.JSONEq(t, `{"WorkflowCount":1}`, string(body))
				case "ListWorkflows":
					var page struct {
						Executions []struct {
							ID  string `json:"business_id"`
							Run string `json:"run_id"`
						}
						NextPageToken []byte
					}
					require.NoError(t, json.Unmarshal(body, &page))
					require.Len(t, page.Executions, 1)
					require.Empty(t, page.NextPageToken)
					require.Equal(t, seed.GetID(), page.Executions[0].ID)
					require.Equal(t, seed.GetRunID(), page.Executions[0].Run)
				default:
					t.Fatal("unexpected success")
				}
			}
			if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
				require.NotEmpty(t, failure)
				require.Zero(t, terminal)
				terminal = e.EventId
				require.Equal(t, scheduled, a.ScheduledEventId)
				require.Equal(t, started, a.StartedEventId)
				require.Equal(t, owner, a.Identity)
				require.Equal(t, failure, a.Failure.GetApplicationFailureInfo().GetType())
				require.True(t, a.Failure.GetApplicationFailureInfo().GetNonRetryable())
				if method == targetMethod || method == seedMethod {
					require.Equal(t, message, a.Failure.Message)
				} else if target == ns {
					require.Equal(t, "GetDLQTasks failed", a.Failure.Message)
					require.Contains(t, a.Failure.GetCause().GetMessage(), "Invalid task category id: -1")
				} else {
					require.Equal(t, "invalid migration metadata scope", a.Failure.Message)
				}
			}
		}
		require.Positive(t, scheduled)
		require.Greater(t, started, scheduled)
		require.Greater(t, terminal, started)
		if method == targetMethod {
			rows = append(rows, fmt.Sprintf("%s|%s|%s|%s|%q|%d|%s", phase, q, method, owner, target, expectedCounts[target], failure))
		} else if method == seedMethod && target == "" {
			rows = append(rows, strings.Join([]string{q, method, owner, failure, message}, "|"))
		} else if target == ns {
			rows = append(rows, strings.Join([]string{q, method, owner, failure}, "|"))
		}
		t.Logf("verified %s %s run=%s failure=%s", q, method, run.GetRunID(), failure)
	}
	for _, q := range []string{def, primitives.DLQActivityTQ} {
		probe(q, "dlq-read-tasks-activity", ns)
	}
	for i, q := range []string{primitives.MigrationActivityTQ, primitives.MigrationShardedActivityTQ} {
		prefix := ""
		if i == 1 {
			prefix = "Sharded"
		}
		for _, queue := range []string{def, q} {
			for _, method := range []string{"GetMetadata", "CountWorkflow", "ListWorkflows"} {
				probe(queue, prefix+method, ns)
			}
			if kind == cluster.Rust {
				probe(queue, prefix+"GetMetadata", "temporal-system")
			}
		}
	}
	// Go startup backfills zero shard counts. Exercise the live cache on both owners.
	db, err := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/temporal_glive_"+kind+"?sslmode=disable")
	require.NoError(t, err)
	defer db.Close(ctx)
	seedTargetClusters(t, ctx, "temporal_glive_"+kind)
	stored := migrationSnapshot(t, ctx, db, "seeded")
	time.Sleep(3 * time.Second)
	checkTargets := func() {
		for _, queue := range []string{def, primitives.MigrationShardedActivityTQ} {
			for _, name := range []string{"evals-migration-west", "evals-migration-missing", "evals-migration-zero", "evals-migration-negative"} {
				probe(queue, targetMethod, name)
			}
		}
	}
	checkTargets()
	require.Equal(t, stored, migrationSnapshot(t, ctx, db, phase))
	require.NoError(t, c.StopService("worker"))
	require.NoError(t, c.StartService(ctx, "worker"))
	restarted := c.PIDs()
	require.NotEqual(t, pids["worker"], restarted["worker"])
	for _, peer := range []string{"frontend", "history", "matching"} {
		require.Equal(t, pids[peer], restarted[peer])
	}
	path, err := verifiedExecutable(restarted["worker"], kind)
	require.NoError(t, err)
	t.Logf("restarted worker pid=%d exe=%s", restarted["worker"], path)
	phase = "restart"
	expectedCounts = map[string]int32{"evals-migration-west": 32, "evals-migration-zero": 4, "evals-migration-negative": -3}
	checkTargets()
	require.Equal(t, stored, migrationSnapshot(t, ctx, db, phase))
	require.NoError(t, c.StopService("worker"))
	interrupted := interruptMigrationStartup(t, ctx, db, bins[kind], kind, env)
	require.Equal(t, stored, migrationSnapshot(t, ctx, db, "interrupted"))
	require.NoError(t, c.StartService(ctx, "worker"))
	retry := c.PIDs()
	require.NotEqual(t, interrupted, retry["worker"])
	require.NotEqual(t, restarted["worker"], retry["worker"])
	for _, peer := range []string{"frontend", "history", "matching"} {
		require.Equal(t, pids[peer], retry[peer])
	}
	path, err = verifiedExecutable(retry["worker"], kind)
	require.NoError(t, err)
	t.Logf("retry worker pid=%d exe=%s", retry["worker"], path)
	phase = "retry"
	checkTargets()
	require.Equal(t, stored, migrationSnapshot(t, ctx, db, phase))
	checkMigrationSeed(t, ctx, db, ns, nsID, kind == cluster.Rust, probe)
	require.Len(t, rows, 43)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "trace"), []byte(strings.Join(rows, "\n")+"\n"), 0600))
	require.NoError(t, c.StopService("worker"))
	if kind == cluster.Rust {
		recoverMigrationSeed(t, ctx, db, c, impl, serviceEnv, cli, ns, nsID, driverQueue, owner, read)
	}
}
