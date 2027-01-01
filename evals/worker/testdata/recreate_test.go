package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	batch "go.temporal.io/api/batch/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	op "go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/service/worker/batcher"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestWorkerNamespaceRecreation(t *testing.T) {
	if os.Getenv("STANDARD_WORKER_TEST") != "1" || os.Getenv("GITHUB_ACTIONS") != "true" {
		t.Skip("requires isolated Actions fixture")
	}
	require.Equal(t, "temporal_worker_eval", os.Getenv("DBNAME"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	require.Equal(t, "5432", os.Getenv("SQL_PORT"))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	name := "evals-" + uuid.NewString()
	env, err := serverEnvironment()
	require.NoError(t, err)
	dir := t.TempDir()
	cfg := filepath.Join(dir, "refresh.yaml")
	require.NoError(t, os.WriteFile(cfg, []byte("system.namespaceCacheRefreshInterval:\n  - value: 1s\nfrontend.enableNamespaceSoftDelete:\n  - value: true\n"), 0600))
	env = append(env, "DYNAMIC_CONFIG_FILE_PATH="+cfg)
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	roles := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": cluster.Rust}
	scope := []string{"TEMPORAL_WORKER_BATCH_NAMESPACE=" + name, "TEMPORAL_WORKER_BATCH_PAGE_SIZE=2"}
	extra := map[string][]string{"worker": scope}
	c, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: roles, Env: env, ServiceEnv: extra, LogDir: dir})
	require.NoError(t, err)
	defer c.Kill()
	pid := workerProcess(t, c, binaries[cluster.Rust])
	stop := func() {
		t.Helper()
		require.NoError(t, c.StopService("worker"))
		_, err := os.Stat(fmt.Sprintf("/proc/%d", pid))
		require.True(t, os.IsNotExist(err))
		t.Logf("confirmed exit %s pid=%d", roles["worker"], pid)
	}
	start := func(impl, pin string) {
		t.Helper()
		require.Zero(t, c.PIDs()["worker"])
		roles["worker"] = impl
		delete(extra, "worker")
		if impl == cluster.Rust {
			extra["worker"] = append(scope, "TEMPORAL_WORKER_BATCH_NAMESPACE_ID="+pin)
		}
		require.NoError(t, c.StartService(ctx, "worker"))
		pid = workerProcess(t, c, binaries[impl])
	}
	waitLog := func(marker string) {
		t.Helper()
		files, err := filepath.Glob(filepath.Join(dir, "*-worker-rust.log"))
		require.NoError(t, err)
		require.NotEmpty(t, files)
		path := files[len(files)-1]
		require.Eventually(t, func() bool {
			data, err := os.ReadFile(path)
			return err == nil && bytes.Contains(data, []byte(marker))
		}, 40*time.Second, 100*time.Millisecond, marker)
		require.Equal(t, pid, workerProcess(t, c, binaries[cluster.Rust]))
	}
	dial := func() client.Client {
		cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: name})
		require.NoError(t, err)
		t.Cleanup(cli.Close)
		return cli
	}
	cli := dial()
	svc := cli.WorkflowService()
	register := func() string {
		t.Helper()
		_, err := svc.RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
		require.NoError(t, err)
		resp, err := svc.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: name})
		require.NoError(t, err)
		id := resp.GetNamespaceInfo().GetId()
		require.NotEmpty(t, id)
		require.Eventually(t, func() bool {
			n, err := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: name})
			return err == nil && n.Count == 0
		}, 30*time.Second, 200*time.Millisecond)
		t.Logf("registered %s as %s", name, id)
		return id
	}
	first := register()
	const job = "reused-job"
	target := func(i int) client.WorkflowRun {
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: fmt.Sprintf("target-%02d", i), TaskQueue: "no-pollers"}, pinnedExecution)
		require.NoError(t, err)
		return run
	}
	const query = "WorkflowType = 'pinnedExecution'"
	submit := func(n int, signal string) string {
		t.Helper()
		require.Eventually(t, func() bool {
			r, err := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: name, Query: query})
			return err == nil && r.Count == int64(n)
		}, 30*time.Second, 200*time.Millisecond)
		_, err := svc.StartBatchOperation(ctx, &ws.StartBatchOperationRequest{
			Namespace: name, JobId: job, Reason: "identity isolation", VisibilityQuery: query, MaxOperationsPerSecond: 1,
			Operation: &ws.StartBatchOperationRequest_SignalOperation{SignalOperation: &batch.BatchOperationSignal{Signal: signal, Identity: "recreate-eval"}},
		})
		require.NoError(t, err)
		desc, err := svc.DescribeWorkflowExecution(ctx, &ws.DescribeWorkflowExecutionRequest{Namespace: name, Execution: &common.WorkflowExecution{WorkflowId: job}})
		require.NoError(t, err)
		return desc.WorkflowExecutionInfo.Execution.RunId
	}
	old := target(0)
	for i := 1; i < 20; i++ {
		target(i)
	}
	oldJob := submit(20, "old")
	var saved batcher.HeartBeatDetails
	require.Eventually(t, func() bool {
		desc, err := svc.DescribeWorkflowExecution(ctx, &ws.DescribeWorkflowExecutionRequest{Namespace: name, Execution: &common.WorkflowExecution{WorkflowId: job, RunId: oldJob}})
		if err != nil || len(desc.PendingActivities) != 1 {
			return false
		}
		a := desc.PendingActivities[0]
		return a.HeartbeatDetails != nil && converter.GetDefaultDataConverter().FromPayloads(a.HeartbeatDetails, &saved) == nil &&
			saved.SuccessCount > 0 && saved.SuccessCount < 20 && len(saved.PageToken) > 0 && a.LastWorkerIdentity == fmt.Sprintf("temporal-system@rust-worker-%d@%s", pid, name)
	}, 45*time.Second, 100*time.Millisecond)
	t.Logf("old checkpoint run=%s credited=%d tokenBytes=%d", oldJob, saved.SuccessCount, len(saved.PageToken))
	_, err = cli.OperatorService().SoftDeleteNamespace(ctx, &op.SoftDeleteNamespaceRequest{NamespaceId: first})
	require.NoError(t, err)
	waitLog("Drained isolated Worker for " + name)

	// The public hard-delete workflow requires a system Worker. With only the
	// isolated Rust owner running, remove just the verified soft-deleted ID
	// using the pinned store. Leave old executions and visibility in place.
	serializer := serialization.NewSerializer()
	logger := log.NewNoopLogger()
	factory := sql.NewFactory(config.SQL{PluginName: "postgres12", DatabaseName: "temporal_worker_eval", ConnectProtocol: "tcp", ConnectAddr: "127.0.0.1:5432", User: "temporal", Password: "temporal", MaxConns: 3, MaxIdleConns: 1}, resolver.NewNoopResolver(), "active", logger, metrics.NoopMetricsHandler, serializer)
	defer factory.Close()
	store, err := factory.NewMetadataStore()
	require.NoError(t, err)
	manager := persistence.NewMetadataManagerImpl(store, serializer, logger, "active")
	row, err := manager.GetNamespace(ctx, &persistence.GetNamespaceRequest{ID: first})
	require.NoError(t, err)
	require.Equal(t, name, row.Namespace.Info.Name)
	require.Equal(t, enums.NAMESPACE_STATE_SOFT_DELETED, row.Namespace.Info.State)
	require.NoError(t, manager.DeleteNamespace(ctx, &persistence.DeleteNamespaceRequest{ID: first}))
	absent := func() {
		require.Eventually(t, func() bool {
			_, err := svc.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: name})
			_, gone := err.(*serviceerror.NamespaceNotFound)
			return gone
		}, 30*time.Second, 200*time.Millisecond)
	}
	absent()
	cli = dial()
	svc = cli.WorkflowService()
	second := register()
	require.NotEqual(t, first, second)
	waitLog("Refused isolated Worker namespace ID " + second)
	missing := func(id, run string) {
		_, err := svc.DescribeWorkflowExecution(ctx, &ws.DescribeWorkflowExecutionRequest{Namespace: name, Execution: &common.WorkflowExecution{WorkflowId: id, RunId: run}})
		require.ErrorAs(t, err, new(*serviceerror.NotFound))
	}
	missing(job, oldJob)
	missing(old.GetID(), old.GetRunID())
	fresh := target(0)
	require.NotEqual(t, old.GetRunID(), fresh.GetRunID())
	newJob := submit(1, "fresh")
	require.NotEqual(t, oldJob, newJob)
	untouched := func() {
		t.Helper()
		history := cli.GetWorkflowHistory(ctx, job, newJob, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		started := false
		for history.HasNext() {
			event, err := history.Next()
			require.NoError(t, err)
			started = started || event.GetWorkflowExecutionStartedEventAttributes() != nil
			require.Nil(t, event.GetWorkflowTaskStartedEventAttributes())
			require.Nil(t, event.GetActivityTaskStartedEventAttributes())
		}
		require.True(t, started)
	}
	stop()
	untouched()
	start(cluster.Rust, first)
	waitLog("Refused isolated Worker namespace ID " + second)
	stop()
	untouched()
	start(cluster.Rust, second)
	verify := func(run string, target client.WorkflowRun, signal, owner string) {
		t.Helper()
		var progress batcher.HeartBeatDetails
		require.NoError(t, cli.GetWorkflow(ctx, job, run).Get(ctx, &progress))
		require.EqualValues(t, 1, progress.SuccessCount)
		require.Zero(t, progress.ErrorCount)
		require.Empty(t, progress.PageToken)
		history := cli.GetWorkflowHistory(ctx, job, run, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		activities := 0
		for history.HasNext() {
			event, err := history.Next()
			require.NoError(t, err)
			if w := event.GetWorkflowTaskStartedEventAttributes(); w != nil {
				require.Equal(t, owner, w.Identity)
			}
			if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
				require.Equal(t, owner, a.Identity)
				require.EqualValues(t, 1, a.Attempt)
				activities++
			}
		}
		require.Equal(t, 1, activities)
		history = cli.GetWorkflowHistory(ctx, target.GetID(), target.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		signals := 0
		for history.HasNext() {
			event, err := history.Next()
			require.NoError(t, err)
			if s := event.GetWorkflowExecutionSignaledEventAttributes(); s != nil {
				require.Equal(t, signal, s.SignalName)
				require.Equal(t, "recreate-eval", s.Identity)
				signals++
			}
		}
		require.Equal(t, 1, signals)
	}
	verify(newJob, fresh, "fresh", fmt.Sprintf("temporal-system@rust-worker-%d@%s", pid, name))
	stop()
	start(cluster.Go, "")
	deleted, err := cli.OperatorService().DeleteNamespace(ctx, &op.DeleteNamespaceRequest{Namespace: name, NamespaceDeleteDelay: durationpb.New(time.Hour)})
	require.NoError(t, err)
	require.NotEmpty(t, deleted.DeletedNamespace)
	stop()
	absent()
	cli = dial()
	svc = cli.WorkflowService()
	third := register()
	require.NotContains(t, []string{first, second}, third)
	missing(job, newJob)
	missing(fresh.GetID(), fresh.GetRunID())
	next := target(0)
	nextJob := submit(1, "go")
	require.NotContains(t, []string{oldJob, newJob}, nextJob)
	start(cluster.Rust, second)
	waitLog("Refused isolated Worker namespace ID " + third)
	stop()
	newJob = nextJob
	untouched()
	start(cluster.Go, "")
	host, err := os.Hostname()
	require.NoError(t, err)
	verify(nextJob, next, "go", "temporal-system@"+host+"@"+name)
	stop()
	t.Log("recreation identities=3 stale=denied fresh=rust,go duplicate=0 skipped=0")
}
