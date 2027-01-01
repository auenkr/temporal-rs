package main

import (
	"bytes"
	"context"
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
	batch "go.temporal.io/api/batch/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	op "go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/service/worker/batcher"
	"google.golang.org/protobuf/proto"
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
	pair := os.Getenv("RECLAIM_PAIR")
	multi := strings.HasPrefix(pair, "pages-")
	config := "system.namespaceCacheRefreshInterval:\n  - value: 1s\nfrontend.enableNamespaceSoftDelete:\n  - value: true\n"
	if multi {
		config += "frontend.deleteNamespaceDeletePageSize:\n  - value: 6\nfrontend.deleteNamespaceConcurrentDeleteExecutionsActivities:\n  - value: 1\n"
	}
	require.NoError(t, os.WriteFile(cfg, []byte(config), 0600))
	env = append(env, "DYNAMIC_CONFIG_FILE_PATH="+cfg)
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	roles := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": cluster.Rust}
	scope := []string{"TEMPORAL_WORKER_BATCH_NAMESPACE=" + name, "TEMPORAL_WORKER_BATCH_PAGE_SIZE=2"}
	route := filepath.Join(dir, "route")
	extra := map[string][]string{"worker": scope, "frontend": {"EVAL_RECLAIM_ROUTE=" + route}}
	defer func() {
		if t.Failed() {
			files, _ := filepath.Glob(filepath.Join(dir, "*-worker-*.log"))
			for _, file := range files {
				data, _ := os.ReadFile(file)
				t.Logf("%s %s", file, data[max(0, len(data)-3500):])
			}
		}
	}()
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
	sentinel := "evals-" + uuid.NewString()
	_, err = svc.RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: sentinel, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	control, err := svc.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: sentinel})
	require.NoError(t, err)
	other, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: sentinel})
	require.NoError(t, err)
	defer other.Close()
	safe, err := other.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "target-00", TaskQueue: "no-pollers"}, pinnedExecution)
	require.NoError(t, err)
	checkSentinel := func() {
		current, err := svc.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: sentinel})
		require.NoError(t, err)
		require.Equal(t, control.NamespaceInfo.Id, current.NamespaceInfo.Id)
		desc, err := other.DescribeWorkflowExecution(ctx, safe.GetID(), safe.GetRunID())
		require.NoError(t, err)
		require.Equal(t, enums.WORKFLOW_EXECUTION_STATUS_RUNNING, desc.WorkflowExecutionInfo.Status)
		require.Equal(t, safe.GetRunID(), desc.WorkflowExecutionInfo.Execution.RunId)
		t.Logf("sentinel retained id=%s run=%s", current.NamespaceInfo.Id, safe.GetRunID())
	}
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
	runs := map[string]string{old.GetID(): old.GetRunID()}
	for i := 1; i < 20; i++ {
		run := target(i)
		runs[run.GetID()] = run.GetRunID()
	}
	oldJob := submit(20, "old")
	runs[job] = oldJob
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

	stop()
	require.NoError(t, os.WriteFile(route, []byte(name), 0600))
	binaries[cluster.Rust] = os.Getenv("RECLAIM_SERVER")
	from, to := cluster.Rust, cluster.Rust
	switch strings.TrimPrefix(pair, "pages-") {
	case "go-go":
		from, to = cluster.Go, cluster.Go
	case "go-rust":
		from = cluster.Go
	case "rust-go":
		to = cluster.Go
	case "":
	default:
		t.Fatal("unknown handover")
	}
	launch := func(impl string, pause bool) string {
		require.Zero(t, c.PIDs()["worker"])
		roles["worker"] = impl
		extra["worker"] = []string{"GITHUB_ACTIONS=true", "TEMPORAL_WORKER_RECLAIM_EVAL=" + name + "/" + first}
		if impl == cluster.Go {
			extra["worker"] = []string{"EVAL_RECLAIM_QUEUE=evals-reclaim-" + name}
		}
		if pause && multi {
			extra["worker"] = append(extra["worker"], "EVAL_RECLAIM_PAUSE=before")
		} else if pause {
			extra["worker"] = append(extra["worker"], "EVAL_RECLAIM_PAUSE=1")
		}
		require.NoError(t, c.StartService(ctx, "worker"))
		pid = workerProcess(t, c, binaries[impl])
		return fmt.Sprintf("%s-reclaim-%d", impl, pid)
	}
	reclaimPublic(t, ctx, cli, name, first, 21, dir, launch(from, pair != ""), func() string {
		if pair == "" {
			stop()
		} else {
			require.NoError(t, c.CrashService("worker"))
			_, err := os.Stat(fmt.Sprintf("/proc/%d", pid))
			require.True(t, os.IsNotExist(err))
			if multi {
				remainingRuns(t, ctx, first, runs, 14)
				auditRequests(t, dir, runs, 7)
			} else {
				remainingRuns(t, ctx, first, runs, 20)
			}
		}
		checkSentinel()
		return launch(to, false)
	})
	stop()
	checkSentinel()
	if pair != "" {
		remainingRuns(t, ctx, first, runs, 0)
		if multi {
			auditRequests(t, dir, runs, 21)
		}
		return
	}
	require.NoError(t, os.Remove(route))
	binaries[cluster.Rust] = os.Getenv("RUST_SERVER")
	cli = dial()
	svc = cli.WorkflowService()
	second := register()
	require.NotEqual(t, first, second)
	start(cluster.Rust, first)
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
	reclaimPublic(t, ctx, cli, name, second, 2, dir, "", nil)
	stop()
	checkSentinel()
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

func workerLogs(t *testing.T, dir string) string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*-worker-*.log"))
	require.NoError(t, err)
	var logs strings.Builder
	for _, file := range files {
		data, err := os.ReadFile(file)
		require.NoError(t, err)
		logs.Write(data)
		logs.WriteByte('\n')
	}
	return logs.String()
}

func auditRequests(t *testing.T, dir string, runs map[string]string, count int) {
	t.Helper()
	seen := map[string]bool{}
	for _, line := range strings.Split(workerLogs(t, dir), "\n") {
		if strings.HasPrefix(line, "reclaim-request ") {
			fields := strings.Fields(line)
			require.Len(t, fields, 3)
			require.False(t, seen[fields[1]], line)
			require.Equal(t, runs[fields[1]], fields[2])
			seen[fields[1]] = true
		}
	}
	require.Len(t, seen, count)
	t.Logf("observed delete requests=%d duplicates=0", count)
}

// Independent read-only visibility observation while both Workers are down.
func remainingRuns(t *testing.T, ctx context.Context, id string, runs map[string]string, count int) {
	t.Helper()
	require.Equal(t, "temporal_worker_eval_visibility", os.Getenv("VISIBILITY_DBNAME"))
	require.Equal(t, uuid.MustParse(id).String(), id)
	var rows []string
	require.Eventually(t, func() bool {
		cmd := exec.CommandContext(ctx, "psql", "-XAt", "-h", "127.0.0.1", "-p", "5432", "-U", "temporal", "-d", "temporal_worker_eval_visibility", "-c", "SELECT workflow_id,trim(run_id) FROM executions_visibility WHERE namespace_id='"+id+"' ORDER BY workflow_id")
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		out, err := cmd.Output()
		rows = strings.Fields(string(out))
		return err == nil && len(rows) == count
	}, 8*time.Second, 200*time.Millisecond)
	seen := map[string]bool{}
	for _, row := range rows {
		key, run, ok := strings.Cut(row, "|")
		require.True(t, ok)
		require.False(t, seen[key])
		require.Contains(t, runs, key)
		require.Equal(t, runs[key], run)
		seen[key] = true
	}
	t.Logf("fenced visibility remaining=%d exact=%v", count, rows)
}

// Follow the actual started children. Parent completion only proves the rename.
func reclaimPublic(t *testing.T, ctx context.Context, cli client.Client, name, id string, expected int, logs, owner string, restart func() string) {
	t.Helper()
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "temporal_worker_eval", os.Getenv("DBNAME"))
	require.Equal(t, "evals-"+uuid.MustParse(name[len("evals-"):]).String(), name)
	svc := cli.WorkflowService()
	info, err := svc.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: name})
	require.NoError(t, err)
	require.Equal(t, id, info.NamespaceInfo.Id)
	if info.NamespaceInfo.State != enums.NAMESPACE_STATE_SOFT_DELETED {
		_, err := cli.OperatorService().SoftDeleteNamespace(ctx, &op.SoftDeleteNamespaceRequest{NamespaceId: id})
		require.NoError(t, err)
	}
	info, err = svc.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Id: id})
	require.NoError(t, err)
	require.Equal(t, enums.NAMESPACE_STATE_SOFT_DELETED, info.NamespaceInfo.State)
	delay := time.Duration(0)
	pair := os.Getenv("RECLAIM_PAIR")
	multi := strings.HasPrefix(pair, "pages-")
	if restart != nil && pair == "" {
		delay = 40 * time.Second
	}
	deleted, err := cli.OperatorService().DeleteNamespace(ctx, &op.DeleteNamespaceRequest{Namespace: name, NamespaceDeleteDelay: durationpb.New(delay)})
	require.NoError(t, err)
	tombstone := deleted.DeletedNamespace
	require.NotEmpty(t, tombstone)
	require.NotEqual(t, name, tombstone)
	system, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: "temporal-system"})
	require.NoError(t, err)
	defer system.Close()
	const parent = "temporal-sys-delete-namespace-workflow"
	const reclaim = "temporal-sys-reclaim-namespace-resources-workflow"
	const pages = "temporal-sys-delete-executions-workflow"
	replacement := ""
	pageRun := ""
	if pair != "" {
		require.Eventually(t, func() bool {
			desc, err := system.DescribeWorkflowExecution(ctx, pages+"/"+tombstone, "")
			if err != nil || len(desc.PendingActivities) != 1 {
				return false
			}
			a := desc.PendingActivities[0]
			var saved struct{ SuccessCount, ErrorCount int }
			pageRun = desc.WorkflowExecutionInfo.Execution.RunId
			if multi {
				return a.Attempt == 1 && a.LastWorkerIdentity == owner && a.HeartbeatDetails == nil &&
					strings.Contains(workerLogs(t, logs), "reclaim-before-heartbeat")
			}
			return a.Attempt == 1 && a.LastWorkerIdentity == owner && a.HeartbeatDetails != nil &&
				converter.GetDefaultDataConverter().FromPayloads(a.HeartbeatDetails, &saved) == nil &&
				saved.SuccessCount == 1 && saved.ErrorCount == 0
		}, 45*time.Second, 100*time.Millisecond)
		require.NotEmpty(t, pageRun)
		if multi {
			t.Logf("page=2 success before heartbeat attempt=1 owner=%s run=%s", owner, pageRun)
		} else {
			t.Logf("durable success=1 errors=0 attempt=1 owner=%s run=%s", owner, pageRun)
		}
		replacement = restart()
	} else if restart != nil {
		require.Eventually(t, func() bool {
			iter := system.GetWorkflowHistory(ctx, reclaim+"/"+tombstone, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for iter.HasNext() {
				e, err := iter.Next()
				if err != nil {
					return false
				}
				if e.GetTimerStartedEventAttributes().GetStartToFireTimeout().AsDuration() == delay {
					return true
				}
			}
			return false
		}, 90*time.Second, time.Second)
		var progress struct{ SuccessCount, ErrorCount int }
		require.NoError(t, system.GetWorkflow(ctx, pages+"/"+tombstone, "").Get(ctx, &progress))
		require.Equal(t, expected, progress.SuccessCount)
		require.Zero(t, progress.ErrorCount)
		row, err := svc.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Id: id})
		require.NoError(t, err)
		require.Equal(t, tombstone, row.NamespaceInfo.Name)
		replacement = restart()
		require.NotEqual(t, owner, replacement)
	}
	var result struct {
		NamespaceDeleted   bool
		DeleteSuccessCount int
		DeleteErrorCount   int
	}
	require.NoError(t, system.GetWorkflow(ctx, reclaim+"/"+tombstone, "").Get(ctx, &result))
	require.True(t, result.NamespaceDeleted)
	credited := expected
	if multi {
		// Pinned Go only carries persisted successes into the next attempt.
		credited--
	}
	require.Equal(t, credited, result.DeleteSuccessCount)
	require.Zero(t, result.DeleteErrorCount)
	for _, req := range []*ws.DescribeNamespaceRequest{{Id: id}, {Namespace: name}, {Namespace: tombstone}} {
		_, err := svc.DescribeNamespace(ctx, req)
		require.ErrorAs(t, err, new(*serviceerror.NamespaceNotFound))
	}
	dir := filepath.Join(os.Getenv("RUNNER_TEMP"), fmt.Sprintf("reclaim-%d%s", expected, pair))
	require.NoError(t, os.Mkdir(dir, 0700))
	execution := &common.WorkflowExecution{WorkflowId: parent + "/" + name}
	seen := map[string]int{}
	remote := 0
	cursors := map[string]bool{}
	var credits []int
	for index, kind := range []string{parent, reclaim, pages} {
		iter := system.GetWorkflowHistory(ctx, execution.WorkflowId, execution.RunId, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		h := &historypb.History{}
		var child *common.WorkflowExecution
		for iter.HasNext() {
			event, err := iter.Next()
			require.NoError(t, err)
			h.Events = append(h.Events, event)
			if multi && kind == pages {
				if a := event.GetActivityTaskScheduledEventAttributes(); a != nil {
					var input struct {
						ListPageSize  int
						NextPageToken []byte
					}
					require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(a.Input, &input))
					require.Equal(t, 6, input.ListPageSize)
					var cursor struct{ RunID string }
					if len(cursors) == 0 {
						require.Empty(t, input.NextPageToken)
					} else {
						require.NoError(t, json.Unmarshal(input.NextPageToken, &cursor))
						require.NotEmpty(t, cursor.RunID)
					}
					require.False(t, cursors[cursor.RunID])
					cursors[cursor.RunID] = true
				}
				if a := event.GetActivityTaskCompletedEventAttributes(); a != nil {
					var page struct{ SuccessCount, ErrorCount int }
					require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(a.Result, &page))
					require.Zero(t, page.ErrorCount)
					credits = append(credits, page.SuccessCount)
				}
			}
			if restart != nil {
				if w := event.GetWorkflowTaskStartedEventAttributes(); w != nil {
					require.Contains(t, []string{owner, replacement}, w.Identity)
					seen[w.Identity]++
				}
				if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
					if multi {
						wantOwner, attempt := replacement, 1
						if kind == pages {
							require.Equal(t, pageRun, execution.RunId)
							switch len(cursors) {
							case 1:
								wantOwner = owner
							case 2:
								attempt = 2
							}
						}
						require.Equal(t, wantOwner, a.Identity)
						require.EqualValues(t, attempt, a.Attempt)
					} else if pair == "" {
						require.Equal(t, owner, a.Identity)
					} else {
						require.Equal(t, replacement, a.Identity)
						if kind == pages {
							require.Equal(t, pageRun, execution.RunId)
							require.EqualValues(t, 2, a.Attempt)
						} else {
							require.EqualValues(t, 1, a.Attempt)
						}
					}
					remote++
				}
			}
			if started := event.GetChildWorkflowExecutionStartedEventAttributes(); started != nil {
				require.Nil(t, child)
				child = started.WorkflowExecution
			}
		}
		require.NotEmpty(t, h.Events)
		first := h.Events[0].GetWorkflowExecutionStartedEventAttributes()
		require.Equal(t, kind, first.GetWorkflowType().GetName())
		require.NotNil(t, h.Events[len(h.Events)-1].GetWorkflowExecutionCompletedEventAttributes())
		if index == 0 {
			execution.RunId = first.OriginalExecutionRunId
		}
		require.NotEmpty(t, execution.RunId)
		for suffix, message := range map[string]proto.Message{"history": h, "execution": execution} {
			data, err := proto.Marshal(message)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("%d-%s.pb", index, suffix)), data, 0600))
		}
		if index < 2 {
			require.NotNil(t, child)
			require.Equal(t, []string{reclaim, pages}[index]+"/"+tombstone, child.WorkflowId)
			require.NotEmpty(t, child.RunId)
			execution = child
		}
	}
	if restart != nil {
		require.Positive(t, seen[owner])
		require.Positive(t, seen[replacement])
		if multi {
			require.Equal(t, 5, remote)
			require.Len(t, cursors, 4)
			require.Equal(t, []int{6, 6, 6, 2}, credits)
			t.Logf("multipage %s retry=2 credits=%v reported=%d errors=0 run=%s owners=%v", pair, credits, credited, pageRun, seen)
			return
		}
		require.Equal(t, 2, remote)
		if pair == "" {
			t.Logf("live Rust reclaim remote=2 owners=%v", seen)
		} else {
			t.Logf("midpage %s attempt=2 count=21 errors=0 run=%s owners=%v", pair, pageRun, seen)
		}
	}
	t.Logf("public reclamation count=%d errors=0 namespace=%s tombstone=%s absent=true", expected, id, tombstone)
}
