package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	taskqueue "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestParentHosts(t *testing.T) {
	kind := os.Getenv("PARENT_HOSTS")
	if kind == "" {
		t.Skip("isolated parent processor comparison")
	}
	require.Contains(t, []string{cluster.Go, cluster.Rust}, kind)
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	require.Equal(t, "5432", os.Getenv("SQL_PORT"))
	require.Equal(t, "temporal_parent_"+kind, os.Getenv("DBNAME"))
	require.Equal(t, "temporal_visibility_parent_"+kind, os.Getenv("VISIBILITY_DBNAME"))
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	dir := os.Getenv("RESULTS")
	cfg := filepath.Join(dir, "placement.yaml")
	require.NoError(t, os.WriteFile(cfg, []byte("worker.perNamespaceWorkerCount:\n  - value: 0\nsystem.enableActivityEagerExecution:\n  - value: false\n"), 0600))
	t.Setenv("DYNAMIC_CONFIG", cfg)
	env, err := serverEnvironment()
	require.NoError(t, err)
	ns := "temporal-system"
	if kind == cluster.Rust {
		ns = "evals-processor-" + uuid.NewString()
		env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns, "TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1")
	}
	bins := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	impl := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": kind}
	c, err := cluster.Start(ctx, cluster.Config{Impl: impl, Env: env, LogDir: dir, Binaries: bins})
	require.NoError(t, err)
	defer c.Kill()
	initial := c.PIDs()
	for role, binary := range impl {
		path, err := verifiedExecutable(initial[role], binary)
		require.NoError(t, err)
		t.Logf("%s pid=%d exe=%s namespace=%s", role, initial[role], path, ns)
	}
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, err)
	defer cli.Close()
	if kind == cluster.Rust {
		_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
		require.NoError(t, err)
	}
	const queue = "temporal-sys-processor-parent-close-policy"
	const a = "temporal-system@127.0.0.1:7239"
	const b = "temporal-system@127.0.0.1:7249"
	pollers := func(want ...string) {
		for _, k := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
			var ids []string
			require.Eventually(t, func() bool {
				r, err := cli.WorkflowService().DescribeTaskQueue(ctx, &ws.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: &taskqueue.TaskQueue{Name: queue}, TaskQueueType: k})
				if err != nil || len(r.Pollers) != len(want) {
					return false
				}
				ids = nil
				for _, p := range r.Pollers {
					ids = append(ids, p.Identity)
				}
				return true
			}, 50*time.Second, 250*time.Millisecond)
			require.ElementsMatch(t, want, ids)
			t.Logf("poll kind=%s owners=%v", k, ids)
		}
	}
	submit := func() client.WorkflowRun {
		run, err := cli.SignalWithStartWorkflow(ctx, uuid.NewString(), "ParentClosePolicyProcessorChannelName", map[string]any{"Executions": []any{}}, client.StartWorkflowOptions{TaskQueue: queue}, "temporal-sys-parent-close-policy-workflow")
		require.NoError(t, err)
		return run
	}
	check := func(run client.WorkflowRun, phase, owner string) {
		if owner != "" {
			require.NoError(t, run.Get(ctx, nil))
		}
		it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		h := &history.History{}
		for it.HasNext() {
			e, err := it.Next()
			require.NoError(t, err)
			require.EqualValues(t, len(h.Events)+1, e.EventId)
			h.Events = append(h.Events, e)
			if x := e.GetWorkflowTaskStartedEventAttributes(); x != nil {
				require.Equal(t, owner, x.Identity)
			}
			if x := e.GetWorkflowTaskCompletedEventAttributes(); x != nil {
				require.Equal(t, owner, x.Identity)
			}
			if x := e.GetActivityTaskStartedEventAttributes(); x != nil {
				require.Equal(t, owner, x.Identity)
				require.EqualValues(t, 1, x.Attempt)
			}
		}
		want := []enums.EventType{enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED}
		if owner != "" {
			want = append(want, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
				enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
				enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)
		}
		require.Len(t, h.Events, len(want))
		for i, e := range h.Events {
			require.Equal(t, want[i], e.EventType)
		}
		raw, err := proto.Marshal(h)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, phase+".pb"), raw, 0600))
		t.Logf("run=%s phase=%s owner=%s events=%d", run.GetRunID(), phase, owner, len(h.Events))
	}
	pollers(a)
	interrupted := os.Getenv("PARENT_INFLIGHT") == "true"
	var recoverActivity func()
	if interrupted {
		recoverActivity = interruptParent(t, ctx, c, cli, ns, dir, queue, a, b)
	} else {
		check(submit(), "first", a)
	}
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
	path, err := verifiedExecutable(cmd.Process.Pid, kind)
	require.NoError(t, err)
	t.Logf("second pid=%d exe=%s", cmd.Process.Pid, path)
	if interrupted {
		recoverActivity()
		require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
		require.NoError(t, cmd.Wait())
		return
	}
	pollers(a, b)
	require.NoError(t, c.StopService("worker"))
	check(submit(), "survivor", b)
	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	require.NoError(t, cmd.Wait())
	pending := submit()
	check(pending, "offline", "")
	require.NoError(t, c.StartService(ctx, "worker"))
	restarted := c.PIDs()
	require.NotEqual(t, initial["worker"], restarted["worker"])
	path, err = verifiedExecutable(restarted["worker"], kind)
	require.NoError(t, err)
	t.Logf("restarted pid=%d exe=%s", restarted["worker"], path)
	for _, role := range []string{"frontend", "history", "matching"} {
		require.Equal(t, initial[role], restarted[role])
	}
	check(pending, "recovered", a)
	require.NoError(t, c.StopService("worker"))
}
