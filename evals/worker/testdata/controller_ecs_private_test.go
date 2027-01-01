package ecsprobe

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/temporaltest"
)

func EvalECS(ctx workflow.Context, service string, size int) error {
	config, err := json.Marshal(map[string]string{"cluster": "fixture", "service": service, "region": "us-east-1"})
	if err != nil {
		return err
	}
	req := map[string]any{"deployment_name": "demo", "updated_size": size, "compute_config": map[string]any{"provider_type": "aws-ecs", "config": map[string]any{"metadata": map[string][]byte{"encoding": []byte("json/plain")}, "data": config}}}
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{ActivityID: "resize", TaskQueue: "eval-ecs", StartToCloseTimeout: 8 * time.Second, ScheduleToCloseTimeout: 45 * time.Second, RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Second, MaximumAttempts: 2}})
	return workflow.ExecuteActivity(ctx, "UpdateWorkerSetSize", req).Get(ctx, nil)
}

func TestPrivateECS(t *testing.T) {
	ts := temporaltest.NewServer(temporaltest.WithT(t))
	c := ts.GetDefaultClient()
	ts.NewWorker("ecs-driver", func(r worker.Registry) { r.RegisterWorkflow(EvalECS) })
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
	defer cancel()
	root := t.TempDir()
	t.Setenv("RESIZE_PG_ROOT", root)
	cluster := func(action string) {
		out, err := exec.CommandContext(t.Context(), "bash", os.Getenv("CLAIM_SCRIPT"), action).CombinedOutput()
		require.NoError(t, err, "%s", out)
	}
	defer cluster("cleanup")
	cluster("init")
	query := func(sql string) string {
		out, err := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", root+"/s0", "-U", "postgres", "-d", "postgres", "-c", sql).CombinedOutput()
		require.NoError(t, err, "%s", out)
		return strings.TrimSpace(string(out))
	}
	query(`CREATE TABLE eval_ecs_claims(target text PRIMARY KEY, owner text NOT NULL, operation text NOT NULL)`)
	addr, _, closeBridge := claimBridge(t, root, 0, false)
	defer closeBridge()
	s := &service{t: t, delay: true, desired: 7}
	server := httptest.NewServer(s)
	defer server.Close()
	start := func(identity string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, os.Getenv("RUST_PROBE"), "--ignored", "--exact", "deployment::ecs_loopback::private_poll", "--nocapture")
		cmd.Dir = t.TempDir()
		cmd.Env = []string{"PG_CLAIMS=" + addr, "ENDPOINT=" + strings.TrimPrefix(server.URL, "http://"), "FRONTEND=" + ts.GetFrontendHostPort(), "PRIVATE_NS=" + ts.GetDefaultNamespace(), "IDENTITY=" + identity}
		var log bytes.Buffer
		cmd.Stdout = &log
		cmd.Stderr = &log
		require.NoError(t, cmd.Start())
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				cmd.Process.Kill()
				cmd.Wait()
			}
			t.Logf("%s pid=%d %s", identity, cmd.Process.Pid, log.String())
		})
		return cmd
	}
	schedule := func(id, target string, size int) client.WorkflowRun {
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "ecs-driver"}, EvalECS, target, size)
		require.NoError(t, err)
		return run
	}
	check := func(run client.WorkflowRun, attempt int32, blocked bool) {
		err := run.Get(ctx, nil)
		if blocked {
			require.ErrorContains(t, err, "dispatch blocked")
		} else {
			require.NoError(t, err)
		}
		it := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		starts := 0
		for it.HasNext() {
			e, err := it.Next()
			require.NoError(t, err)
			if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
				starts++
				require.Equal(t, attempt, a.Attempt)
				require.Contains(t, a.Identity, "replacement")
				if attempt == 2 {
					require.NotNil(t, a.LastFailure.GetTimeoutFailureInfo())
					require.Equal(t, enumspb.TIMEOUT_TYPE_START_TO_CLOSE, a.LastFailure.GetTimeoutFailureInfo().TimeoutType)
				}
				t.Logf("workflow=%s attempt=%d identity=%s blocked=%t prior=%v", run.GetID(), a.Attempt, a.Identity, blocked, a.LastFailure)
			}
		}
		require.Equal(t, 1, starts)
	}
	first := start("ecs-first")
	original := schedule("original", "example", 7)
	require.Error(t, first.Wait())
	require.Equal(t, 86, first.ProcessState.ExitCode())
	const state = `SELECT target,owner,operation FROM eval_ecs_claims ORDER BY target`
	before := query(state)
	require.Contains(t, before, `["`+ts.GetDefaultNamespace()+`","original","`+original.GetRunID()+`","resize",7]`)
	replacement := start("ecs-replacement")
	defer func() { replacement.Process.Kill(); replacement.Wait() }()
	check(original, 2, true)
	check(schedule("other", "independent", 4), 1, false)
	s.drain()
	check(schedule("new", "example", 4), 1, true)
	check(schedule("again", "independent", 2), 1, false)
	require.Equal(t, before, query(state))
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, []int{7}, s.writes)
	require.Equal(t, []int{4, 2}, s.independent)
	require.Zero(t, s.reads)
	t.Logf("private Temporal writes=%v independent=%v reads=%d unchanged=%s", s.writes, s.independent, s.reads, before)
}
