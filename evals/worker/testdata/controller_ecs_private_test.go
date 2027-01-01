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

func TestPlannedCutover(t *testing.T) {
	for _, mode := range []string{"clean", "unresolved", "supervisors", "children", "ambiguous-child", "startup", "shutdown", "upgrade-active", "upgrade-released", "upgrade-ambiguous", "upgrade-journal"} {
		t.Run(mode, func(t *testing.T) { privateECS(t, "ecs", "ecs", false, mode) })
	}
}
func TestPrivateECS(t *testing.T) {
	for _, tc := range []struct {
		name, from, to string
		single         bool
	}{
		{"wrapped-go-rust", "go-wrapped", "ecs", true}, {"rust-wrapped-go", "ecs", "go-wrapped", true},
		{"wrapped-go-wrapped-go", "go-wrapped", "go-wrapped", true},
		{"rust-rust", "ecs", "ecs", false}, {"rust-go", "ecs", "go", false},
		{"go-go", "go", "go", false}, {"go-rust", "go", "ecs", false},
		{"single-go-go", "go", "go", true}, {"single-go-rust", "go", "ecs", true},
	} {
		t.Run(tc.name, func(t *testing.T) { privateECS(t, tc.from, tc.to, tc.single, "") })
	}
}
func privateECS(t *testing.T, from, to string, single bool, mode string) {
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
	lock := root + "/dispatch.lock"
	if mode != "" {
		require.NoError(t, os.WriteFile(lock, nil, 0600))
		s.confirmFirst = mode == "children" || mode == "clean" || mode == "supervisors"
	}
	server := httptest.NewServer(s)
	defer server.Close()
	start := func(identity string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, os.Getenv("RUST_PROBE"), "--ignored", "--exact", "deployment::ecs_loopback::private_poll", "--nocapture")
		goPoll := strings.HasPrefix(identity, "go-")
		if goPoll {
			exe, err := os.Executable()
			require.NoError(t, err)
			cmd = exec.CommandContext(ctx, exe, "-test.run=^TestGoECSChild$", "-test.v")
		}
		cmd.Dir = t.TempDir()
		cmd.Env = []string{"ENDPOINT=" + strings.TrimPrefix(server.URL, "http://"), "FRONTEND=" + ts.GetFrontendHostPort(), "PRIVATE_NS=" + ts.GetDefaultNamespace(), "IDENTITY=" + identity}
		if !goPoll || strings.HasPrefix(identity, "go-wrapped-") {
			cmd.Env = append(cmd.Env, "PG_CLAIMS="+addr)
		}
		if !goPoll && mode != "" {
			cmd.Env = append(cmd.Env, "CUTOVER_LOCK="+lock)
		}
		if goPoll && single {
			cmd.Env = append(cmd.Env, "AWS_MAX_ATTEMPTS=1")
		}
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
				require.Contains(t, a.Identity, to+"-replacement")
				if attempt == 2 {
					require.NotNil(t, a.LastFailure.GetTimeoutFailureInfo())
					require.Equal(t, enumspb.TIMEOUT_TYPE_START_TO_CLOSE, a.LastFailure.GetTimeoutFailureInfo().TimeoutType)
				}
				t.Logf("workflow=%s attempt=%d identity=%s blocked=%t prior=%v", run.GetID(), a.Attempt, a.Identity, blocked, a.LastFailure)
			}
		}
		require.Equal(t, 1, starts)
	}
	if mode == "children" || mode == "ambiguous-child" || mode == "startup" || mode == "shutdown" || strings.HasPrefix(mode, "upgrade-") {
		exe, err := os.Executable()
		require.NoError(t, err)
		env := []string{"GO_PROBE=" + exe, "ENDPOINT=" + strings.TrimPrefix(server.URL, "http://"), "FRONTEND=" + ts.GetFrontendHostPort(), "PRIVATE_NS=" + ts.GetDefaultNamespace()}
		work := func(impl, id, target string, size int) {
			to = impl
			run := schedule(id, target, size)
			if mode == "ambiguous-child" || id == "unknown-startup" || id == "unknown-shutdown" || id == "legacy-unknown" {
				require.ErrorContains(t, run.Get(ctx, nil), "unknown outcome")
				return
			}
			check(run, 1, false)
		}
		if mode == "upgrade-journal" {
			journalUpgrade(t, ctx, addr, env, query, work)
		} else if strings.HasPrefix(mode, "upgrade-") {
			upgradeSupervisor(t, ctx, addr, env, query, mode, work)
		} else if mode == "shutdown" {
			shutdownBoundaries(t, ctx, root, addr, env, query, cluster, work)
		} else if mode == "startup" {
			startupBoundaries(t, ctx, addr, env, query, work)
		} else {
			childLifecycle(t, ctx, addr, env, query, mode == "ambiguous-child", work)
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		require.Zero(t, s.reads)
		if mode == "upgrade-active" || mode == "upgrade-released" {
			require.Empty(t, s.writes)
			require.Equal(t, []int{6, 5, 4, 3}, s.independent)
		} else if mode == "shutdown" {
			require.Equal(t, []int{7}, s.writes)
			require.Equal(t, []int{6, 5, 4, 3}, s.independent)
		} else if mode == "startup" {
			require.Equal(t, []int{7}, s.writes)
			require.Equal(t, []int{5, 4, 2}, s.independent)
		} else if mode == "children" {
			require.Equal(t, []int{7, 4, 3}, s.writes)
			require.Equal(t, []int{5, 4, 2, 1}, s.independent)
		} else {
			require.Equal(t, []int{7}, s.writes)
			require.Empty(t, s.independent)
		}
		t.Logf("child lifecycle writes=%v independent=%v", s.writes, s.independent)
		return
	}
	if mode == "clean" || mode == "supervisors" {
		old := start("ecs-replacement")
		check(schedule("confirmed", "example", 7), 1, false)
		require.Equal(t, "0", query("SELECT count(*) FROM eval_ecs_claims"))
		readiness(t, ctx, addr, lock, "busy")
		require.NoError(t, old.Process.Kill())
		require.Error(t, old.Wait())
		if mode == "supervisors" {
			to = "go"
			supervisedHandoff(t, ctx, addr, query, cluster, func(owner *supervisor, size int) {
				owner.expect("check", "ok")
				stock := start("go-replacement")
				defer func() { stock.Process.Kill(); stock.Wait() }()
				if size == 4 {
					check(schedule("subsequent", "example", 4), 1, false)
				} else {
					check(schedule("other", "independent", 2), 1, false)
				}
				owner.expect("check", "ok")
			})
			s.mu.Lock()
			defer s.mu.Unlock()
			require.Equal(t, []int{7, 4}, s.writes)
			require.Equal(t, []int{2}, s.independent)
			require.Zero(t, s.reads)
			t.Logf("serialized writes=%v independent=%v", s.writes, s.independent)
			return
		}
		cluster("stop-cutover")
		readiness(t, ctx, addr, lock, "unavailable")
		cluster("restart-cutover")
		release := readiness(t, ctx, addr, lock, "ready")
		defer release()
		readiness(t, ctx, addr, lock, "busy")
		to = "go"
		stock := start("go-replacement")
		defer func() { stock.Process.Kill(); stock.Wait() }()
		check(schedule("subsequent", "example", 4), 1, false)
		check(schedule("other", "independent", 2), 1, false)
		require.Equal(t, "0", query("SELECT count(*) FROM eval_ecs_claims"))
		s.mu.Lock()
		defer s.mu.Unlock()
		require.Equal(t, []int{7, 4}, s.writes)
		require.Equal(t, []int{2}, s.independent)
		require.Zero(t, s.reads)
		t.Logf("confirmed cutover writes=%v independent=%v", s.writes, s.independent)
		return
	}
	first := start(from + "-first")
	original := schedule("original", "example", 7)
	require.Error(t, first.Wait())
	require.Equal(t, 86, first.ProcessState.ExitCode())
	const state = `SELECT target,owner,operation FROM eval_ecs_claims ORDER BY target`
	before := query(state)
	want := []int{7}
	if from == "go" && !single {
		want = append(want, 7)
	}
	writes, _, _ := s.snapshot()
	require.Equal(t, want, writes)
	t.Logf("attempt one HTTP writes=%v claim=%s", writes, before)
	if from == "ecs" || from == "go-wrapped" {
		require.True(t, strings.HasPrefix(before, "us-east-1/fixture/example|"))
		require.Contains(t, before, `["`+ts.GetDefaultNamespace()+`","original","`+original.GetRunID()+`","resize",7]`)
	} else {
		require.Empty(t, before)
	}
	replacement := start(to + "-replacement")
	defer func() {
		if replacement.ProcessState == nil {
			replacement.Process.Kill()
			replacement.Wait()
		}
	}()
	blocked := from != "go" && to != "go"
	check(original, 2, blocked)
	if !blocked {
		want = append(want, 7)
	}
	writes, _, _ = s.snapshot()
	require.Equal(t, want, writes)
	require.Equal(t, before, query(state))
	t.Logf("through attempt two HTTP writes=%v claim=%s", writes, before)
	check(schedule("other", "independent", 4), 1, false)
	check(schedule("new", "example", 4), 1, blocked)
	if !blocked {
		want = append(want, 4)
		_, current, _ := s.snapshot()
		require.Equal(t, 4, current)
	}
	s.drain()
	_, after, _ := s.snapshot()
	require.Equal(t, 7, after)
	if blocked {
		check(schedule("after-drain", "example", 4), 1, true)
	}
	check(schedule("again", "independent", 2), 1, false)
	if mode == "unresolved" {
		require.NoError(t, replacement.Process.Kill())
		require.Error(t, replacement.Wait())
		readiness(t, ctx, addr, lock, "blocked")
		cluster("stop-cutover")
		readiness(t, ctx, addr, lock, "unavailable")
		cluster("restart-cutover")
		readiness(t, ctx, addr, lock, "blocked")
		admissionTable(query)
		for i := 0; i < 2; i++ {
			probe := newSupervisor(t, ctx, addr)
			probe.expect("acquire", "denied")
			probe.join()
		}
		require.Equal(t, "0", query("SELECT epoch FROM eval_admission WHERE owner IS NULL"))
	}
	require.Equal(t, before, query(state))
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, want, s.writes)
	require.Equal(t, []int{4, 2}, s.independent)
	require.Zero(t, s.reads)
	t.Logf("private Temporal writes=%v independent=%v reads=%d unchanged=%s", s.writes, s.independent, s.reads, before)
}
