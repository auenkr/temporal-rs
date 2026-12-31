package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"go.temporal.io/server/common/sdk"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/stretchr/testify/require"
	e "go.temporal.io/api/enums/v1"
	h "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/log"
	"google.golang.org/protobuf/proto"
)

func liveLaunchKey(ns, id, run, aid string) string {
	raw, err := json.Marshal([]string{ns, id, run, aid})
	if err != nil {
		panic(err)
	}
	return fmt.Sprintf("%x", raw)
}

func liveLaunch(ctx workflow.Context) ([]string, error) {
	var results []string
	for _, id := range []string{"a", "b"} {
		opts := workflow.ActivityOptions{ActivityID: id, TaskQueue: "eval-cleanup-controller", StartToCloseTimeout: 15 * time.Second, RetryPolicy: &temporal.RetryPolicy{InitialInterval: 12 * time.Second, MaximumAttempts: 2}}
		var result string
		if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), "EvalLaunch").Get(ctx, &result); err != nil {
			return nil, err
		}
		results = append(results, result)
	}
	return results, nil
}

func checkLiveLaunch(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, ns string, p *launchProvider) {
	root := p.root
	first := launchRun(t, ctx, c, servers, ns, p, false, false)
	second := launchRun(t, ctx, c, servers, ns, p, true, false)
	require.NotEqual(t, first, second)
	require.NoError(t, os.WriteFile(root+".crash", nil, 0600))
	third := launchRun(t, ctx, c, servers, ns, p, true, true)
	require.NotContains(t, []string{first, second}, third)
	trace, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), "provider-effects.tsv"))
	require.NoError(t, err)
	require.Equal(t, 12, strings.Count(string(trace), "\n"))
	want := fmt.Sprintf("%s\ta\trust\tcommitted\n%s\ta\tgo\tduplicate\n%s\tb\tgo\tcommitted\n%s\tb\trust\tduplicate\n", third, third, third, third)
	require.True(t, strings.HasSuffix(string(trace), want), string(trace))
}

func launchRun(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, ns string, p *launchProvider, rustDriver, crash bool) string {
	root := p.root
	queue := "eval-launch-driver"
	file := "launch"
	count := 2
	options := workflow.RegisterOptions{Name: "EvalLaunchDriver"}
	if rustDriver {
		queue = "eval-cleanup-controller"
		file = "launch-rust"
		count = 4
		if crash {
			file = "launch-crash"
			count = 6
		}
	} else {
		driver := worker.New(c, "eval-launch-driver", worker.Options{LocalActivityWorkerOnly: true})
		driver.RegisterWorkflowWithOptions(liveLaunch, options)
		require.NoError(t, driver.Start())
		defer driver.Stop()
	}
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "eval-launch", TaskQueue: queue, WorkflowIDReusePolicy: e.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, WorkflowExecutionTimeout: 2 * time.Minute}, "EvalLaunchDriver")
	require.NoError(t, err)
	wait := func(id, owner string) string {
		key := liveLaunchKey(ns, run.GetID(), run.GetRunID(), id)
		require.Eventually(t, func() bool {
			d, err := c.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
			if err != nil || len(d.PendingActivities) != 1 {
				return false
			}
			a := d.PendingActivities[0]
			if crash {
				ready, err := os.ReadFile(root + "." + owner + "-ready")
				return err == nil && string(ready) == key && a.ActivityId == id && a.Attempt == 1 && a.State == e.PENDING_ACTIVITY_STATE_STARTED
			}
			return a.ActivityId == id && a.Attempt == 2 && a.GetLastFailure().GetMessage() == owner+":"+key
		}, 65*time.Second, 100*time.Millisecond, "missing committed first attempt for "+id)
		return key
	}
	a := wait("a", "rust")
	old := servers.PIDs()["worker"]
	var b string
	if crash {
		require.NoError(t, servers.CrashService("worker"))
		p.fresh(t)
		cmd := exec.CommandContext(ctx, launchExecutable(t), "-test.run=^TestLaunchReplacement$", "-test.v")
		cmd.Env = append(append(os.Environ(), p.env["worker"]...), "LAUNCH_REPLACEMENT_NS="+ns)
		cmd.Dir = p.scratch
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		require.NoError(t, cmd.Start())
		func() {
			defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
			b = wait("b", "go")
		}()
		require.Equal(t, -1, cmd.ProcessState.ExitCode())
		t.Logf("crashed after synced effects rust=%d go=%d before completion", old, cmd.Process.Pid)
	} else {
		require.NoError(t, servers.StopService("worker"))
		replacement := launchReplacement(c, p.endpoint, rustDriver)
		require.NoError(t, replacement.Start())
		func() { defer replacement.Stop(); b = wait("b", "go") }()
	}
	require.NotEqual(t, a, b)
	p.fresh(t)
	require.NoError(t, servers.StartService(ctx, "worker"))
	pid := servers.PIDs()["worker"]
	require.NotEqual(t, old, pid)
	var results []string
	require.NoError(t, run.Get(ctx, &results))
	require.Equal(t, []string{"go:" + a, "rust:" + b}, results)
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, entries, count)
	hist := &h.History{}
	it := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var owners, workflowOwners []string
	for it.HasNext() {
		ev, err := it.Next()
		require.NoError(t, err)
		hist.Events = append(hist.Events, ev)
		require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
		if w := ev.GetWorkflowTaskStartedEventAttributes(); w != nil {
			workflowOwners = append(workflowOwners, w.Identity)
		}
		if start := ev.GetActivityTaskStartedEventAttributes(); start != nil {
			require.EqualValues(t, 2, start.Attempt)
			if crash {
				require.Equal(t, e.TIMEOUT_TYPE_START_TO_CLOSE, start.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType())
			} else {
				require.Equal(t, []string{"rust:" + a, "go:" + b}[len(owners)], start.GetLastFailure().GetMessage())
			}
			owners = append(owners, start.Identity)
		}
	}
	require.Equal(t, []string{"go-launch", fmt.Sprintf("temporal-system@rust-worker-%d@%s-controller", pid, ns)}, owners)
	if rustDriver {
		identity := func(pid int) string { return fmt.Sprintf("temporal-system@rust-worker-%d@%s-controller", pid, ns) }
		require.Equal(t, []string{identity(old), "go-launch", identity(pid)}, workflowOwners)
	}
	require.NotNil(t, hist.Events[len(hist.Events)-1].GetWorkflowExecutionCompletedEventAttributes())
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), file+".run"), []byte(run.GetRunID()), 0600))
	data, err := proto.Marshal(hist)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), file+".pb"), data, 0600))
	replay := worker.NewWorkflowReplayer()
	replay.RegisterWorkflowWithOptions(liveLaunch, options)
	require.NoError(t, replay.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
	t.Logf("launch takeover rust=%d go=go-launch rust=%d attempts=4 effects=2 replay=passed", old, pid)
	t.Logf("driver=%s workflow owners=%v run=%s", file, workflowOwners, run.GetRunID())
	return run.GetRunID()
}

func launchReplacement(c client.Client, endpoint string, rustDriver bool) worker.Worker {
	options := workflow.RegisterOptions{Name: "EvalLaunchDriver"}
	replacement := worker.New(c, "eval-cleanup-controller", worker.Options{Identity: "go-launch", DisableWorkflowWorker: !rustDriver})
	if rustDriver {
		replacement.RegisterWorkflowWithOptions(liveLaunch, options)
	}
	replacement.RegisterActivityWithOptions(func(ctx context.Context) (string, error) {
		info := activity.GetInfo(ctx)
		key := liveLaunchKey(info.WorkflowNamespace, info.WorkflowExecution.ID, info.WorkflowExecution.RunID, info.ActivityID)
		conn, err := net.DialTimeout("tcp4", endpoint, 3*time.Second)
		if err != nil {
			return "", err
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err = fmt.Fprintln(conn, "go", key); err != nil {
			return "", err
		}
		reply, err := bufio.NewReader(conn).ReadString('\n')
		if err != nil {
			return "", err
		}
		if info.Attempt == 1 && reply == "committed\n" {
			if _, err = fmt.Fprintln(conn, "received"); err != nil {
				return "", err
			}
			<-ctx.Done()
			return "", ctx.Err()
		}
		if info.Attempt == 1 && reply == "created\n" {
			return "", temporal.NewApplicationError("go:"+key, "LostCompletion")
		}
		if info.Attempt == 2 && reply == "duplicate\n" {
			return "go:" + key, nil
		}
		return "", fmt.Errorf("unexpected attempt %d or effect %q", info.Attempt, reply)
	}, activity.RegisterOptions{Name: "EvalLaunch"})

	return replacement
}

// The parent kills this separate process while its activity cannot acknowledge.
func TestLaunchReplacement(t *testing.T) {
	ns := os.Getenv("LAUNCH_REPLACEMENT_NS")
	if ns == "" {
		t.Skip("only started by the live takeover fixture")
	}
	c, err := client.DialContext(t.Context(), client.Options{DataConverter: sdk.PreferProtoDataConverter, HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, err)
	defer c.Close()
	w := launchReplacement(c, os.Getenv("LAUNCH_ENDPOINT"), true)
	require.NoError(t, w.Start())
	defer w.Stop()
	<-t.Context().Done()
}

func launchExecutable(t *testing.T) string {
	path, err := os.Executable()
	require.NoError(t, err)
	return path
}
