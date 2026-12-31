package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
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

func checkLiveLaunch(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, ns string) {
	root := filepath.Join(os.Getenv("RESULTS"), "launch-effects")
	require.NoError(t, os.Mkdir(root, 0700))
	driver := worker.New(c, "eval-launch-driver", worker.Options{LocalActivityWorkerOnly: true})
	options := workflow.RegisterOptions{Name: "EvalLaunchDriver"}
	driver.RegisterWorkflowWithOptions(liveLaunch, options)
	require.NoError(t, driver.Start())
	defer driver.Stop()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "eval-launch", TaskQueue: "eval-launch-driver", WorkflowExecutionTimeout: 2 * time.Minute}, "EvalLaunchDriver")
	require.NoError(t, err)
	wait := func(id, owner string) string {
		key := liveLaunchKey(ns, run.GetID(), run.GetRunID(), id)
		require.Eventually(t, func() bool {
			d, err := c.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
			if err != nil || len(d.PendingActivities) != 1 {
				return false
			}
			a := d.PendingActivities[0]
			return a.ActivityId == id && a.Attempt == 2 && a.GetLastFailure().GetMessage() == owner+":"+key
		}, 30*time.Second, 100*time.Millisecond, "missing committed first attempt for "+id)
		return key
	}
	a := wait("a", "rust")
	old := servers.PIDs()["worker"]
	require.NoError(t, servers.StopService("worker"))
	replacement := worker.New(c, "eval-cleanup-controller", worker.Options{Identity: "go-launch", DisableWorkflowWorker: true})
	replacement.RegisterActivityWithOptions(func(ctx context.Context) (string, error) {
		info := activity.GetInfo(ctx)
		key := liveLaunchKey(info.WorkflowNamespace, info.WorkflowExecution.ID, info.WorkflowExecution.RunID, info.ActivityID)
		f, err := os.OpenFile(filepath.Join(root, key), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err == nil {
			f.Close()
		}
		if info.Attempt == 1 && err == nil {
			return "", temporal.NewApplicationError("go:"+key, "LostCompletion")
		}
		if info.Attempt == 2 && os.IsExist(err) {
			return "go:" + key, nil
		}
		return "", fmt.Errorf("unexpected attempt %d or effect %v", info.Attempt, err)
	}, activity.RegisterOptions{Name: "EvalLaunch"})
	require.NoError(t, replacement.Start())
	var b string
	func() { defer replacement.Stop(); b = wait("b", "go") }()
	require.NotEqual(t, a, b)
	require.NoError(t, servers.StartService(ctx, "worker"))
	pid := servers.PIDs()["worker"]
	require.NotEqual(t, old, pid)
	var results []string
	require.NoError(t, run.Get(ctx, &results))
	require.Equal(t, []string{"go:" + a, "rust:" + b}, results)
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	hist := &h.History{}
	it := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var owners []string
	for it.HasNext() {
		ev, err := it.Next()
		require.NoError(t, err)
		hist.Events = append(hist.Events, ev)
		require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
		if start := ev.GetActivityTaskStartedEventAttributes(); start != nil {
			require.EqualValues(t, 2, start.Attempt)
			require.Equal(t, []string{"rust:" + a, "go:" + b}[len(owners)], start.GetLastFailure().GetMessage())
			owners = append(owners, start.Identity)
		}
	}
	require.Equal(t, []string{"go-launch", fmt.Sprintf("temporal-system@rust-worker-%d@%s-controller", pid, ns)}, owners)
	data, err := proto.Marshal(hist)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "launch.pb"), data, 0600))
	replay := worker.NewWorkflowReplayer()
	replay.RegisterWorkflowWithOptions(liveLaunch, options)
	require.NoError(t, replay.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
	t.Logf("launch takeover rust=%d go=go-launch rust=%d attempts=4 effects=2 replay=passed", old, pid)
}
