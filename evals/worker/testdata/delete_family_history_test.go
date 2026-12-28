// Overlaid into cmd/evals on a disposable Actions runner only.
package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	history "go.temporal.io/api/history/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	familyNamespace  = "temporal-delete-family-eval"
	familyParent     = "temporal-sys-delete-namespace-workflow"
	familyReclaim    = "temporal-sys-reclaim-namespace-resources-workflow"
	familyExecutions = "temporal-sys-delete-executions-workflow"
	familyTombstone  = "fixture-deleted-abcde"
)

func familyEvents(t *testing.T, ctx context.Context, c client.Client, run client.WorkflowRun) []*history.HistoryEvent {
	t.Helper()
	var events []*history.HistoryEvent
	iter := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		e, err := iter.Next()
		require.NoError(t, err)
		require.NotEqual(t, enums.EVENT_TYPE_WORKFLOW_TASK_FAILED, e.EventType, "task failure %v", e)
		require.NotEqual(t, enums.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT, e.EventType)
		events = append(events, e)
	}
	require.NotEmpty(t, events)
	t.Logf("persisted workflow=%s run=%s events=%d terminal=%s", run.GetID(), run.GetRunID(), len(events), events[len(events)-1].EventType)
	return events
}

func familyChild(t *testing.T, ctx context.Context, c client.Client, parent client.WorkflowRun, events []*history.HistoryEvent, kind string, waited bool) client.WorkflowRun {
	t.Helper()
	var init, started int64
	var child client.WorkflowRun
	var childInput *common.Payloads
	var completed int
	id := kind + "/" + familyTombstone
	for _, e := range events {
		if a := e.GetStartChildWorkflowExecutionInitiatedEventAttributes(); a != nil {
			require.Zero(t, init)
			init = e.EventId
			childInput = a.Input
			require.Equal(t, id, a.WorkflowId)
			require.Equal(t, kind, a.WorkflowType.Name)
			require.Equal(t, "fixture", a.TaskQueue.Name)
			if !waited {
				require.Equal(t, enums.PARENT_CLOSE_POLICY_ABANDON, a.ParentClosePolicy)
			}
			var input map[string]any
			require.NoError(t, json.Unmarshal(a.Input.Payloads[0].Data, &input))
			require.Equal(t, "abcde123", input["NamespaceID"])
			require.Equal(t, familyTombstone, input["Namespace"])
			if waited {
				require.Equal(t, float64(5), input["TotalExecutionsCount"])
			}
		}
		if a := e.GetChildWorkflowExecutionStartedEventAttributes(); a != nil {
			require.Positive(t, init)
			require.Equal(t, init, a.InitiatedEventId)
			require.Zero(t, started)
			started = e.EventId
			require.Equal(t, id, a.WorkflowExecution.WorkflowId)
			require.NotEmpty(t, a.WorkflowExecution.RunId)
			child = c.GetWorkflow(ctx, id, a.WorkflowExecution.RunId)
		}
		if a := e.GetChildWorkflowExecutionCompletedEventAttributes(); a != nil {
			require.Equal(t, init, a.InitiatedEventId)
			require.Equal(t, started, a.StartedEventId)
			require.Equal(t, child.GetRunID(), a.WorkflowExecution.RunId)
			require.Equal(t, id, a.WorkflowExecution.WorkflowId)
			require.Len(t, a.Result.GetPayloads(), 1)
			require.JSONEq(t, `{"SuccessCount":4,"ErrorCount":1}`, string(a.Result.Payloads[0].Data))
			completed++
		}
	}
	require.NotNil(t, child)
	if waited {
		require.Equal(t, 1, completed)
	} else {
		require.Zero(t, completed)
	}
	it := c.GetWorkflowHistory(ctx, child.GetID(), child.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	require.True(t, it.HasNext())
	first, err := it.Next()
	require.NoError(t, err)
	a := first.GetWorkflowExecutionStartedEventAttributes()
	require.True(t, proto.Equal(childInput, a.Input), "child input changed in transit")
	require.Equal(t, kind, a.WorkflowType.Name)
	require.Equal(t, parent.GetID(), a.ParentWorkflowExecution.WorkflowId)
	require.Equal(t, parent.GetRunID(), a.ParentWorkflowExecution.RunId)
	require.Equal(t, init, a.ParentInitiatedEventId)
	return child
}

func familyNoProgress(t *testing.T, f *failure.Failure, nonRetryable bool) {
	t.Helper()
	require.Equal(t, "blocked", f.GetMessage())
	app := f.GetApplicationFailureInfo()
	require.Equal(t, "NoProgress", app.GetType())
	require.Equal(t, nonRetryable, app.NonRetryable)
	require.Len(t, app.Details.GetPayloads(), 1)
	require.JSONEq(t, "1", string(app.Details.Payloads[0].Data))
}

func familyRetry(t *testing.T, ctx context.Context, c client.Client, run client.WorkflowRun) ([]*history.HistoryEvent, client.WorkflowRun) {
	t.Helper()
	// WorkflowRun.Get would follow retries. Inspect the first close during backoff.
	it := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), true, enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
	require.True(t, it.HasNext())
	closeEvent, err := it.Next()
	require.NoError(t, err)
	// Go History's FixFollowEvents can rewrite close-only responses.
	firstRun := familyEvents(t, ctx, c, run)
	last := firstRun[len(firstRun)-1]
	t.Logf("close-only=%s persisted=%s", closeEvent.EventType, last.EventType)
	failed := last.GetWorkflowExecutionFailedEventAttributes()
	require.NotNil(t, failed, "unexpected close %v", last)
	require.Equal(t, enums.RETRY_STATE_IN_PROGRESS, failed.RetryState)
	familyNoProgress(t, failed.Failure, false)
	require.NotEmpty(t, failed.NewExecutionRunId)
	require.NotEqual(t, run.GetRunID(), failed.NewExecutionRunId)
	next := c.GetWorkflow(ctx, run.GetID(), failed.NewExecutionRunId)
	events := familyEvents(t, ctx, c, next)
	require.Len(t, events, 1)
	start := events[0].GetWorkflowExecutionStartedEventAttributes()
	require.NotNil(t, start)
	require.EqualValues(t, 2, start.Attempt)
	require.Equal(t, run.GetRunID(), start.ContinuedExecutionRunId)
	require.Equal(t, run.GetRunID(), start.FirstExecutionRunId)
	require.Equal(t, time.Minute, start.FirstWorkflowTaskBackoff.AsDuration())
	return firstRun, next
}

func familyActivity(t *testing.T, events []*history.HistoryEvent, name string, blocked bool, identity string) {
	t.Helper()
	var scheduled, started, finished int64
	var tasks int
	var locals []string
	for _, e := range events {
		if a := e.GetWorkflowTaskStartedEventAttributes(); a != nil {
			require.Equal(t, identity, a.Identity)
			tasks++
		}
		if m := e.GetMarkerRecordedEventAttributes(); m.GetMarkerName() == "LocalActivity" {
			data := m.Details["data"].GetPayloads()
			require.Len(t, data, 1)
			var marker struct{ ActivityType string }
			require.NoError(t, json.Unmarshal(data[0].Data, &marker))
			if marker.ActivityType == "DeleteNamespaceActivity" {
				require.False(t, blocked)
				require.Positive(t, finished, "cleanup before visibility completion")
			}
			locals = append(locals, marker.ActivityType)
		}
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
			require.Zero(t, scheduled)
			require.Equal(t, name, a.ActivityType.Name)
			require.Equal(t, "temporal-sys-delete-namespace-activity-tq", a.TaskQueue.Name)
			if name == "EnsureNoExecutionsAdvVisibilityActivity" {
				require.Len(t, a.Input.GetPayloads(), 3)
				require.JSONEq(t, `"abcde123"`, string(a.Input.Payloads[0].Data))
				require.JSONEq(t, `"fixture-deleted-abcde"`, string(a.Input.Payloads[1].Data))
				require.JSONEq(t, "1", string(a.Input.Payloads[2].Data))
			}
			scheduled = e.EventId
		}
		if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
			require.Zero(t, started)
			require.Equal(t, scheduled, a.ScheduledEventId)
			require.EqualValues(t, 1, a.Attempt)
			require.Equal(t, identity, a.Identity)
			started = e.EventId
		}
		if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
			require.False(t, blocked)
			require.Zero(t, finished)
			require.Equal(t, scheduled, a.ScheduledEventId)
			require.Equal(t, started, a.StartedEventId)
			if name == "DeleteExecutionsActivity" {
				require.Len(t, a.Result.GetPayloads(), 1)
				require.JSONEq(t, `{"SuccessCount":4,"ErrorCount":1}`, string(a.Result.Payloads[0].Data))
			}
			finished = e.EventId
		}
		if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
			require.True(t, blocked)
			require.Zero(t, finished)
			require.Equal(t, scheduled, a.ScheduledEventId)
			require.Equal(t, started, a.StartedEventId)
			require.Equal(t, enums.RETRY_STATE_NON_RETRYABLE_FAILURE, a.RetryState)
			familyNoProgress(t, a.Failure, true)
			finished = e.EventId
		}
	}
	require.Positive(t, tasks)
	require.Positive(t, scheduled)
	require.Greater(t, started, scheduled)
	require.Greater(t, finished, started)
	if blocked {
		require.Equal(t, []string{"GetNamespaceCacheRefreshInterval", "CountExecutionsAdvVisibilityActivity"}, locals)
		require.Equal(t, enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED, events[len(events)-1].EventType)
		t.Log("verified retryable NoProgress without cleanup")
	} else if name == "EnsureNoExecutionsAdvVisibilityActivity" {
		require.Equal(t, []string{"GetNamespaceCacheRefreshInterval", "CountExecutionsAdvVisibilityActivity", "DeleteNamespaceActivity"}, locals)
		require.Equal(t, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, events[len(events)-1].EventType)
	}
}

func familySuccess(t *testing.T, ctx context.Context, c client.Client, run client.WorkflowRun) []*history.HistoryEvent {
	t.Helper()
	var outcome map[string]any
	require.NoError(t, run.Get(ctx, &outcome))
	require.Equal(t, map[string]any{"DeleteSuccessCount": float64(4), "DeleteErrorCount": float64(1), "NamespaceDeleted": true}, outcome)
	return familyEvents(t, ctx, c, run)
}

func TestGuardedFamilyGoHistory(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "temporal_delete_family_eval", os.Getenv("DBNAME"))
	require.Equal(t, "temporal_delete_family_eval_visibility", os.Getenv("VISIBILITY_DBNAME"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	env, err := serverEnvironment()
	require.NoError(t, err)
	original := cluster.Services
	cluster.Services = []string{"matching", "history", "frontend"}
	defer func() { cluster.Services = original }()
	impl := map[string]string{"matching": cluster.Go, "history": cluster.Go, "frontend": cluster.Go}
	c, err := cluster.Start(ctx, cluster.Config{Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER")}, Impl: impl, Env: env, LogDir: t.TempDir()})
	require.NoError(t, err)
	defer c.Kill()
	require.Len(t, c.PIDs(), 3)
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: familyNamespace})
	require.NoError(t, err)
	defer cli.Close()
	nonce := uuid.NewString()
	_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: familyNamespace, Description: nonce, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	var nsID string
	require.Eventually(t, func() bool {
		ns, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: familyNamespace})
		if err != nil || ns.GetNamespaceInfo().GetDescription() != nonce {
			return false
		}
		nsID = ns.NamespaceInfo.Id
		_, err = cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: familyNamespace})
		return err == nil
	}, 45*time.Second, time.Second)
	blocked := os.Getenv("FAMILY_BLOCKED") == "1"
	replace := os.Getenv("FAMILY_REPLACE") == "1"
	if replace {
		require.True(t, blocked)
	}
	launch := func(identity string) func() {
		dir := t.TempDir()
		stop := filepath.Join(dir, "done")
		worker := exec.CommandContext(ctx, os.Getenv("FAMILY_BINARY"), "--ignored", "--exact", "delete_namespace::guarded::service::go_history::disposable_go_history", "--nocapture")
		worker.Env = append(os.Environ(), "FAMILY_NAMESPACE_ID="+nsID, "FAMILY_NONCE="+nonce, "FAMILY_STOP="+stop, "FAMILY_IDENTITY="+identity)
		worker.Stdout = os.Stdout
		worker.Stderr = os.Stderr
		require.NoError(t, worker.Start())
		t.Cleanup(func() {
			if worker.ProcessState == nil {
				_ = worker.Process.Kill()
				_ = worker.Wait()
			}
		})
		if identity == "family-replacement" {
			require.Eventually(t, func() bool {
				id, err := os.ReadFile(filepath.Join(dir, "done.ready"))
				return err == nil && string(id) == nsID
			}, 20*time.Second, 100*time.Millisecond)
		}
		t.Logf("started %s pid=%d", identity, worker.Process.Pid)
		return func() {
			require.NoError(t, os.WriteFile(stop, nil, 0600))
			require.NoError(t, worker.Wait())
			t.Logf("stopped %s pid=%d", identity, worker.Process.Pid)
		}
	}
	identity := "family-eval"
	stopWorker := launch(identity)
	start := func(id, name string) client.WorkflowRun {
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "fixture", WorkflowExecutionTimeout: 90 * time.Second}, familyParent, map[string]string{"Namespace": name})
		require.NoError(t, err)
		return run
	}
	rejected := start("guard-reject", "other")
	var app *temporal.ApplicationError
	require.ErrorAs(t, rejected.Get(ctx, nil), &app)
	require.Equal(t, "InvalidArgument", app.Type())
	for _, e := range familyEvents(t, ctx, cli, rejected) {
		require.Nil(t, e.GetMarkerRecordedEventAttributes())
		require.Nil(t, e.GetActivityTaskScheduledEventAttributes())
		require.Nil(t, e.GetStartChildWorkflowExecutionInitiatedEventAttributes())
	}
	parent := start("guard-parent", "fixture")
	var parentResult map[string]string
	require.NoError(t, parent.Get(ctx, &parentResult))
	require.Equal(t, map[string]string{"DeletedNamespaceID": "abcde123", "DeletedNamespace": familyTombstone}, parentResult)
	reclaim := familyChild(t, ctx, cli, parent, familyEvents(t, ctx, cli, parent), familyReclaim, false)
	var events []*history.HistoryEvent
	var retry client.WorkflowRun
	if blocked {
		events, retry = familyRetry(t, ctx, cli, reclaim)
	} else {
		events = familySuccess(t, ctx, cli, reclaim)
	}
	familyActivity(t, events, "EnsureNoExecutionsAdvVisibilityActivity", blocked, identity)
	executions := familyChild(t, ctx, cli, reclaim, events, familyExecutions, true)
	var counts map[string]int
	require.NoError(t, executions.Get(ctx, &counts))
	require.Equal(t, map[string]int{"SuccessCount": 4, "ErrorCount": 1}, counts)
	familyActivity(t, familyEvents(t, ctx, cli, executions), "DeleteExecutionsActivity", false, identity)
	if replace {
		stopWorker()
		identity = "family-replacement"
		stopWorker = launch(identity)
		require.Len(t, familyEvents(t, ctx, cli, retry), 1)
		t.Log("replacement started during backoff")
	}
	if blocked {
		recovered := familySuccess(t, ctx, cli, retry)
		require.Greater(t, len(recovered), 1)
		require.Equal(t, enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, recovered[1].EventType)
		elapsed := recovered[1].EventTime.AsTime().Sub(recovered[0].EventTime.AsTime())
		require.GreaterOrEqual(t, elapsed, time.Minute)
		familyActivity(t, recovered, "EnsureNoExecutionsAdvVisibilityActivity", false, identity)
		second := familyChild(t, ctx, cli, retry, recovered, familyExecutions, true)
		require.NotEqual(t, executions.GetRunID(), second.GetRunID())
		familyActivity(t, familyEvents(t, ctx, cli, second), "DeleteExecutionsActivity", false, identity)
		t.Logf("verified attempt 2 recovery after %s with one mock cleanup", elapsed)
	}
	stopWorker()
	ns, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: familyNamespace})
	require.NoError(t, err)
	require.Equal(t, nsID, ns.NamespaceInfo.Id)
	require.Equal(t, enums.NAMESPACE_STATE_REGISTERED, ns.NamespaceInfo.State)
	t.Logf("verified Go History parent and both child links, mock counts=%v eval namespace still registered", counts)
}
