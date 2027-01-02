package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	batchpb "go.temporal.io/api/batch/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	tickEvery  = 5 * time.Second
	tickPrefix = "tick-"
)

func startupTick(workflow.Context) error { return nil }

// workerRefusals starts Rust Workers that are not verified on Cassandra.
func (r *cassandraCombined) workerRefusals() {
	r.t.Helper()
	const other = "not verified in the Rust server: Cassandra with parts of the Worker"
	for _, test := range []struct{ name, binary, variable, reason string }{
		{"ordinary", os.Getenv("RUST_SERVER"), "", "not implemented in the Rust server: worker"},
		{"global", os.Getenv("RUST_WORKER"), "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE=other", other},
		{"replication", os.Getenv("RUST_WORKER"), "TEMPORAL_WORKER_NAMESPACE_REPLICATION=true", other},
	} {
		var variables []string
		if test.variable != "" {
			variables = append(variables, test.variable)
		}
		r.refused(test.name, test.binary, test.reason, variables...)
	}
}

// refused starts a Worker with more variables, which must exit for a reason.
func (r *cassandraCombined) refused(name, binary, reason string, variables ...string) {
	r.t.Helper()
	env := r.c.env
	defer func() { r.c.env = env }()
	r.c.env = append(slices.Clone(env), variables...)
	attempt, cancel := context.WithTimeout(r.ctx, time.Minute)
	defer cancel()
	label := "refused-" + name
	server, err := r.c.launch(attempt, binary, label, "worker")
	require.NoError(r.t, err)
	err = server.Wait()
	require.NoError(r.t, attempt.Err(), "%s kept running", name)
	require.Error(r.t, err, name)
	log, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), "namespace-logs", r.c.name+"-"+label+".log"))
	require.NoError(r.t, err)
	require.Contains(r.t, string(log), reason, name)
}

// startedBy returns who started the tasks of the latest run of a workflow.
func startedBy(ctx context.Context, sdk client.Client, id string) (found []string, err error) {
	iter := sdk.GetWorkflowHistory(ctx, id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			return nil, err
		}
		if a := event.GetWorkflowTaskStartedEventAttributes(); a != nil {
			found = append(found, a.Identity)
		}
		if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
			found = append(found, a.Identity)
		}
	}
	return found, nil
}

// Workers follow one another on Cassandra. Batch operations that were started
// while there was none are finished by the next one, and a schedule goes on
// without losing or repeating an action.
func TestCassandraWorker(t *testing.T) {
	roles, owners := os.Getenv("ROLES"), strings.Fields(os.Getenv("WORKERS"))
	if os.Getenv("GITHUB_ACTIONS") != "true" || roles == "" {
		t.Skip("requires disposable Actions services")
	}
	require.Len(t, owners, 3)
	// The context of the test ends before its servers are stopped.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	t.Cleanup(cancel)
	r := startCombined(t, ctx)
	const ns = "startup"
	r.c.env = append(r.c.env, "TEMPORAL_WORKER_BATCH_NAMESPACE="+ns)
	r.deploy(roles + "-combined")
	r.workerRefusals()

	sdk, err := client.NewLazyClient(client.Options{HostPort: r.c.address, Namespace: ns})
	require.NoError(t, err)
	defer sdk.Close()
	w := worker.New(sdk, "ticks", worker.Options{})
	w.RegisterWorkflow(startupTick)
	require.NoError(t, awaitRestore(ctx, "SDK worker started", func(context.Context) error { return w.Start() }))
	defer w.Stop()

	target := func(id string) client.WorkflowRun {
		t.Helper()
		run, err := sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "no-pollers"}, "target")
		require.NoError(t, err)
		require.NoError(t, awaitRestore(ctx, id+" listed", func(ctx context.Context) error {
			count, err := sdk.CountWorkflow(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: ns, Query: fmt.Sprintf("WorkflowId = '%s'", id)})
			if err == nil && count.Count != 1 {
				err = fmt.Errorf("visibility has %d", count.Count)
			}
			return err
		}))
		return run
	}
	batch := func(request *wf.StartBatchOperationRequest, id string) string {
		t.Helper()
		request.Namespace, request.JobId, request.Reason = ns, uuid.NewString(), "cassandra"
		request.VisibilityQuery = fmt.Sprintf("WorkflowId = '%s'", id)
		_, err := sdk.WorkflowService().StartBatchOperation(ctx, request)
		require.NoError(t, err)
		return request.JobId
	}
	signalled := target("signalled")
	signals := func() (found []string) {
		t.Helper()
		iter := sdk.GetWorkflowHistory(ctx, signalled.GetID(), signalled.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for iter.HasNext() {
			event, err := iter.Next()
			require.NoError(t, err)
			if a := event.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
				found = append(found, a.SignalName)
			}
		}
		return found
	}

	schedule, err := sdk.ScheduleClient().Create(ctx, client.ScheduleOptions{ID: "ticks",
		Spec:    client.ScheduleSpec{Intervals: []client.ScheduleIntervalSpec{{Every: tickEvery}}},
		Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
		Action:  &client.ScheduleWorkflowAction{ID: strings.TrimSuffix(tickPrefix, "-"), Workflow: startupTick, TaskQueue: "ticks"}})
	require.NoError(t, err)
	const scheduler = "temporal-sys-scheduler:ticks"
	info, err := sdk.DescribeWorkflowExecution(ctx, scheduler, "")
	require.NoError(t, err, "the schedule is not a workflow of the Worker")
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, info.GetWorkflowExecutionInfo().GetStatus())

	host, err := os.Hostname()
	require.NoError(t, err)
	row := fmt.Sprintf("| %s | %s |", roles, strings.Join(owners, ", "))
	var want []string
	actions := 0
	for phase, owner := range owners {
		doomed := target(fmt.Sprintf("doomed-%d", phase))
		want = append(want, fmt.Sprintf("phase-%d", phase))
		jobs := []string{
			batch(&wf.StartBatchOperationRequest{Operation: &wf.StartBatchOperationRequest_SignalOperation{SignalOperation: &batchpb.BatchOperationSignal{Signal: want[phase], Identity: "evals"}}}, signalled.GetID()),
			batch(&wf.StartBatchOperationRequest{Operation: &wf.StartBatchOperationRequest_TerminationOperation{TerminationOperation: &batchpb.BatchOperationTermination{Identity: "evals"}}}, doomed.GetID()),
		}
		// Without a Worker some actions become due.
		time.Sleep(2 * tickEvery)
		require.Len(t, signals(), phase, "a batch operation ran without a Worker")
		for _, job := range jobs {
			found, err := startedBy(ctx, sdk, job)
			require.NoError(t, err)
			require.Empty(t, found)
		}

		since := time.Now()
		cmd, _ := r.launch(owner + ":worker")
		identity := "temporal-system@" + host + "@" + ns
		if owner == "rust" {
			identity = fmt.Sprintf("temporal-system@rust-worker-%d@%s", cmd.Process.Pid, ns)
		}
		for _, job := range jobs {
			wait, done := context.WithTimeout(ctx, 2*time.Minute)
			require.NoError(t, sdk.GetWorkflow(wait, job, "").Get(wait, nil))
			done()
			require.NoError(t, scenarios.CheckBatchWire(ctx, sdk, job, 1))
			found, err := startedBy(ctx, sdk, job)
			require.NoError(t, err)
			require.GreaterOrEqual(t, len(found), 3, "%v", found)
			require.Equal(t, []string{identity}, slices.Compact(found))
		}
		row += fmt.Sprintf(" %.1f s |", time.Since(since).Seconds())
		require.Equal(t, want, signals())
		described, err := sdk.DescribeWorkflowExecution(ctx, doomed.GetID(), doomed.GetRunID())
		require.NoError(t, err)
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, described.GetWorkflowExecutionInfo().GetStatus())

		// More than those that were due when it started.
		require.NoError(t, awaitRestoreFor(ctx, 2*time.Minute, owner+" runs the schedule", func(ctx context.Context) error {
			found, err := startedBy(ctx, sdk, scheduler)
			if err != nil {
				return err
			}
			if len(found) == 0 || found[len(found)-1] != identity {
				return fmt.Errorf("the schedule was last run by %v", found)
			}
			state, err := schedule.Describe(ctx)
			if err == nil && state.Info.NumActions < actions+5 {
				err = fmt.Errorf("%d actions after %d", state.Info.NumActions, actions)
			}
			if err == nil {
				actions = state.Info.NumActions
			}
			return err
		}))
		if phase == len(owners)-1 {
			break
		}
		r.stop(cmd)
		require.True(t, cmd.ProcessState.Exited(), "%v", cmd.ProcessState)
		t.Logf("the Worker %s, process %d, is gone after %d actions", owner, cmd.Process.Pid, actions)
	}

	// Frontend asks the scheduler of History first, which only has a placeholder
	// for this ID. Go then turns to the workflow. Rust's History answers as if the
	// schedule was about to change, whatever the database is, so that Frontend
	// gives up. Send the workflow what Frontend would have sent.
	patch := &schedulepb.SchedulePatch{Pause: "done"}
	_, err = r.c.workflow.PatchSchedule(ctx, &wf.PatchScheduleRequest{Namespace: ns, ScheduleId: "ticks", RequestId: uuid.NewString(), Patch: patch})
	if roles == "rust" {
		require.Equal(t, codes.Unavailable, status.Code(err), "the gap is closed, expect no error: %v", err)
		require.ErrorContains(t, err, "schedule is a sentinel")
		t.Logf("scheduler dependency: %v", err)
		err = sdk.SignalWorkflow(ctx, scheduler, "", "patch", patch)
	}
	require.NoError(t, err)
	var ticks []time.Time
	require.NoError(t, awaitRestore(ctx, "all actions listed", func(ctx context.Context) error {
		state, err := schedule.Describe(ctx)
		if err != nil {
			return err
		}
		if !state.Schedule.State.Paused {
			return fmt.Errorf("not paused yet")
		}
		list, err := sdk.ListWorkflow(ctx, &wf.ListWorkflowExecutionsRequest{Namespace: ns, PageSize: 1000, Query: "WorkflowType = 'startupTick' AND ExecutionStatus = 'Completed'"})
		if err != nil {
			return err
		}
		ticks = nil
		for _, execution := range list.Executions {
			at, err := time.Parse(time.RFC3339, strings.TrimPrefix(execution.GetExecution().GetWorkflowId(), tickPrefix))
			require.NoError(t, err)
			ticks = append(ticks, at)
		}
		if len(ticks) != state.Info.NumActions {
			return fmt.Errorf("%d of %d actions completed", len(ticks), state.Info.NumActions)
		}
		require.Zero(t, state.Info.NumActionsMissedCatchupWindow)
		require.Zero(t, state.Info.NumActionsSkippedOverlap)
		return nil
	}))
	slices.SortFunc(ticks, time.Time.Compare)
	for i := 1; i < len(ticks); i++ {
		require.Equal(t, tickEvery, ticks[i].Sub(ticks[i-1]), "an action was lost or repeated after %v", ticks[i-1])
	}
	require.NoError(t, schedule.Delete(ctx))
	summarize(t, "| Other services | Workers | First finishes batch operations after | Second | Third | Scheduled actions |", row+fmt.Sprintf(" %d |", len(ticks)))
}
