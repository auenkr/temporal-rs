package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/service/worker/scheduler"
	"google.golang.org/protobuf/types/known/durationpb"
)

// jitteredTimes returns when Go runs the action of a boundary.
func jitteredTimes(t *testing.T, seed string, jitter time.Duration) func(time.Time) time.Time {
	t.Helper()
	unlimited := func() int { return 0 }
	spec, err := scheduler.NewSpecBuilder(unlimited, unlimited).NewCompiledSpec(&schedulepb.ScheduleSpec{
		Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(tickEvery)}}, Jitter: durationpb.New(jitter)})
	require.NoError(t, err)
	return func(nominal time.Time) time.Time {
		t.Helper()
		next, err := spec.GetNextTime(seed, nominal.Add(-time.Second))
		require.NoError(t, err)
		require.True(t, nominal.Equal(next.Nominal), "%v is no boundary", nominal)
		return next.Next
	}
}

// By default a schedule is no workflow of the Worker: History runs it. The
// SDK creates three. One is paused, stays so when the services are replaced,
// and goes on afterwards. One has a jitter and acts during the replacement,
// and one has the default overlap policy, for which History must learn of each
// completion.
func TestCassandraSchedulePause(t *testing.T) {
	old, replacement := os.Getenv("OLD"), os.Getenv("REPLACEMENT")
	if os.Getenv("GITHUB_ACTIONS") != "true" || old == "" {
		t.Skip("requires disposable Actions services")
	}
	// The context of the test ends before its servers are stopped.
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	t.Cleanup(cancel)
	r := startCombined(t, ctx)
	r.deploy(old + "-combined")
	const ns = "startup"
	sdk := r.client(ns)
	w := worker.New(sdk, "ticks", worker.Options{})
	w.RegisterWorkflow(startupTick)
	require.NoError(t, awaitRestore(ctx, "SDK worker started", func(context.Context) error { return w.Start() }))
	defer w.Stop()

	create := func(id, queue string, jitter time.Duration, overlap enumspb.ScheduleOverlapPolicy) client.ScheduleHandle {
		t.Helper()
		// The SDK always sends a jitter, also if it is zero.
		handle, err := sdk.ScheduleClient().Create(ctx, client.ScheduleOptions{ID: id,
			Spec:    client.ScheduleSpec{Intervals: []client.ScheduleIntervalSpec{{Every: tickEvery}}, Jitter: jitter},
			Overlap: overlap,
			Action:  &client.ScheduleWorkflowAction{ID: id, Workflow: startupTick, TaskQueue: queue}})
		require.NoError(t, err)
		// Only a placeholder has the ID that the workflow would have.
		info, err := sdk.DescribeWorkflowExecution(ctx, "temporal-sys-scheduler:"+id, "")
		require.NoError(t, err)
		require.NotEqual(t, "temporal-sys-scheduler-workflow", info.GetWorkflowExecutionInfo().GetType().GetName())
		return handle
	}
	const jitter = 3 * time.Second
	schedule := create("paused", "no-pollers", 0, enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL)
	jittered := create("jitter", "no-pollers", jitter, enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL)
	skipping := create("default", "ticks", 0, enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED)

	described, err := r.c.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	seed := described.GetNamespaceInfo().GetId() + "-jitter"
	fires := jitteredTimes(t, seed, jitter)
	exact := func(nominal time.Time) time.Time { return nominal }
	// What Describe lists is what Go computes, without a gap.
	listed := func(handle client.ScheduleHandle, fires func(time.Time) time.Time, gaps bool) {
		t.Helper()
		state, err := handle.Describe(ctx)
		require.NoError(t, err)
		require.Len(t, state.Info.NextActionTimes, 10)
		recent := make([]time.Time, 0, len(state.Info.RecentActions))
		for _, action := range state.Info.RecentActions {
			recent = append(recent, action.ScheduleTime)
			require.False(t, action.ActualTime.Before(action.ScheduleTime))
		}
		for _, times := range [][]time.Time{recent, state.Info.NextActionTimes} {
			for i, at := range times {
				nominal := at.Truncate(tickEvery)
				require.True(t, fires(nominal).Equal(at), "%v, but Go has %v", at, fires(nominal))
				if i > 0 && !gaps {
					require.Equal(t, tickEvery, nominal.Sub(times[i-1].Truncate(tickEvery)), "%v", times)
				}
			}
		}
		require.Zero(t, state.Info.NumActionsMissedCatchupWindow)
	}
	acts := func(handle client.ScheduleHandle, more int) int {
		t.Helper()
		start := -1
		var now int
		require.NoError(t, awaitRestore(ctx, handle.GetID()+" acts", func(ctx context.Context) error {
			state, err := handle.Describe(ctx)
			if err != nil {
				return err
			}
			if now = state.Info.NumActions; start < 0 {
				start = now
			}
			if now < start+more {
				return fmt.Errorf("%d actions after %d", now, start)
			}
			return nil
		}))
		return now
	}
	rests := func(handle client.ScheduleHandle, note, stage string) int {
		t.Helper()
		time.Sleep(tickEvery)
		var actions int
		for i := range 2 {
			state, err := handle.Describe(ctx)
			require.NoError(t, err)
			require.True(t, state.Schedule.State.Paused, stage)
			require.Equal(t, note, state.Schedule.State.Note, stage)
			if i == 1 {
				require.Equal(t, actions, state.Info.NumActions, "the schedule acted %s", stage)
				break
			}
			actions = state.Info.NumActions
			time.Sleep(3 * tickEvery)
		}
		return actions
	}
	// The boundaries of all actions of a schedule, from the workflow IDs.
	started := func(id string, count int) (found []time.Time) {
		t.Helper()
		require.NoError(t, awaitRestore(ctx, "all actions listed", func(ctx context.Context) error {
			list, err := sdk.ListWorkflow(ctx, &wf.ListWorkflowExecutionsRequest{Namespace: ns, PageSize: 1000, Query: fmt.Sprintf("WorkflowId STARTS_WITH '%s-'", id)})
			if err != nil {
				return err
			}
			found = nil
			for _, execution := range list.Executions {
				at, err := time.Parse(time.RFC3339, strings.TrimPrefix(execution.GetExecution().GetWorkflowId(), id+"-"))
				require.NoError(t, err)
				require.False(t, execution.GetStartTime().AsTime().Before(fires(at)), "%v started before its time", at)
				found = append(found, at)
			}
			if len(found) != count {
				return fmt.Errorf("%d of %d actions", len(found), count)
			}
			return nil
		}))
		slices.SortFunc(found, time.Time.Compare)
		return found
	}

	acts(schedule, 2)
	acts(skipping, 2)
	listed(schedule, exact, false)
	listed(jittered, fires, false)
	listed(skipping, exact, true)
	require.NoError(t, schedule.Pause(ctx, client.SchedulePauseOptions{Note: "evals"}))
	actions := rests(schedule, "evals", "before the exchange")
	r.deploy(replacement + "-combined")
	require.Equal(t, actions, rests(schedule, "evals", "after the exchange"))
	require.NoError(t, schedule.Unpause(ctx, client.ScheduleUnpauseOptions{Note: "goes on"}))
	total := acts(schedule, 2)
	require.Greater(t, total, actions)

	acts(skipping, 3)
	listed(skipping, exact, true)
	acts(jittered, 2)
	listed(jittered, fires, false)
	require.NoError(t, jittered.Pause(ctx, client.SchedulePauseOptions{Note: "counted"}))
	count := rests(jittered, "counted", "before it is counted")
	boundaries := started("jitter", count)
	moved := 0
	for i, at := range boundaries {
		if i > 0 {
			require.Equal(t, tickEvery, at.Sub(boundaries[i-1]), "an action was lost or repeated after %v", boundaries[i-1])
		}
		if !fires(at).Equal(at) {
			moved++
		}
	}
	require.Positive(t, moved, "no action had a jitter")

	// The SDK sends back what it was told, with another jitter.
	const other = time.Second
	require.NoError(t, jittered.Update(ctx, client.ScheduleUpdateOptions{DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
		updated := input.Description.Schedule
		require.Equal(t, jitter, updated.Spec.Jitter)
		updated.Spec.Jitter = other
		return &client.ScheduleUpdate{Schedule: &updated}, nil
	}}))
	require.NoError(t, jittered.Unpause(ctx, client.ScheduleUnpauseOptions{Note: "goes on"}))
	require.Greater(t, acts(jittered, 2), count)
	state, err := jittered.Describe(ctx)
	require.NoError(t, err)
	fires = jitteredTimes(t, seed, other)
	for _, at := range state.Info.NextActionTimes {
		require.True(t, fires(at.Truncate(tickEvery)).Equal(at), "%v, but Go has %v", at, fires(at.Truncate(tickEvery)))
	}

	for _, handle := range []client.ScheduleHandle{schedule, jittered, skipping} {
		require.NoError(t, handle.Delete(ctx))
		require.NoError(t, awaitRestore(ctx, handle.GetID()+" gone", func(ctx context.Context) error {
			if _, err := handle.Describe(ctx); !isNotFound(err) {
				return fmt.Errorf("described: %v", err)
			}
			return nil
		}))
	}
	summarize(t, "| Store | Old | Replacement | Actions before the pause | At the end | Actions with a jitter, none lost |",
		fmt.Sprintf("| %s | %s | %s | %d | %d | %d |", getenv("MAIN_STORE", "cassandra"), old, replacement, actions, total, count))
}
