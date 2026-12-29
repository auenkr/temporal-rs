package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/service/worker/dlq"
	"google.golang.org/protobuf/proto"
)

const sharedRead = "dlq-read-tasks-activity"

// Only the driver workflow runs on the SDK helper. The server Worker must
// handle both the default and dedicated copies of the read activity.
func restoreReadDriver(ctx workflow.Context, queue string) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:           queue,
		StartToCloseTimeout: 15 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	params := dlq.MergeParams{Key: dlq.Key{TaskCategoryID: -1, SourceCluster: "evals", TargetCluster: "evals"}, BatchSize: 1}
	return workflow.ExecuteActivity(ctx, sharedRead, params, []byte{}).Get(ctx, nil)
}

func checkSharedRestoreQueue(t *testing.T, ctx context.Context, cl client.Client, hosts *restoreHosts, round int) {
	t.Helper()
	const driverQueue = "evals-restore-read-driver"
	const def = primitives.DefaultWorkerTaskQueue
	driver := worker.New(cl, driverQueue, worker.Options{LocalActivityWorkerOnly: true, DisableEagerActivities: true})
	driver.RegisterWorkflow(restoreReadDriver)
	require.NoError(t, driver.Start())
	defer driver.Stop()
	read := func(id, queue string, fn, input any) []*history.HistoryEvent {
		t.Helper()
		if round > 0 {
			id += fmt.Sprintf("-%d", round)
		}
		run, err := cl.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue, WorkflowExecutionTimeout: time.Minute}, fn, input)
		require.NoError(t, err)
		require.Error(t, run.Get(ctx, nil))
		it := cl.GetWorkflowHistory(ctx, id, run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		h := &history.History{}
		for it.HasNext() {
			event, err := it.Next()
			require.NoError(t, err)
			h.Events = append(h.Events, event)
			require.Nil(t, event.GetWorkflowTaskFailedEventAttributes())
			require.Nil(t, event.GetActivityTaskTimedOutEventAttributes())
			require.Nil(t, event.GetActivityTaskCompletedEventAttributes())
		}
		raw, err := proto.Marshal(h)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), id+".pb"), raw, 0600))
		require.Equal(t, queue, h.Events[0].GetWorkflowExecutionStartedEventAttributes().TaskQueue.Name)
		require.NotNil(t, h.Events[len(h.Events)-1].GetWorkflowExecutionFailedEventAttributes())
		return h.Events
	}
	events := read("invalid-dlq", def, dlq.WorkflowName, dlq.WorkflowParams{WorkflowType: "probe-invalid"})
	tasks := 0
	var owner string
	for _, event := range events {
		require.Nil(t, event.GetActivityTaskScheduledEventAttributes())
		if a := event.GetWorkflowTaskCompletedEventAttributes(); a != nil {
			owner = a.Identity
			hosts.record(t, "workflow", owner)
			tasks++
		}
	}
	require.Equal(t, 1, tasks)
	f := events[len(events)-1].GetWorkflowExecutionFailedEventAttributes().Failure
	require.Equal(t, "probe-invalid", f.Message)
	require.Equal(t, "dlq-error-type-invalid-workflow-type", f.GetApplicationFailureInfo().GetType())
	require.True(t, f.GetApplicationFailureInfo().GetNonRetryable())
	t.Logf("shared DLQ workflow queue=%s owner=%s invalid type, no activities", def, owner)
	for _, q := range []string{def, primitives.DLQActivityTQ} {
		var scheduled, started, failed int64
		for _, event := range read("read-"+q, driverQueue, restoreReadDriver, q) {
			if a := event.GetActivityTaskScheduledEventAttributes(); a != nil {
				require.Zero(t, scheduled)
				require.Equal(t, q, a.TaskQueue.Name)
				require.Equal(t, sharedRead, a.ActivityType.Name)
				scheduled = event.EventId
			}
			if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
				require.Zero(t, started)
				require.Equal(t, scheduled, a.ScheduledEventId)
				owner = a.Identity
				hosts.record(t, q, owner)
				require.Equal(t, int32(1), a.Attempt)
				started = event.EventId
			}
			if a := event.GetActivityTaskFailedEventAttributes(); a != nil {
				require.Zero(t, failed)
				require.Equal(t, owner, a.Identity)
				require.Equal(t, scheduled, a.ScheduledEventId)
				require.Equal(t, started, a.StartedEventId)
				require.Equal(t, "GetDLQTasks failed", a.Failure.Message)
				require.Contains(t, a.Failure.GetCause().GetMessage(), "Invalid task category id: -1")
				require.Equal(t, "dlq-error-type-invalid-request", a.Failure.GetApplicationFailureInfo().GetType())
				require.True(t, a.Failure.GetApplicationFailureInfo().GetNonRetryable())
				failed = event.EventId
			}
		}
		require.Positive(t, scheduled)
		require.Greater(t, started, scheduled)
		require.Greater(t, failed, started)
		t.Logf("shared DLQ read queue=%s owner=%s invalid category, attempt=1", q, owner)
	}
}
