package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	e "go.temporal.io/api/enums/v1"
	h "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	d "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/sdk"
	wd "go.temporal.io/server/service/worker/workerdeployment"
	"google.golang.org/protobuf/proto"
)

func legacyHistory(t *testing.T, ctx context.Context, c client.Client, id, run string) (*h.History, int, string) {
	t.Helper()
	history := &h.History{}
	revision := -1
	next := ""
	it := c.GetWorkflowHistory(ctx, id, run, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for it.HasNext() {
		ev, err := it.Next()
		require.NoError(t, err)
		history.Events = append(history.Events, ev)
		require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes(), "%s %s %s", id, run, ev)
		require.Nil(t, ev.GetWorkflowTaskTimedOutEventAttributes())
		require.Nil(t, ev.GetActivityTaskFailedEventAttributes())
		require.Nil(t, ev.GetActivityTaskTimedOutEventAttributes())
		if a := ev.GetMarkerRecordedEventAttributes(); a.GetMarkerName() == "MutableSideEffect" {
			var marker string
			var nested common.Payloads
			require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Details["data"], &marker, &nested))
			if marker == "workflowVersion" {
				require.Equal(t, -1, revision)
				require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(&nested, &revision))
			}
		}
		if a := ev.GetWorkflowExecutionContinuedAsNewEventAttributes(); a != nil {
			next = a.NewExecutionRunId
		}
	}
	return history, revision, next
}

func checkLegacyRegistration(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, services map[string]string, owner, ns string, ids []string, poll func(string, string) worker.Worker, check func(string, e.WorkerDeploymentVersionStatus, int64)) {
	t.Helper()
	const inactive = e.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE
	defer poll("provider-a", "build").Stop()
	check("provider-a", inactive, 0)
	first := map[string]string{}
	open := map[string]string{}
	waitMarker := func(id, run string, want int) {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for {
			history, rev, next := legacyHistory(t, ctx, c, id, run)
			require.Empty(t, next)
			if rev != -1 {
				require.Equal(t, want, rev)
				t.Logf("ready id=%s run=%s workflowVersion=%d events=%d", id, run, rev, len(history.Events))
				return
			}
			require.True(t, time.Now().Before(deadline), "missing marker %s %s", id, run)
			time.Sleep(200 * time.Millisecond)
		}
	}
	for _, id := range ids {
		first[id] = stateFirstRun(t, ctx, c, id)
		require.Eventually(t, func() bool {
			_, rev, next := legacyHistory(t, ctx, c, id, first[id])
			if next == "" {
				return false
			}
			require.Equal(t, 1, rev)
			open[id] = next
			return true
		}, 45*time.Second, time.Second)
		waitMarker(id, open[id], 1)
	}

	// Only change the setting after both running workflows have persisted
	// revision one. A new Worker must not re-evaluate those markers.
	before := servers.PIDs()
	require.NoError(t, servers.StopService("worker"))
	require.NoError(t, os.WriteFile(os.Getenv("DYNAMIC_CONFIG"), []byte("{}\n"), 0600))
	services["worker"] = owner
	require.NoError(t, servers.StartService(ctx, "worker"))
	after := servers.PIDs()
	require.NotEqual(t, before["worker"], after["worker"])
	for _, service := range []string{"frontend", "matching", "history"} {
		require.Equal(t, before[service], after[service])
	}
	path, err := verifiedExecutable(after["worker"], owner)
	require.NoError(t, err)
	host, err := os.Hostname()
	require.NoError(t, err)
	if owner == cluster.Rust {
		host = fmt.Sprintf("rust-worker-%d", after["worker"])
	}
	identity := "temporal-system@" + host + "@" + ns
	t.Logf("replacement pid=%d binary=%s identity=%s", after["worker"], path, identity)

	for i, q := range []string{"provider-b", "provider-c"} {
		defer poll(q, "build").Stop()
		check(q, inactive, 0)
		for j, id := range ids {
			require.Equal(t, first[id], stateFirstRun(t, ctx, c, id))
			var history *h.History
			var rev int
			var next string
			require.Eventually(t, func() bool {
				history, rev, next = legacyHistory(t, ctx, c, id, open[id])
				return next != ""
			}, 45*time.Second, time.Second)
			require.Equal(t, i+1, rev)
			expected := []string{"RegisterWorkerInVersion"}
			if j == 1 {
				expected = []string{"SyncDeploymentVersionUserData"}
				if rev == 1 {
					expected = append(expected, "CheckWorkerDeploymentUserDataPropagation")
				}
			}
			var scheduled []string
			var completed int
			for _, ev := range history.Events {
				if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
					scheduled = append(scheduled, a.ActivityType.Name)
					switch a.ActivityType.Name {
					case "RegisterWorkerInVersion":
						var req d.RegisterWorkerInVersionArgs
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						require.Equal(t, q, req.TaskQueueName)
						require.NotNil(t, req.RoutingConfig)
					case "SyncDeploymentVersionUserData":
						var req d.SyncDeploymentVersionUserDataRequest
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						require.NotNil(t, req.UpdateRoutingConfig)
						require.Len(t, req.Sync, 1)
						require.Equal(t, q, req.Sync[0].Name)
						require.Nil(t, req.Sync[0].Data)
						require.Equal(t, inactive, req.GetUpsertVersionData().GetStatus())
						require.Equal(t, rev == 2, req.GetUpsertVersionData().GetUpdateTime() != nil)
					case "CheckWorkerDeploymentUserDataPropagation":
						var req d.CheckWorkerDeploymentUserDataPropagationRequest
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						require.Contains(t, req.TaskQueueMaxVersions, q)
					}
				}
				if a := ev.GetActivityTaskStartedEventAttributes(); a != nil {
					require.Equal(t, int32(1), a.Attempt)
					require.Equal(t, identity, a.Identity)
				}
				if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil {
					require.Equal(t, identity, a.Identity)
					completed++
				}
				if a := ev.GetWorkflowExecutionContinuedAsNewEventAttributes(); a != nil {
					require.Equal(t, identity, history.Events[a.WorkflowTaskCompletedEventId-1].GetWorkflowTaskCompletedEventAttributes().GetIdentity())
					if j == 1 {
						var carried d.WorkerDeploymentVersionWorkflowArgs
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &carried))
						require.True(t, carried.GetVersionState().GetStartedDeploymentWorkflow())
						require.Len(t, carried.GetVersionState().GetTaskQueueFamilies(), i+2)
					}
				}
			}
			require.Equal(t, expected, scheduled)
			require.Equal(t, len(expected), completed)
			data, err := proto.Marshal(history)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("legacy-%d.pb", 2*i+j)), data, 0600))
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(evictionParent, workflow.RegisterOptions{Name: wd.WorkerDeploymentWorkflowType})
			replayer.RegisterWorkflowWithOptions(demotionVersion, workflow.RegisterOptions{Name: wd.WorkerDeploymentVersionWorkflowType})
			require.NoError(t, replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), history))
			t.Logf("replayed id=%s run=%s workflowVersion=%d activities=%v", id, open[id], rev, scheduled)
			open[id] = next
			waitMarker(id, next, 2)
		}
	}
	for _, q := range []string{"provider-a", "provider-b", "provider-c"} {
		check(q, inactive, 0)
	}
	t.Logf("verified legacy owner=%s revisions=1,2 queues=3", owner)
}
