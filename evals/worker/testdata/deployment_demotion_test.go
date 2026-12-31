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

func checkDemotion(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, services map[string]string, ns, parent, version string, first map[string]string, state func() *d.WorkerDeploymentLocalState, check func(string, e.WorkerDeploymentVersionStatus, int64)) {
	t.Helper()
	const key = "provider.build"
	identity := func() string {
		host, err := os.Hostname()
		require.NoError(t, err)
		if services["worker"] == cluster.Rust {
			host = fmt.Sprintf("rust-worker-%d", servers.PIDs()["worker"])
		}
		return "temporal-system@" + host + "@" + ns
	}
	swap := func() {
		before := servers.PIDs()
		require.NoError(t, servers.StopService("worker"))
		if services["worker"] == cluster.Go {
			services["worker"] = cluster.Rust
		} else {
			services["worker"] = cluster.Go
		}
		require.NoError(t, servers.StartService(ctx, "worker"))
		after := servers.PIDs()
		require.NotEqual(t, before["worker"], after["worker"])
		for _, service := range []string{"frontend", "matching", "history"} {
			require.Equal(t, before[service], after[service])
		}
		path, err := verifiedExecutable(after["worker"], services["worker"])
		require.NoError(t, err)
		for _, id := range []string{parent, version} {
			require.Equal(t, first[id], stateFirstRun(t, ctx, c, id))
		}
		t.Logf("takeover pid=%d binary=%s identity=%s", after["worker"], path, identity())
	}
	set := func(next, previous string) {
		before := state()
		handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
			WorkflowID: parent, UpdateName: wd.SetCurrentVersion, WaitForStage: client.WorkflowUpdateStageCompleted,
			Args: []any{&d.SetCurrentVersionArgs{Version: next, Identity: "operator", ConflictToken: before.ConflictToken}},
		})
		require.NoError(t, err)
		var out d.SetCurrentVersionResponse
		require.NoError(t, handle.Get(ctx, &out))
		require.Equal(t, previous, out.PreviousVersion)
		require.NotEqual(t, before.ConflictToken, out.ConflictToken)
		require.Equal(t, out.ConflictToken, state().ConflictToken)
	}
	settled := func(current string, status e.WorkerDeploymentVersionStatus, rev int64) {
		for _, q := range []string{"provider-a", "provider-z"} {
			check(q, status, rev)
		}
		require.Eventually(t, func() bool {
			s := state()
			return s.RoutingConfig.CurrentVersion == current && s.RoutingConfig.RevisionNumber == rev &&
				s.Versions[key].GetStatus() == status && len(s.PropagatingRevisions) == 0
		}, 30*time.Second, time.Second)
	}
	set(key, "__unversioned__")
	settled(key, e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, 1)
	swap()
	owner := identity()
	set("__unversioned__", key)
	settled("__unversioned__", e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, 2)
	drainer := naturalDrain(t, ctx, c, version, swap, e.VERSION_DRAINAGE_STATUS_DRAINED)
	require.Equal(t, identity(), drainer)
	require.NotEqual(t, owner, drainer)
	settled("__unversioned__", e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED, 2)

	// Follow both continue-as-new chains. Replay the sender and receiver with
	// the flag off so the recorded decision must control the command stream.
	var sent, received, writes, acks int
	var signal d.DemoteVersionSignalArgs
	for index, id := range []string{parent, version} {
		for cursor := first[id]; cursor != ""; {
			it := c.GetWorkflowHistory(ctx, id, cursor, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var history h.History
			var capture bool
			var write int64
			tasks := map[int64]string{}
			cursor = ""
			for it.HasNext() {
				event, err := it.Next()
				require.NoError(t, err)
				history.Events = append(history.Events, event)
				require.Nil(t, event.GetWorkflowTaskFailedEventAttributes())
				require.Nil(t, event.GetActivityTaskFailedEventAttributes())
				require.Nil(t, event.GetSignalExternalWorkflowExecutionFailedEventAttributes())
				if a := event.GetWorkflowExecutionContinuedAsNewEventAttributes(); a != nil {
					cursor = a.NewExecutionRunId
				}
				if a := event.GetWorkflowTaskCompletedEventAttributes(); a != nil {
					tasks[event.EventId] = a.Identity
				}
				if a := event.GetSignalExternalWorkflowExecutionInitiatedEventAttributes(); a != nil && a.SignalName == wd.DemoteVersionSignalName {
					require.Equal(t, parent, id)
					require.Equal(t, version, a.WorkflowExecution.WorkflowId)
					require.Equal(t, owner, tasks[a.WorkflowTaskCompletedEventId])
					require.NotNil(t, a.Header)
					require.Empty(t, a.Header.Fields)
					require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &signal))
					require.Equal(t, int64(2), signal.RoutingConfig.RevisionNumber)
					require.Equal(t, "__unversioned__", signal.RoutingConfig.CurrentVersion)
					sent++
					capture = true
				}
				if a := event.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
					switch a.SignalName {
					case wd.DemoteVersionSignalName:
						require.Equal(t, version, id)
						var got d.DemoteVersionSignalArgs
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &got))
						require.True(t, proto.Equal(&signal, &got))
						received++
						capture = true
					case "propagation-complete":
						var done d.PropagationCompletionInfo
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &done))
						if done.RevisionNumber == 2 {
							require.Equal(t, parent, id)
							require.Equal(t, "build", done.BuildId)
							acks++
						}
					}
				}
				if a := event.GetActivityTaskScheduledEventAttributes(); a != nil {
					switch a.ActivityType.Name {
					case "SyncWorkerDeploymentVersion":
						var req d.SyncVersionStateActivityArgs
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						require.Equal(t, int64(1), req.GetUpdateArgs().GetRoutingConfig().GetRevisionNumber())
					case "SyncDeploymentVersionUserData":
						var req d.SyncDeploymentVersionUserDataRequest
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						if req.GetUpdateRoutingConfig().GetRevisionNumber() == 2 {
							require.True(t, capture)
							require.Equal(t, version, id)
							require.Equal(t, owner, tasks[a.WorkflowTaskCompletedEventId])
							require.Len(t, req.Sync, 2)
							write = event.EventId
						}
					}
				}
				if a := event.GetActivityTaskCompletedEventAttributes(); a != nil && a.ScheduledEventId == write {
					require.Equal(t, owner, a.Identity)
					writes++
				}
			}
			if !capture {
				continue
			}
			require.NotEmpty(t, cursor)
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(evictionParent, workflow.RegisterOptions{Name: wd.WorkerDeploymentWorkflowType})
			replayer.RegisterWorkflowWithOptions(demotionVersion, workflow.RegisterOptions{Name: wd.WorkerDeploymentVersionWorkflowType})
			require.NoError(t, replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), &history))
			data, err := proto.Marshal(&history)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("demotion-%d.pb", index)), data, 0600))
		}
	}
	require.Equal(t, []int{1, 1, 1, 1}, []int{sent, received, writes, acks})
	t.Logf("verified demotion signal=1 received=1 revision=2 drained=true writer=%s drainer=%s", owner, drainer)
}

func demotionVersion(ctx workflow.Context, args *d.WorkerDeploymentVersionWorkflowArgs) error {
	interval := func() time.Duration { return 3 * time.Minute }
	return wd.VersionWorkflow(ctx, func() wd.DeploymentWorkflowVersion {
		return wd.VersionDataRevisionNumber
	}, interval, interval, args)
}
