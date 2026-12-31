package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	e "go.temporal.io/api/enums/v1"
	h "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	d "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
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

func replaceLegacyWorker(t *testing.T, ctx context.Context, servers *cluster.Cluster, services map[string]string, owner, ns string) string {
	t.Helper()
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
	return identity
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

	identity := replaceLegacyWorker(t, ctx, servers, services, owner, ns)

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

func checkLegacyRouting(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, services map[string]string, owner, ns, nsID string, queues matching.MatchingServiceClient, poll func(string, string) worker.Worker, check func(string, e.WorkerDeploymentVersionStatus, int64)) {
	t.Helper()
	const current, ramp = "provider.current", "provider.build"
	parent := wd.GenerateDeploymentWorkflowID("provider")
	active := wd.GenerateVersionWorkflowID("provider", "current")
	candidate := wd.GenerateVersionWorkflowID("provider", "build")
	ids := []string{parent, active, candidate}
	families := []string{"provider-a", "provider-z"}
	state := func() *d.WorkerDeploymentLocalState {
		r, err := c.QueryWorkflow(ctx, parent, "", wd.QueryDescribeDeployment)
		require.NoError(t, err)
		var out d.QueryDescribeWorkerDeploymentResponse
		require.NoError(t, r.Get(&out))
		return out.State
	}
	update := func(method string, args, result any) {
		t.Helper()
		u, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: parent, UpdateName: method, Args: []any{args}, WaitForStage: client.WorkflowUpdateStageCompleted})
		require.NoError(t, err)
		require.NoError(t, u.Get(ctx, result))
	}
	readQueue := func(q string) (e.WorkerDeploymentVersionStatus, *d.WorkerDeploymentVersionData, string, string, float32, int64) {
		r, err := queues.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: nsID, TaskQueue: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
		require.NoError(t, err)
		stored := r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()["provider"]
		rc := stored.GetRoutingConfig()
		return stored.GetVersions()["current"].GetStatus(), stored.GetVersions()["build"], rc.GetCurrentDeploymentVersion().GetBuildId(), rc.GetRampingDeploymentVersion().GetBuildId(), rc.GetRampingVersionPercentage(), rc.GetRevisionNumber()
	}
	for _, q := range families {
		defer poll(q, "build").Stop()
		check(q, e.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE, 0)
		defer poll(q, "current").Stop()
		require.Eventually(t, func() bool {
			status, _, _, _, _, _ := readQueue(q)
			return status == e.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE
		}, 45*time.Second, time.Second)
	}
	var promoted d.SetCurrentVersionResponse
	update(wd.SetCurrentVersion, &d.SetCurrentVersionArgs{Version: current, Identity: "operator", ConflictToken: state().ConflictToken}, &promoted)
	require.Equal(t, "__unversioned__", promoted.PreviousVersion)
	require.Eventually(t, func() bool {
		s := state()
		return s.RoutingConfig.CurrentVersion == current && len(s.PropagatingRevisions) == 0
	}, 45*time.Second, time.Second)
	protected := state().Versions[current]
	require.Equal(t, e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, protected.GetStatus())
	adjust := func(previous, percentage float32, revision int64) {
		t.Helper()
		before := state()
		var result d.SetRampingVersionResponse
		update(wd.SetRampingVersion, &d.SetRampingVersionArgs{Version: ramp, Percentage: percentage, Identity: "operator", ConflictToken: before.ConflictToken}, &result)
		require.Equal(t, before.RoutingConfig.RampingVersion, result.PreviousVersion)
		require.Equal(t, previous, result.PreviousPercentage)
		require.NotEqual(t, before.ConflictToken, result.ConflictToken)
		require.Eventually(t, func() bool {
			s := state()
			return len(s.PropagatingRevisions) == 0 && s.RoutingConfig.RevisionNumber == revision &&
				s.RoutingConfig.CurrentVersion == current && s.RoutingConfig.RampingVersion == ramp &&
				s.RoutingConfig.RampingVersionPercentage == percentage && s.Versions[ramp].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING
		}, 45*time.Second, time.Second)
		after := state()
		require.True(t, proto.Equal(protected, after.Versions[current]))
		require.Equal(t, result.ConflictToken, after.ConflictToken)
		if previous != 0 {
			require.True(t, proto.Equal(before.RoutingConfig.RampingVersionChangedTime, after.RoutingConfig.RampingVersionChangedTime))
			require.True(t, proto.Equal(before.Versions[ramp].RampingSinceTime, after.Versions[ramp].RampingSinceTime))
		}
		for _, q := range families {
			status, data, cur, build, pct, rev := readQueue(q)
			require.Equal(t, e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, status)
			require.Equal(t, e.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING, data.GetStatus())
			require.Equal(t, "current", cur)
			require.Equal(t, "build", build)
			require.Equal(t, percentage, pct)
			require.Equal(t, revision, rev)
		}
		t.Logf("settled routing revision=%d percentage=%g", revision, percentage)
	}
	adjust(0, 25, 2)
	// Select an idle continuation only after its start input has absorbed
	// all pending summary and propagation signals from the previous update.
	open := func(id string, want int, routing int64) string {
		t.Helper()
		var run string
		require.Eventually(t, func() bool {
			desc, err := c.DescribeWorkflowExecution(ctx, id, "")
			require.NoError(t, err)
			run = desc.WorkflowExecutionInfo.Execution.RunId
			history, rev, next := legacyHistory(t, ctx, c, id, run)
			if next != "" || rev != want {
				return false
			}
			start := history.Events[0].GetWorkflowExecutionStartedEventAttributes()
			if id == parent {
				var args d.WorkerDeploymentWorkflowArgs
				require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(start.Input, &args))
				return args.State.RoutingConfig.RevisionNumber == routing && len(args.State.PropagatingRevisions) == 0
			}
			var args d.WorkerDeploymentVersionWorkflowArgs
			require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(start.Input, &args))
			v := args.VersionState
			if id == active {
				return v.Status == e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT
			}
			return v.Status == e.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING && v.RampPercentage == float32((routing-1)*25)
		}, 30*time.Second, time.Second, "waiting for %s logic %d routing %d", id, want, routing)
		return run
	}
	first, from := map[string]string{}, map[string]string{}
	for _, id := range ids {
		first[id] = stateFirstRun(t, ctx, c, id)
		from[id] = open(id, 1, 2)
	}
	identity := replaceLegacyWorker(t, ctx, servers, services, owner, ns)
	adjust(25, 50, 3)
	// Current received no routing mutation. Advance it without overriding state.
	require.NoError(t, c.SignalWorkflow(ctx, active, from[active], wd.ForceCANSignalName, &d.ForceCANVersionSignalArgs{}))
	for _, id := range ids {
		require.NotEqual(t, from[id], open(id, 2, 3))
	}
	adjust(50, 75, 4)
	var manifest, signals, requests []string
	for _, id := range ids {
		require.Equal(t, first[id], stateFirstRun(t, ctx, c, id))
		stop := open(id, 2, 4)
		index := 0
		for cursor := from[id]; cursor != stop; {
			history, rev, next := legacyHistory(t, ctx, c, id, cursor)
			require.NotEmpty(t, next)
			require.Equal(t, index == 0, rev == 1)
			require.Contains(t, []int{1, 2}, rev)
			var scheduled []string
			for _, ev := range history.Events {
				require.Nil(t, ev.GetSignalExternalWorkflowExecutionFailedEventAttributes())
				if a := ev.GetActivityTaskStartedEventAttributes(); a != nil {
					require.Equal(t, identity, a.Identity)
					require.Equal(t, int32(1), a.Attempt)
				}
				if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
					scheduled = append(scheduled, a.ActivityType.Name)
					if a.ActivityType.Name == "SyncWorkerDeploymentVersion" {
						var req d.SyncVersionStateActivityArgs
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						require.Equal(t, ramp, req.Version)
						require.Equal(t, int64(rev+2), req.UpdateArgs.RoutingConfig.RevisionNumber)
						if rev == 1 {
							u, err := uuid.Parse(req.RequestId)
							require.NoError(t, err)
							require.Equal(t, uuid.Version(4), u.Version())
						} else {
							require.Equal(t, "SyncWorkerDeploymentVersion-4", req.RequestId)
						}
						requests = append(requests, req.RequestId)
					}
				}
				if a := ev.GetSignalExternalWorkflowExecutionInitiatedEventAttributes(); a != nil {
					require.Equal(t, candidate, id)
					require.Equal(t, parent, a.WorkflowExecution.WorkflowId)
					signals = append(signals, a.SignalName)
					if a.SignalName == "propagation-complete" {
						var ack d.PropagationCompletionInfo
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &ack))
						require.Equal(t, "build", ack.BuildId)
						require.Equal(t, int64(rev+2), ack.RevisionNumber)
					}
				}
				if a := ev.GetWorkflowExecutionContinuedAsNewEventAttributes(); a != nil {
					require.Equal(t, identity, history.Events[a.WorkflowTaskCompletedEventId-1].GetWorkflowTaskCompletedEventAttributes().GetIdentity())
					if id != parent {
						var args d.WorkerDeploymentVersionWorkflowArgs
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &args))
						v := args.VersionState
						if id == active {
							require.Equal(t, e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, v.Status)
							require.True(t, proto.Equal(protected.CurrentSinceTime, v.CurrentSinceTime))
						} else {
							require.Equal(t, e.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING, v.Status)
							require.Equal(t, float32((rev+1)*25), v.RampPercentage)
						}
					}
				}
			}
			if id == candidate {
				require.Equal(t, []string{"SyncDeploymentVersionUserData", "CheckWorkerDeploymentUserDataPropagation"}, scheduled)
			}
			data, err := proto.Marshal(history)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("legacy-%d.pb", len(manifest))), data, 0600))
			manifest = append(manifest, id)
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(evictionParent, workflow.RegisterOptions{Name: wd.WorkerDeploymentWorkflowType})
			replayer.RegisterWorkflowWithOptions(demotionVersion, workflow.RegisterOptions{Name: wd.WorkerDeploymentVersionWorkflowType})
			require.NoError(t, replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), history))
			t.Logf("replay id=%s run=%s logic=%d activities=%v", id, cursor, rev, scheduled)
			cursor = next
			index++
		}
	}
	require.Len(t, requests, 2)
	require.Equal(t, []string{"sync-version-summary", "propagation-complete", "propagation-complete"}, signals)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "routing-ids"), []byte(strings.Join(manifest, "\n")+"\n"), 0600))
	t.Logf("verified legacy routing owner=%s revisions=1,2 ramp=25,50,75 current=protected histories=%d", owner, len(manifest))
}
