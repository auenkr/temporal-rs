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
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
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
	return readLegacyHistory(t, ctx, c, id, run, false, false)
}

func readLegacyHistory(t *testing.T, ctx context.Context, c client.Client, id, run string, collision, drainage bool) (*h.History, int, string) {
	t.Helper()
	history := &h.History{}
	revision := -1
	next := ""
	it := c.GetWorkflowHistory(ctx, id, run, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for it.HasNext() {
		ev, err := it.Next()
		require.NoError(t, err)
		history.Events = append(history.Events, ev)
		if !collision {
			require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes(), "%s %s %s", id, run, ev)
		}
		require.Nil(t, ev.GetWorkflowTaskTimedOutEventAttributes())
		if !drainage {
			require.Nil(t, ev.GetActivityTaskFailedEventAttributes())
		}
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
	config := []byte("{}\n")
	if legacyDrain() {
		config = legacyLimit(ns)
	}
	require.NoError(t, os.WriteFile(os.Getenv("DYNAMIC_CONFIG"), config, 0600))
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
	role := os.Getenv("DEPLOYMENT_LEGACY_SWITCH")
	switching := role == "current" || role == "ramp" || legacyDrain()
	incoming := wd.GenerateVersionWorkflowID("provider", "next")
	if switching {
		ids = append(ids, incoming)
	}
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
		if legacyDrain() {
			update(wd.RegisterWorkerInWorkerDeployment, legacyRegistration("current", q), nil)
		} else {
			defer poll(q, "current").Stop()
		}
		require.Eventually(t, func() bool {
			status, _, _, _, _, _ := readQueue(q)
			return status == e.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE
		}, 45*time.Second, time.Second)
		if switching {
			defer poll(q, "next").Stop()
			require.Eventually(t, func() bool {
				r, err := queues.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: nsID, TaskQueue: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
				stored := r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()["provider"]
				return err == nil && stored.GetVersions()["next"].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE
			}, 45*time.Second, time.Second)
		}
	}
	nextQueues := append([]string(nil), families...)
	if role == "current" && os.Getenv("DEPLOYMENT_ACK_SCHEDULE") == "normal" {
		// A larger incoming build exercises a second propagation batch and
		// separates the two builds' summary and acknowledgement signals.
		for i := 0; i < 24; i++ {
			q := fmt.Sprintf("next-only-%02d", i)
			update(wd.RegisterWorkerInWorkerDeployment, &d.RegisterWorkerInWorkerDeploymentArgs{
				Version:       &d.WorkerDeploymentVersion{DeploymentName: "provider", BuildId: "next"},
				TaskQueueName: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW, MaxTaskQueues: 100,
			}, nil)
			nextQueues = append(nextQueues, q)
		}
	}
	var promoted d.SetCurrentVersionResponse
	update(wd.SetCurrentVersion, &d.SetCurrentVersionArgs{Version: current, AllowNoPollers: legacyDrain(), Identity: "operator", ConflictToken: state().ConflictToken}, &promoted)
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
			if id == incoming {
				return v.Status == e.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE && len(v.TaskQueueFamilies) == len(nextQueues)
			}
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
	if legacyDrain() {
		checkLegacyDrain(t, ctx, c, servers, services, owner, ns, nsID, queues, families, state, update)
		return
	}
	identity := replaceLegacyWorker(t, ctx, servers, services, owner, ns)
	if switching {
		checkLegacySwitch(t, ctx, c, queues, nsID, role, owner, identity, ids, families, nextQueues, from, first, state, update)
		return
	}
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

func checkLegacySwitch(t *testing.T, ctx context.Context, c client.Client, queues matching.MatchingServiceClient, nsID, role, owner, identity string, ids, families, nextQueues []string, from, first map[string]string, state func() *d.WorkerDeploymentLocalState, update func(string, any, any)) {
	t.Helper()
	parent, current, ramp, incoming := ids[0], ids[1], ids[2], ids[3]
	outgoing, unchanged := ramp, current
	oldBuild, keepBuild := "build", "current"
	wantCurrent, wantRamp, pct := "current", "next", float32(50)
	before := state()
	if role == "current" {
		outgoing, unchanged = current, ramp
		oldBuild, keepBuild = "current", "build"
		wantCurrent, wantRamp, pct = "next", "build", 25
		var result d.SetCurrentVersionResponse
		update(wd.SetCurrentVersion, &d.SetCurrentVersionArgs{Version: "provider.next", Identity: "operator", ConflictToken: before.ConflictToken}, &result)
		require.Equal(t, "provider.current", result.PreviousVersion)
		require.Equal(t, result.ConflictToken, state().ConflictToken)
	} else {
		var result d.SetRampingVersionResponse
		update(wd.SetRampingVersion, &d.SetRampingVersionArgs{Version: "provider.next", Percentage: pct, Identity: "operator", ConflictToken: before.ConflictToken}, &result)
		require.Equal(t, "provider.build", result.PreviousVersion)
		require.Equal(t, float32(25), result.PreviousPercentage)
		require.Equal(t, result.ConflictToken, state().ConflictToken)
	}
	require.NotEqual(t, before.ConflictToken, state().ConflictToken)
	// The untouched workflow has no reason to continue until signaled.
	require.NoError(t, c.SignalWorkflow(ctx, unchanged, from[unchanged], wd.ForceCANSignalName, &d.ForceCANVersionSignalArgs{}))
	settled := func(status e.WorkerDeploymentVersionStatus) {
		t.Helper()
		require.Eventually(t, func() bool {
			s := state()
			rc := s.RoutingConfig
			return len(s.PropagatingRevisions) == 0 && len(s.Versions) == 3 && rc.RevisionNumber == 3 &&
				rc.CurrentVersion == "provider."+wantCurrent && rc.RampingVersion == "provider."+wantRamp && rc.RampingVersionPercentage == pct &&
				s.Versions[rc.CurrentVersion].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT &&
				s.Versions[rc.RampingVersion].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING &&
				s.Versions["provider."+oldBuild].GetStatus() == status
		}, 45*time.Second, time.Second)
		s := state()
		require.True(t, proto.Equal(before.Versions["provider."+keepBuild], s.Versions["provider."+keepBuild]))
		old := s.Versions["provider."+oldBuild]
		require.Nil(t, old.CurrentSinceTime)
		require.Nil(t, old.RampingSinceTime)
		require.NotNil(t, old.LastDeactivationTime)
		for _, q := range families {
			require.Eventually(t, func() bool {
				r, err := queues.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: nsID, TaskQueue: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
				stored := r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()["provider"]
				return err == nil && proto.Equal(stored.GetRoutingConfig(), s.RoutingConfig) &&
					stored.GetVersions()[wantCurrent].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT &&
					stored.GetVersions()[wantRamp].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING &&
					stored.GetVersions()[oldBuild].GetStatus() == status
			}, 30*time.Second, time.Second, "routing on %s", q)
		}
		t.Logf("settled legacy role=%s current=%s ramp=%s pct=%g old=%s status=%s", role, wantCurrent, wantRamp, pct, oldBuild, status)
	}
	settled(e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING)
	protected := state()
	for _, build := range []string{wantCurrent, wantRamp} {
		u, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: parent, UpdateName: wd.DeleteVersion, WaitForStage: client.WorkflowUpdateStageCompleted,
			Args: []any{&d.DeleteVersionArgs{Identity: "operator", Version: "provider." + build}}})
		if err == nil {
			err = u.Get(ctx, nil)
		}
		require.ErrorContains(t, err, "current or ramping")
	}
	require.True(t, proto.Equal(protected, state()))
	// Keep the replacement running through the first real revision-two timer.
	require.Equal(t, identity, naturalDrain(t, ctx, c, outgoing, func() {}, e.VERSION_DRAINAGE_STATUS_DRAINED))
	settled(e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED)
	for _, q := range nextQueues[len(families):] {
		r, err := queues.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: nsID, TaskQueue: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
		require.NoError(t, err)
		stored := r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()["provider"]
		require.True(t, proto.Equal(protected.RoutingConfig, stored.GetRoutingConfig()))
		require.Equal(t, e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, stored.GetVersions()["next"].GetStatus())
	}

	var manifest, targets, acknowledgements []string
	var requests []string
	schedule := os.Getenv("DEPLOYMENT_ACK_SCHEDULE")
	equal := schedule == "serial" || schedule == "collision"
	var received []string
	var failures, runs int
	queueChecks := 0
	for _, id := range ids {
		require.Equal(t, first[id], stateFirstRun(t, ctx, c, id))
		var stop string
		require.Eventually(t, func() bool {
			desc, err := c.DescribeWorkflowExecution(ctx, id, "")
			require.NoError(t, err)
			stop = desc.WorkflowExecutionInfo.Execution.RunId
			history, rev, next := legacyHistory(t, ctx, c, id, stop)
			if rev != 2 || next != "" {
				return false
			}
			start := history.Events[0].GetWorkflowExecutionStartedEventAttributes()
			if id == parent {
				var args d.WorkerDeploymentWorkflowArgs
				require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(start.Input, &args))
				return args.State.Versions["provider."+oldBuild].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED
			}
			var args d.WorkerDeploymentVersionWorkflowArgs
			require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(start.Input, &args))
			v := args.VersionState
			return v.Status == state().Versions["provider."+v.Version.BuildId].GetStatus()
		}, 30*time.Second, time.Second)
		for cursor := from[id]; cursor != stop; {
			collision := schedule == "collision" && id == parent && cursor != from[id]
			history, rev, next := readLegacyHistory(t, ctx, c, id, cursor, collision, false)
			if equal && id == parent {
				var events []int64
				var rejected *h.HistoryEvent
				for _, ev := range history.Events {
					if a := ev.GetWorkflowExecutionSignaledEventAttributes(); a.GetSignalName() == "propagation-complete" {
						var ack d.PropagationCompletionInfo
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &ack))
						require.Equal(t, int64(3), ack.RevisionNumber)
						received = append(received, ack.BuildId)
						events = append(events, ev.EventId)
					}
					if a := ev.GetWorkflowTaskFailedEventAttributes(); a != nil {
						require.True(t, collision)
						require.Equal(t, e.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND, a.Cause)
						require.Equal(t, identity, a.Identity)
						require.Len(t, events, 1)
						require.Nil(t, rejected)
						rejected = ev
						failures++
					}
				}
				if len(events) > 0 {
					runs++
					require.Equal(t, 2, rev)
					last := history.Events[len(history.Events)-1]
					var args d.WorkerDeploymentWorkflowArgs
					require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(last.GetWorkflowExecutionContinuedAsNewEventAttributes().GetInput(), &args))
					require.True(t, proto.Equal(protected.RoutingConfig, args.State.RoutingConfig))
					require.Len(t, args.State.PropagatingRevisions, 2-len(received))
					if collision {
						require.Len(t, events, 2)
						require.NotNil(t, rejected)
						require.Less(t, events[0], rejected.GetWorkflowTaskFailedEventAttributes().StartedEventId)
						require.Equal(t, rejected.EventId+1, events[1])
						recovered := 0
						for _, ev := range history.Events {
							if a := ev.GetWorkflowTaskCompletedEventAttributes(); a != nil && ev.EventId > events[1] {
								require.Equal(t, identity, a.Identity)
								recovered++
							}
						}
						require.Equal(t, 1, recovered)
						t.Logf("legacy collision first=%d rejection=%d second=%d close=%d", events[0], rejected.EventId, events[1], last.EventId)
					} else {
						require.Len(t, events, 1)
						if runs == 1 {
							require.NotNil(t, args.State.PropagatingRevisions[oldBuild])
						}
					}
				}
			}
			require.NotEmpty(t, next)
			require.Equal(t, cursor == from[id], rev == 1)
			require.Contains(t, []int{1, 2}, rev)
			var activities, signals, written []string
			for _, ev := range history.Events {
				require.Nil(t, ev.GetSignalExternalWorkflowExecutionFailedEventAttributes())
				if a := ev.GetActivityTaskStartedEventAttributes(); a != nil {
					require.Equal(t, identity, a.Identity)
					require.Equal(t, int32(1), a.Attempt)
				}
				if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
					activities = append(activities, a.ActivityType.Name)
					switch a.ActivityType.Name {
					case "IsVersionMissingTaskQueues":
						var req d.IsVersionMissingTaskQueuesArgs
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						require.Equal(t, "provider.current", req.PrevCurrentVersion)
						require.Equal(t, "provider.next", req.NewCurrentVersion)
						queueChecks++
					case "SyncWorkerDeploymentVersion":
						var req d.SyncVersionStateActivityArgs
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						require.True(t, proto.Equal(protected.RoutingConfig, req.UpdateArgs.RoutingConfig))
						u, err := uuid.Parse(req.RequestId)
						require.NoError(t, err)
						require.Equal(t, uuid.Version(4), u.Version())
						requests = append(requests, req.RequestId)
						targets = append(targets, req.Version)
					case "SyncDeploymentVersionUserData":
						var req d.SyncDeploymentVersionUserDataRequest
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						for _, entry := range req.Sync {
							written = append(written, entry.Name)
						}
						if rev == 1 {
							require.True(t, proto.Equal(protected.RoutingConfig, req.UpdateRoutingConfig))
							require.Zero(t, req.UpsertVersionData.RevisionNumber)
						}
					}
				}
				if a := ev.GetSignalExternalWorkflowExecutionInitiatedEventAttributes(); a != nil {
					require.Equal(t, parent, a.WorkflowExecution.WorkflowId)
					signals = append(signals, a.SignalName)
					if a.SignalName == "propagation-complete" {
						var ack d.PropagationCompletionInfo
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &ack))
						require.Equal(t, int64(3), ack.RevisionNumber)
						acknowledgements = append(acknowledgements, ack.BuildId)
					}
				}
				if a := ev.GetWorkflowExecutionContinuedAsNewEventAttributes(); a != nil {
					require.Equal(t, identity, history.Events[a.WorkflowTaskCompletedEventId-1].GetWorkflowTaskCompletedEventAttributes().GetIdentity())
				}
			}
			if rev == 1 {
				switch id {
				case parent:
					require.Equal(t, []string{"IsVersionMissingTaskQueues", "SyncWorkerDeploymentVersion", "SyncWorkerDeploymentVersion"}, activities)
				case outgoing, incoming:
					want := families
					if id == incoming {
						want = nextQueues
					}
					require.ElementsMatch(t, want, written)
					write, check := "SyncDeploymentVersionUserData", "CheckWorkerDeploymentUserDataPropagation"
					if len(want) > 25 {
						require.Equal(t, []string{write, write, check, check}, activities)
					} else {
						require.Equal(t, []string{write, check}, activities)
					}
					require.Equal(t, []string{"sync-version-summary", "propagation-complete"}, signals)
				case unchanged:
					require.Empty(t, activities)
					require.Empty(t, signals)
				}
			}
			data, err := proto.Marshal(history)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("legacy-%d.pb", len(manifest))), data, 0600))
			manifest = append(manifest, id)
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(evictionParent, workflow.RegisterOptions{Name: wd.WorkerDeploymentWorkflowType})
			replayer.RegisterWorkflowWithOptions(demotionVersion, workflow.RegisterOptions{Name: wd.WorkerDeploymentVersionWorkflowType})
			require.NoError(t, replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), history))
			t.Logf("replay id=%s run=%s logic=%d activities=%v signals=%v", id, cursor, rev, activities, signals)
			cursor = next
		}
	}
	if equal {
		require.Equal(t, []string{"next", oldBuild}, received)
		if schedule == "collision" {
			require.Equal(t, 1, failures)
			require.Equal(t, 1, runs)
		} else {
			require.Zero(t, failures)
			require.Equal(t, 2, runs)
		}
		t.Logf("verified legacy acknowledgements schedule=%s failures=%d runs=%d", schedule, failures, runs)
	}
	require.Equal(t, 1, queueChecks)
	require.Equal(t, []string{"provider.next", "provider." + oldBuild}, targets)
	require.NotEqual(t, requests[0], requests[1])
	require.ElementsMatch(t, []string{"next", oldBuild}, acknowledgements)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "routing-ids"), []byte(strings.Join(manifest, "\n")+"\n"), 0600))
	t.Logf("verified legacy switch owner=%s role=%s protected=2 drained=true histories=%d", owner, role, len(manifest))
}

func legacyDrain() bool {
	return strings.HasPrefix(os.Getenv("DEPLOYMENT_LEGACY_SWITCH"), "drain-")
}

func legacyLimit(ns string) []byte {
	return []byte(fmt.Sprintf("matching.maxVersionsInDeployment:\n  - value: 3\n    constraints:\n      namespace: %s\n", ns))
}

func legacyRegistration(build, queue string) *d.RegisterWorkerInWorkerDeploymentArgs {
	return &d.RegisterWorkerInWorkerDeploymentArgs{
		Version:       &d.WorkerDeploymentVersion{DeploymentName: "provider", BuildId: build},
		TaskQueueName: queue, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW, MaxTaskQueues: 100,
	}
}

func checkLegacyDrain(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, services map[string]string, owner, ns, nsID string, queues matching.MatchingServiceClient, families []string, state func() *d.WorkerDeploymentLocalState, update func(string, any, any)) {
	t.Helper()
	role := os.Getenv("DEPLOYMENT_LEGACY_SWITCH")
	public := strings.HasPrefix(role, "drain-public-")
	direct := role == "drain-direct" || public
	operator := "legacy-operator"
	frontend := os.Getenv("FRONTEND_IMPL")
	if public {
		operator = "operator"
	}
	parent := wd.GenerateDeploymentWorkflowID("provider")
	old := wd.GenerateVersionWorkflowID("provider", "current")
	held, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: "legacy-pin", TaskQueue: families[0],
		VersioningOverride: &client.PinnedVersioningOverride{Version: worker.WorkerDeploymentVersion{DeploymentName: "provider", BuildID: "current"}},
	}, providerTask)
	require.NoError(t, err)
	visible := func(n int64) {
		require.Eventually(t, func() bool {
			r, err := c.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
				Namespace: ns, Query: "TemporalWorkerDeploymentVersion = 'provider:current' AND TemporalWorkflowVersioningBehavior = 'Pinned' AND ExecutionStatus = 'Running'",
			})
			return err == nil && r.Count == n
		}, 30*time.Second, time.Second)
	}
	visible(1)
	var result d.SetCurrentVersionResponse
	update(wd.SetCurrentVersion, &d.SetCurrentVersionArgs{Version: "provider.next", Identity: "routing-operator", ConflictToken: state().ConflictToken}, &result)
	require.Equal(t, "provider.current", result.PreviousVersion)
	const draining = e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING
	const drained = e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED
	check := func(status e.WorkerDeploymentVersionStatus) {
		t.Helper()
		count := 3
		if direct && status == e.WORKER_DEPLOYMENT_VERSION_STATUS_UNSPECIFIED {
			count = 2
		}
		require.Eventually(t, func() bool {
			s := state()
			rc := s.RoutingConfig
			if len(s.Versions) != count || len(s.PropagatingRevisions) != 0 || rc.CurrentVersion != "provider.next" || rc.RampingVersion != "provider.build" || rc.RampingVersionPercentage != 25 || rc.RevisionNumber != 3 ||
				s.Versions["provider.current"].GetStatus() != status || s.Versions["provider.next"].GetStatus() != e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT || s.Versions["provider.build"].GetStatus() != e.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING {
				return false
			}
			for _, q := range families {
				r, err := queues.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: nsID, TaskQueue: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
				stored := r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()["provider"]
				if err != nil || (count == 2 && stored.GetVersions()["current"] != nil) || !proto.Equal(rc, stored.GetRoutingConfig()) || stored.GetVersions()["current"].GetStatus() != status || stored.GetVersions()["next"].GetStatus() != e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT || stored.GetVersions()["build"].GetStatus() != e.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING {
					return false
				}
			}
			return true
		}, 45*time.Second, time.Second)
	}
	check(draining)
	run := func(id string) string {
		desc, err := c.DescribeWorkflowExecution(ctx, id, "")
		require.NoError(t, err)
		return desc.WorkflowExecutionInfo.Execution.RunId
	}
	start := map[string]string{parent: run(parent), old: run(old)}
	first := map[string]string{parent: stateFirstRun(t, ctx, c, parent), old: stateFirstRun(t, ctx, c, old)}
	naturalDrain(t, ctx, c, old, func() {}, e.VERSION_DRAINAGE_STATUS_DRAINING)
	require.Eventually(t, func() bool {
		info := state().Versions["provider.current"].GetDrainageInfo()
		return info.GetLastCheckedTime() != nil && !proto.Equal(info.GetLastCheckedTime(), info.GetLastChangedTime()) && run(old) != start[old]
	}, 30*time.Second, time.Second)
	visible(1)
	var identity string
	takeover := func() {
		for _, id := range []string{parent, old} {
			_, rev, next := legacyHistory(t, ctx, c, id, run(id))
			require.Equal(t, 1, rev)
			require.Empty(t, next)
		}
		identity = replaceLegacyWorker(t, ctx, servers, services, owner, ns)
	}
	if role == "drain-deny" {
		takeover()
	}
	before := run(old)
	u, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: parent, UpdateName: wd.RegisterWorkerInWorkerDeployment, Args: []any{legacyRegistration("blocked", "blocked")}, WaitForStage: client.WorkflowUpdateStageCompleted})
	if err == nil {
		err = u.Get(ctx, nil)
	}
	require.ErrorContains(t, err, "maximum number of versions (3)")
	require.Eventually(t, func() bool { return run(old) != before }, 30*time.Second, time.Second)
	check(draining)
	visible(1)
	require.NoError(t, c.TerminateWorkflow(ctx, held.GetID(), held.GetRunID(), "release legacy pin"))
	visible(0)
	activityOwner := naturalDrain(t, ctx, c, old, func() {
		if role == "drain-refresh" {
			takeover()
		}
	}, e.VERSION_DRAINAGE_STATUS_DRAINED)
	if !direct {
		require.Equal(t, identity, activityOwner)
	}
	check(drained)
	directRuns := map[string]string{}
	var lostID, retryID string
	if direct {
		// Wait for both drained snapshots to be carried into fresh Go runs
		// before changing the revision getter or replacing the Worker.
		for _, id := range []string{parent, old} {
			require.Eventually(t, func() bool {
				cursor := run(id)
				hist, rev, next := legacyHistory(t, ctx, c, id, cursor)
				if rev != 1 || next != "" {
					return false
				}
				input := hist.Events[0].GetWorkflowExecutionStartedEventAttributes().Input
				directRuns[id] = cursor
				if id == parent {
					var args d.WorkerDeploymentWorkflowArgs
					require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(input, &args))
					return args.State.Versions["provider.current"].GetStatus() == drained
				}
				var args d.WorkerDeploymentVersionWorkflowArgs
				require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(input, &args))
				return args.VersionState.Status == drained && args.VersionState.GetDrainageInfo().GetStatus() == e.VERSION_DRAINAGE_STATUS_DRAINED
			}, 30*time.Second, time.Second)
		}
		takeover()
		if public {
			before := servers.PIDs()
			if frontend == cluster.Rust {
				require.NoError(t, servers.StopService("frontend"))
				services["frontend"] = frontend
				require.NoError(t, servers.StartService(ctx, "frontend"))
				require.NotEqual(t, before["frontend"], servers.PIDs()["frontend"])
			}
			for _, service := range []string{"history", "matching", "worker"} {
				require.Equal(t, before[service], servers.PIDs()[service])
			}
			path, err := verifiedExecutable(servers.PIDs()["frontend"], frontend)
			require.NoError(t, err)
			t.Logf("public legacy frontend=%s pid=%d binary=%s", frontend, servers.PIDs()["frontend"], path)
			require.Eventually(t, func() bool {
				_, err := c.DescribeWorkflowExecution(ctx, parent, directRuns[parent])
				return err == nil
			}, 30*time.Second, time.Second)
		}
		protected := state()
		for _, key := range []string{"provider.next", "provider.build"} {
			var err error
			if public {
				id := wd.GenerateVersionWorkflowID("provider", strings.TrimPrefix(key, "provider."))
				active := run(id)
				err = deletePublicVersion(t, ctx, c, ns, "provider", key)
				var denied *serviceerror.FailedPrecondition
				require.ErrorAs(t, err, &denied)
				desc, describeErr := c.DescribeWorkflowExecution(ctx, id, "")
				require.NoError(t, describeErr)
				require.Equal(t, active, desc.WorkflowExecutionInfo.Execution.RunId)
				require.Equal(t, e.WORKFLOW_EXECUTION_STATUS_RUNNING, desc.WorkflowExecutionInfo.Status)
				t.Logf("public legacy protected=%s reason=%s", key, denied.Message)
			} else {
				var u client.WorkflowUpdateHandle
				u, err = c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: parent, UpdateName: wd.DeleteVersion, WaitForStage: client.WorkflowUpdateStageCompleted,
					Args: []any{&d.DeleteVersionArgs{Identity: operator, Version: key}}})
				if err == nil {
					err = u.Get(ctx, nil)
				}
			}
			require.ErrorContains(t, err, "current or ramping")
			require.True(t, proto.Equal(protected, state()))
		}
		for id, cursor := range directRuns {
			require.Equal(t, cursor, run(id))
		}
		if public && os.Getenv("DEPLOYMENT_DELETE_LOSS") == "1" {
			lostID, retryID = retryLegacyDelete(t, ctx, c, servers, services, ns, nsID, parent, directRuns[parent], old, directRuns[old], os.Getenv("DEPLOYMENT_FRESH_RETRY") == "1")
		} else if public {
			require.NoError(t, deletePublicVersion(t, ctx, c, ns, "provider", "provider.current"))
		} else {
			update(wd.DeleteVersion, &d.DeleteVersionArgs{Identity: operator, Version: "provider.current"}, nil)
		}
	} else {
		update(wd.RegisterWorkerInWorkerDeployment, legacyRegistration("after-drain", "after-drain"), nil)
	}
	require.NoError(t, c.GetWorkflow(ctx, old, "").Get(ctx, nil))
	check(e.WORKER_DEPLOYMENT_VERSION_STATUS_UNSPECIFIED)
	require.NotContains(t, state().Versions, "provider.current")
	if direct {
		require.Equal(t, operator, state().LastModifierIdentity)
		if public {
			closed := func() int64 {
				desc, err := c.DescribeWorkflowExecution(ctx, old, "")
				require.NoError(t, err)
				info := desc.WorkflowExecutionInfo
				require.Equal(t, e.WORKFLOW_EXECUTION_STATUS_COMPLETED, info.Status)
				require.Equal(t, directRuns[old], info.Execution.RunId)
				return info.HistoryLength
			}
			length := closed()
			snapshot := state()
			if lostID != "" {
				for _, key := range []string{"provider.next", "provider.build"} {
					err := deletePublicVersion(t, ctx, c, ns, "provider", key)
					var denied *serviceerror.FailedPrecondition
					require.ErrorAs(t, err, &denied)
					require.ErrorContains(t, err, "current or ramping")
				}
			}
			require.NoError(t, deletePublicVersion(t, ctx, c, ns, "provider", "provider.current"))
			require.Equal(t, length, closed())
			require.True(t, proto.Equal(snapshot, state()))
			check(e.WORKER_DEPLOYMENT_VERSION_STATUS_UNSPECIFIED)
		}
	} else {
		require.Contains(t, state().Versions, "provider.after-drain")
		require.Eventually(t, func() bool {
			r, err := queues.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: nsID, TaskQueue: "after-drain", TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
			return err == nil && r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()["provider"].GetVersions()["after-drain"] != nil
		}, 30*time.Second, time.Second)

	}

	var manifest []string
	var attempts, denials, checks int
	for _, id := range []string{parent, old} {
		require.Equal(t, first[id], stateFirstRun(t, ctx, c, id))
		stop := ""
		if id == parent {
			require.Eventually(t, func() bool {
				stop = run(id)
				hist, rev, next := legacyHistory(t, ctx, c, id, stop)
				var args d.WorkerDeploymentWorkflowArgs
				require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(hist.Events[0].GetWorkflowExecutionStartedEventAttributes().Input, &args))
				if direct {
					return rev == 2 && next == "" && args.State.Versions["provider.current"] == nil && args.State.LastModifierIdentity == operator
				}
				return rev == 2 && next == "" && args.State.Versions["provider.after-drain"] != nil
			}, 30*time.Second, time.Second)
		}
		for cursor := start[id]; cursor != stop; {
			hist, rev, next := readLegacyHistory(t, ctx, c, id, cursor, false, true)
			isDirect := direct && cursor == directRuns[id]
			if isDirect && id == parent && lostID != "" {
				want := []string{lostID}
				if retryID != "" {
					want = append(want, retryID)
				}
				accepted := map[string]int64{}
				var completed []string
				for _, ev := range hist.Events {
					if a := ev.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil {
						uid := a.GetAcceptedRequest().GetMeta().GetUpdateId()
						require.Contains(t, want, uid)
						require.NotContains(t, accepted, uid)
						require.Empty(t, completed)
						accepted[uid] = ev.EventId
					}
					if a := ev.GetWorkflowExecutionUpdateCompletedEventAttributes(); a != nil {
						uid := a.GetMeta().GetUpdateId()
						require.Contains(t, accepted, uid)
						require.Equal(t, accepted[uid], a.AcceptedEventId)
						if uid == lostID {
							require.NotNil(t, a.GetOutcome().GetSuccess())
						} else {
							failure := a.GetOutcome().GetFailure()
							require.Equal(t, "Version not found in deployment", failure.GetApplicationFailureInfo().GetType())
							require.Equal(t, "version not found in deployment", failure.GetMessage())
							t.Logf("fresh retry internal=%s public=success", failure.GetApplicationFailureInfo().GetType())
						}
						completed = append(completed, uid)
					}
				}
				require.Equal(t, want, completed)
			}
			var activities []string
			var deletion int64
			for _, ev := range hist.Events {
				if a := ev.GetActivityTaskStartedEventAttributes(); a != nil {
					require.Equal(t, int32(1), a.Attempt)
					if isDirect {
						require.Equal(t, identity, a.Identity)
					}
				}
				if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
					activities = append(activities, a.ActivityType.Name)
					switch a.ActivityType.Name {
					case "DeleteWorkerDeploymentVersion":
						var req d.DeleteVersionActivityArgs
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						require.Equal(t, "provider.current", req.Version)
						if isDirect {
							require.Equal(t, operator, req.Identity)
							require.True(t, req.AsyncPropagation)
						} else {
							require.Equal(t, "try-delete-for-add-version", req.Identity)
						}
						require.False(t, req.SkipDrainage)
						attempts++
						deletion = ev.EventId
						if attempts == 1 {
							require.Equal(t, 1, rev)
						}
					case "GetVersionDrainageStatus":
						checks++
						if checks == 1 || role == "drain-refresh" || direct {
							require.Equal(t, 1, rev)
						} else {
							require.Equal(t, 2, rev)
						}
					case "SyncDeploymentVersionUserData":
						var req d.SyncDeploymentVersionUserDataRequest
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						if isDirect {
							require.True(t, req.ForgetVersion)
							require.Equal(t, "current", req.Version.BuildId)
							var names []string
							for _, entry := range req.Sync {
								names = append(names, entry.Name)
							}
							require.ElementsMatch(t, families, names)
						}
						if rev == 1 && req.UpsertVersionData != nil {
							require.Zero(t, req.UpsertVersionData.RevisionNumber)
						}
					}
				}
				if a := ev.GetActivityTaskFailedEventAttributes(); a != nil {
					require.NotZero(t, deletion)
					require.Equal(t, deletion, a.ScheduledEventId)
					require.Equal(t, "errVersionIsDraining", a.Failure.GetApplicationFailureInfo().GetType())
					denials++
				}
			}
			if isDirect {
				require.Equal(t, 1, rev)
				if id == parent {
					require.Equal(t, []string{"DeleteWorkerDeploymentVersion"}, activities)
					require.Equal(t, stop, next)
				} else {
					require.Equal(t, []string{"CheckIfTaskQueuesHavePollers", "DeleteWorkerControllerInstance", "SyncDeploymentVersionUserData", "CheckWorkerDeploymentUserDataPropagation"}, activities)
					require.NotNil(t, hist.Events[len(hist.Events)-1].GetWorkflowExecutionCompletedEventAttributes())
				}
				delete(directRuns, id)
			}
			data, err := proto.Marshal(hist)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("legacy-%d.pb", len(manifest))), data, 0600))
			manifest = append(manifest, id)
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(evictionParent, workflow.RegisterOptions{Name: wd.WorkerDeploymentWorkflowType})
			replayer.RegisterWorkflowWithOptions(demotionVersion, workflow.RegisterOptions{Name: wd.WorkerDeploymentVersionWorkflowType})
			require.NoError(t, replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
			t.Logf("legacy drainage replay id=%s run=%s revision=%d", id, cursor, rev)
			cursor = next
		}
	}
	require.Equal(t, 2, attempts)
	require.Equal(t, 1, denials)
	require.Equal(t, 2, checks)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "routing-ids"), []byte(strings.Join(manifest, "\n")+"\n"), 0600))
	if direct {
		require.Empty(t, directRuns)
		if public {
			t.Logf("verified legacy public deletion owner=%s frontend=%s revision=1 protected=next,build retry=unchanged histories=%d", owner, frontend, len(manifest))
			return
		}
		t.Logf("verified direct legacy deletion owner=%s revision=1 protected=next,build histories=%d", owner, len(manifest))
		return
	}
	t.Logf("verified legacy drainage owner=%s role=%s pins=1,0 evicted=current protected=next,build histories=%d", owner, role, len(manifest))
}
