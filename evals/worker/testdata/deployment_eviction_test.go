package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	deploymentpb "go.temporal.io/api/deployment/v1"
	e "go.temporal.io/api/enums/v1"
	h "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	wci "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	d "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/sdk"
	wd "go.temporal.io/server/service/worker/workerdeployment"
	"google.golang.org/protobuf/proto"
)

func checkEviction(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, services map[string]string, queues matching.MatchingServiceClient, ns, nsID string, state func() *d.WorkerDeploymentLocalState, poll func(string, string) worker.Worker, check func(string, e.WorkerDeploymentVersionStatus, int64), swap *deletionSwap) {
	t.Helper()
	const name, key = "provider", "provider.build"
	parent := wd.GenerateDeploymentWorkflowID(name)
	update := func(method string, args any) error {
		u, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: parent, UpdateName: method, Args: []any{args}, WaitForStage: client.WorkflowUpdateStageCompleted})
		if err != nil {
			return err
		}
		return u.Get(ctx, nil)
	}
	registration := func(build string) *d.RegisterWorkerInWorkerDeploymentArgs {
		return &d.RegisterWorkerInWorkerDeploymentArgs{
			Version:       &d.WorkerDeploymentVersion{DeploymentName: name, BuildId: build},
			TaskQueueName: "queue-" + build, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW, MaxTaskQueues: 10,
		}
	}
	register := func(build string) error {
		return update(wd.RegisterWorkerInWorkerDeployment, registration(build))
	}
	membership := func(build string, want bool) {
		require.Eventually(t, func() bool {
			r, err := queues.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: nsID, TaskQueue: "queue-" + build, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
			stored := r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[name]
			return err == nil && (stored.GetVersions()[build] != nil) == want
		}, 30*time.Second, 250*time.Millisecond)
	}
	closed := func(build string) {
		id := wd.GenerateVersionWorkflowID(name, build)
		require.NoError(t, c.GetWorkflow(ctx, id, "").Get(ctx, nil))
		membership(build, false)
		require.NotContains(t, state().Versions, name+"."+build)
	}
	first, err := c.DescribeWorkflowExecution(ctx, parent, "")
	require.NoError(t, err)
	run := first.WorkflowExecutionInfo.FirstRunId
	replay := func() {
		before := servers.PIDs()["worker"]
		require.NoError(t, servers.StopService("worker"))
		if services["worker"] == cluster.Go {
			services["worker"] = cluster.Rust
		} else {
			services["worker"] = cluster.Go
		}
		require.NoError(t, servers.StartService(ctx, "worker"))
		pid := servers.PIDs()["worker"]
		require.NotEqual(t, before, pid)
		path, err := verifiedExecutable(pid, services["worker"])
		require.NoError(t, err)
		info, err := c.DescribeWorkflowExecution(ctx, parent, "")
		require.NoError(t, err)
		require.Equal(t, run, info.WorkflowExecutionInfo.FirstRunId)
		t.Logf("replay run=%s pid=%d binary=%s", run, pid, path)
	}
	assertMembers := func(third string, ramping bool) {
		s := state()
		require.Len(t, s.Versions, 3)
		for _, id := range []string{key, "provider.busy", "provider." + third} {
			require.Contains(t, s.Versions, id)
		}
		require.Equal(t, "operator", s.LastModifierIdentity)
		if ramping {
			require.Equal(t, key, s.RoutingConfig.RampingVersion)
			require.Equal(t, float32(25), s.RoutingConfig.RampingVersionPercentage)
		} else {
			require.Equal(t, key, s.RoutingConfig.CurrentVersion)
			require.Empty(t, s.RoutingConfig.RampingVersion)
		}
	}
	require.NoError(t, update(wd.SetRampingVersion, &d.SetRampingVersionArgs{Version: key, Percentage: 25, Identity: "operator", ConflictToken: state().ConflictToken}))
	check("provider-a", e.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING, 1)
	defer poll("queue-busy", "busy").Stop()
	membership("busy", true)
	require.NoError(t, register("old"))
	membership("old", true)
	assertMembers("old", true)
	if swap == nil {
		require.NoError(t, register("new"))
	} else {
		const cq = "eval-eviction-controller"
		cw := worker.New(c, cq, worker.Options{Interceptors: []interceptor.WorkerInterceptor{&deletionGate{}}})
		cw.RegisterWorkflowWithOptions(spareController, workflow.RegisterOptions{Name: wci.WorkerControllerInstanceWorkflowType})
		require.NoError(t, cw.Start())
		defer cw.Stop()
		controllerID := wciclient.GenerateWorkerControllerInstanceWorkflowID(&deploymentpb.WorkerDeploymentVersion{DeploymentName: name, BuildId: "old"})
		spec := &wci.WorkerControllerInstanceSpec{ScalingGroupSpecs: map[string]wci.ScalingGroupSpec{"primary": {TaskTypes: []e.TaskQueueType{e.TASK_QUEUE_TYPE_WORKFLOW}, Compute: wci.ComputeProviderSpec{ProviderType: wci.ComputeProviderTypeTestInvoke}}}}
		cr, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: controllerID, TaskQueue: cq}, wci.WorkerControllerInstanceWorkflowType, &wci.WorkerControllerInstanceWorkflowArgs{
			NamespaceName: ns, NamespaceId: nsID, DeploymentName: name, BuildId: "old",
			State: &wci.WorkerControllerInstanceLocalState{Spec: spec, ValidationStatus: wci.NewValidationStatusSuccess(time.Now().UTC())},
		})
		require.NoError(t, err)
		_, err = c.QueryWorkflow(ctx, controllerID, cr.GetRunID(), wci.QueryDescribeWorkerControllerInstance)
		require.NoError(t, err)
		var accepted client.WorkflowUpdateHandle
		swap.interruptRequest(t, ctx, c, ns, wd.GenerateVersionWorkflowID(name, "old"), cr, func(request context.Context) error {
			handle, err := c.UpdateWorkflow(request, client.UpdateWorkflowOptions{WorkflowID: parent, UpdateName: wd.RegisterWorkerInWorkerDeployment, Args: []any{registration("new")}, WaitForStage: client.WorkflowUpdateStageAccepted})
			if err != nil {
				return err
			}
			accepted = handle
			return handle.Get(request, nil)
		})
		// interruptRequest has joined the submitting goroutine. Resume the
		// original accepted update without issuing another registration.
		require.NotNil(t, accepted)
		require.NoError(t, accepted.Get(ctx, nil))
		require.Equal(t, run, stateFirstRun(t, ctx, c, parent))
	}
	closed("old")
	membership("new", true)
	assertMembers("new", true)
	if swap == nil {
		replay()
	}
	assertMembers("new", true)
	require.NoError(t, update(wd.SetCurrentVersion, &d.SetCurrentVersionArgs{Version: key, Identity: "operator", ConflictToken: state().ConflictToken}))
	check("provider-a", e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, 2)
	create := &d.CreateWorkerDeploymentVersionArgs{Version: "provider.last", RequestId: uuid.NewString(), Identity: "operator"}
	require.NoError(t, update(wd.CreateWorkerDeploymentVersion, create))
	closed("new")
	assertMembers("last", false)
	replay()
	assertMembers("last", false)
	require.NoError(t, update(wd.CreateWorkerDeploymentVersion, create))
	if swap == nil {
		defer poll("queue-last", "last").Stop()
	} else {
		require.NoError(t, register("last"))
		membership("last", true)
		require.NoError(t, c.SignalWorkflow(ctx, wd.GenerateVersionWorkflowID(name, "last"), "", wd.ReactivateVersionSignalName, nil))
		require.Eventually(t, func() bool {
			return state().Versions["provider.last"].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING
		}, 30*time.Second, 250*time.Millisecond)
	}
	membership("last", true)
	pinned := os.Getenv("DEPLOYMENT_PINNED") == "1"
	var target client.WorkflowRun
	visible := func(count int64) {
		t.Helper()
		require.Eventually(t, func() bool {
			result, err := c.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
				Namespace: ns, Query: "TemporalWorkerDeploymentVersion = 'provider:last' AND TemporalWorkflowVersioningBehavior = 'Pinned' AND ExecutionStatus = 'Running'",
			})
			return err == nil && result.Count == count
		}, 30*time.Second, 250*time.Millisecond)
		t.Logf("provider:last running pinned count=%d", count)
	}
	lastID := wd.GenerateVersionWorkflowID(name, "last")
	swaps := 2
	if pinned {
		// Never poll this queue. A poller would independently prevent eviction.
		target, err = c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: "held-pinned", TaskQueue: "queue-last",
			VersioningOverride: &client.PinnedVersioningOverride{Version: worker.WorkerDeploymentVersion{DeploymentName: name, BuildID: "last"}},
		}, providerTask)
		require.NoError(t, err)
		visible(1)
		naturalDrain(t, ctx, c, lastID, replay, e.VERSION_DRAINAGE_STATUS_DRAINING)
		swaps++
		require.Eventually(t, func() bool {
			s := state().Versions["provider.last"]
			info := s.GetDrainageInfo()
			return s.GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING && info.GetLastCheckedTime() != nil &&
				!proto.Equal(info.GetLastCheckedTime(), info.GetLastChangedTime())
		}, 30*time.Second, time.Second)
		visible(1)
	}
	require.ErrorContains(t, register("blocked"), "maximum number of versions (3)")
	assertMembers("last", false)
	membership("blocked", false)
	want := []string{"provider.busy", "provider.old", "provider.busy", "provider.new", "provider.busy", "provider.last"}
	if swap != nil {
		require.Equal(t, e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, state().Versions["provider.last"].GetStatus())
		membership("last", true)
		if pinned {
			visible(1)
			require.NoError(t, c.TerminateWorkflow(ctx, target.GetID(), target.GetRunID(), "release pinned version"))
			visible(0)
		}
		naturalDrain(t, ctx, c, lastID, replay, e.VERSION_DRAINAGE_STATUS_DRAINED)
		swaps++
		if pinned {
			t.Log("verified pinned refresh counts=1,0 denied=draining")
		}
		require.Eventually(t, func() bool {
			r, err := queues.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: nsID, TaskQueue: "queue-last", TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
			stored := r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[name]
			return err == nil && stored.GetVersions()["last"].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED
		}, 30*time.Second, 250*time.Millisecond)
		require.Eventually(t, func() bool {
			return state().Versions["provider.last"].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED
		}, 30*time.Second, time.Second)
		assertMembers("last", false)
		require.NoError(t, register("after-drain"))
		closed("last")
		membership("after-drain", true)
		membership("busy", true)
		check("provider-a", e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, 2)
		assertMembers("after-drain", false)
		want = append(want, "provider.busy", "provider.last")
		t.Log("verified natural drainage matching=drained evicted=last protected=current,busy")
	}
	var attempted []string
	drainingDenied := false
	replayed := 0
	for cursor := run; cursor != ""; {
		it := c.GetWorkflowHistory(ctx, parent, cursor, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var history h.History
		before := len(attempted)
		var lastDelete int64
		cursor = ""
		for it.HasNext() {
			event, err := it.Next()
			require.NoError(t, err)
			history.Events = append(history.Events, event)
			require.Nil(t, event.GetWorkflowTaskFailedEventAttributes())
			if next := event.GetWorkflowExecutionContinuedAsNewEventAttributes(); next != nil {
				cursor = next.NewExecutionRunId
			}
			if a := event.GetActivityTaskScheduledEventAttributes(); a != nil && a.ActivityType.Name == "DeleteWorkerDeploymentVersion" {
				var del d.DeleteVersionActivityArgs
				require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &del))
				require.Equal(t, "try-delete-for-add-version", del.Identity)
				require.False(t, del.SkipDrainage)
				attempted = append(attempted, del.Version)
				if del.Version == "provider.last" {
					lastDelete = event.EventId
				}
			}
			if a := event.GetActivityTaskFailedEventAttributes(); swap != nil && a != nil && a.ScheduledEventId == lastDelete {
				require.Equal(t, "errVersionIsDraining", a.Failure.GetApplicationFailureInfo().GetType())
				require.Contains(t, a.Failure.Message, "cannot be deleted since it is draining")
				drainingDenied = true
			}
		}
		if len(attempted) == before {
			continue
		}
		replayer := worker.NewWorkflowReplayer()
		replayer.RegisterWorkflowWithOptions(evictionParent, workflow.RegisterOptions{Name: wd.WorkerDeploymentWorkflowType})
		require.NoError(t, replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), &history))
		data, err := proto.Marshal(&history)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("eviction-%d.pb", replayed)), data, 0600))
		replayed++
	}
	require.Equal(t, len(want)/2, replayed)
	if swap != nil {
		require.True(t, drainingDenied)
		t.Log("verified eviction crash=mid-delete resumed=original-update draining=protected")
	}
	require.Equal(t, want, attempted)
	t.Logf("verified eviction limit=3 protected=ramping,current,pollers evicted=old,new replay=%d", swaps)
}

func naturalDrain(t *testing.T, ctx context.Context, c client.Client, id string, takeover func(), expected e.VersionDrainageStatus) string {
	t.Helper()
	var run string
	var timer int64
	require.Eventually(t, func() bool {
		desc, err := c.DescribeWorkflowExecution(ctx, id, "")
		require.NoError(t, err)
		run = desc.WorkflowExecutionInfo.Execution.RunId
		it := c.GetWorkflowHistory(ctx, id, run, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for it.HasNext() {
			event, err := it.Next()
			require.NoError(t, err)
			if a := event.GetTimerStartedEventAttributes(); a != nil {
				require.Greater(t, a.StartToFireTimeout.AsDuration(), 2*time.Minute)
				require.LessOrEqual(t, a.StartToFireTimeout.AsDuration(), 3*time.Minute)
				timer = event.EventId
			}
			require.Nil(t, event.GetTimerFiredEventAttributes())
			require.Nil(t, event.GetWorkflowExecutionContinuedAsNewEventAttributes())
		}
		return timer != 0
	}, 30*time.Second, time.Second)
	t.Logf("pending drainage timer run=%s event=%d", run, timer)
	takeover()
	wait, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	it := c.GetWorkflowHistory(wait, id, run, true, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var fired, scheduled, started int64
	var owner string
	for it.HasNext() {
		event, err := it.Next()
		require.NoError(t, err)
		require.Nil(t, event.GetWorkflowTaskFailedEventAttributes())
		if a := event.GetTimerFiredEventAttributes(); a != nil && a.StartedEventId == timer {
			fired = event.EventId
		}
		if a := event.GetActivityTaskScheduledEventAttributes(); a != nil && a.ActivityType.Name == "GetVersionDrainageStatus" {
			require.NotZero(t, fired)
			require.Zero(t, scheduled)
			var version d.WorkerDeploymentVersion
			require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &version))
			require.Equal(t, "provider", version.DeploymentName)
			require.Equal(t, id, wd.GenerateVersionWorkflowID(version.DeploymentName, version.BuildId))
			scheduled = event.EventId
		}
		if a := event.GetActivityTaskStartedEventAttributes(); a != nil && a.ScheduledEventId == scheduled {
			require.Equal(t, int32(1), a.Attempt)
			started = event.EventId
			owner = a.Identity
			t.Logf("drainage activity owner=%s attempt=%d", a.Identity, a.Attempt)
		}
		if a := event.GetActivityTaskCompletedEventAttributes(); a != nil && a.ScheduledEventId == scheduled {
			require.NotZero(t, started)
			require.Equal(t, started, a.StartedEventId)
			var result deploymentpb.VersionDrainageInfo
			require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Result, &result))
			require.Equal(t, expected, result.Status)
			require.NotNil(t, result.LastCheckedTime)
			t.Logf("drainage result=%s checked=%s", result.Status, result.LastCheckedTime.AsTime())
			return owner
		}
	}
	t.Fatal("drainage run closed without a visibility result")
	return ""
}

func stateFirstRun(t *testing.T, ctx context.Context, c client.Client, id string) string {
	t.Helper()
	info, err := c.DescribeWorkflowExecution(ctx, id, "")
	require.NoError(t, err)
	return info.WorkflowExecutionInfo.FirstRunId
}

func evictionParent(ctx workflow.Context, args *d.WorkerDeploymentWorkflowArgs) error {
	return wd.Workflow(ctx, func() wd.DeploymentWorkflowVersion {
		return wd.VersionDataRevisionNumber
	}, func() int { return 100 }, func() bool { return false }, args)
}
