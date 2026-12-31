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

func checkEviction(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, services map[string]string, queues matching.MatchingServiceClient, nsID string, state func() *d.WorkerDeploymentLocalState, poll func(string, string) worker.Worker, check func(string, e.WorkerDeploymentVersionStatus, int64)) {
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
	register := func(build string) error {
		return update(wd.RegisterWorkerInWorkerDeployment, &d.RegisterWorkerInWorkerDeploymentArgs{
			Version:       &d.WorkerDeploymentVersion{DeploymentName: name, BuildId: build},
			TaskQueueName: "queue-" + build, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW, MaxTaskQueues: 10,
		})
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
	require.NoError(t, register("new"))
	closed("old")
	membership("new", true)
	assertMembers("new", true)
	replay()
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
	defer poll("queue-last", "last").Stop()
	membership("last", true)
	require.ErrorContains(t, register("blocked"), "maximum number of versions (3)")
	assertMembers("last", false)
	membership("blocked", false)
	var attempted []string
	replayed := 0
	for cursor := run; cursor != ""; {
		it := c.GetWorkflowHistory(ctx, parent, cursor, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var history h.History
		before := len(attempted)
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
	require.Equal(t, 3, replayed)
	require.Equal(t, []string{"provider.busy", "provider.old", "provider.busy", "provider.new", "provider.busy", "provider.last"}, attempted)
	t.Log("verified eviction limit=3 protected=ramping,current,pollers evicted=old,new replay=2")
}

func evictionParent(ctx workflow.Context, args *d.WorkerDeploymentWorkflowArgs) error {
	return wd.Workflow(ctx, func() wd.DeploymentWorkflowVersion {
		return wd.VersionDataRevisionNumber
	}, func() int { return 100 }, func() bool { return false }, args)
}
