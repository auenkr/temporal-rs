package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	deploymentpb "go.temporal.io/api/deployment/v1"
	e "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	controller "go.temporal.io/auto-scaled-workers/wci/workflow"
	wci "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	d "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	wd "go.temporal.io/server/service/worker/workerdeployment"
)

func deletePublicVersion(t *testing.T, ctx context.Context, cli client.Client, ns, name, key string) error {
	t.Helper()
	require.True(t, strings.HasPrefix(ns, "evals-deployment-"))
	build, ok := strings.CutPrefix(key, name+".")
	require.True(t, ok)
	require.NotEmpty(t, build)
	return requestPublicDelete(ctx, cli, ns, name, build)
}

func requestPublicDelete(ctx context.Context, cli client.Client, ns, name, build string) error {
	resp, err := cli.WorkflowService().DeleteWorkerDeploymentVersion(ctx, &workflowservice.DeleteWorkerDeploymentVersionRequest{
		Namespace: ns, Identity: "operator", DeploymentVersion: &deploymentpb.WorkerDeploymentVersion{DeploymentName: name, BuildId: build},
	})
	if err == nil && resp == nil {
		return errors.New("missing public deletion response")
	}
	return err
}

func spareController(ctx workflow.Context, args *wci.WorkerControllerInstanceWorkflowArgs) error {
	return controller.Workflow(ctx, func() controller.WorkerControllerInstanceWorkflowVersion {
		return controller.CheckWorkerControllerEnabledVersion
	}, func() bool { return false }, func() int { return 100 }, func() time.Duration { return time.Hour }, args, &controller.Activities{})
}

func deleteSpares(t *testing.T, ctx context.Context, cli client.Client, queues matching.MatchingServiceClient, ns, nsID, name, parent string, remove func(string) error, state func() *d.WorkerDeploymentLocalState, swap *deletionSwap) {
	t.Helper()
	require.True(t, strings.HasPrefix(ns, "evals-deployment-"))
	const cq = "eval-delete-controller"
	options := worker.Options{}
	builds := []string{"absent", "attached"}
	if swap != nil {
		options.Interceptors = []interceptor.WorkerInterceptor{&deletionGate{}}
		builds = []string{"attached"}
	}
	cw := worker.New(cli, cq, options)
	cw.RegisterWorkflowWithOptions(spareController, workflow.RegisterOptions{Name: wci.WorkerControllerInstanceWorkflowType})
	require.NoError(t, cw.Start())
	defer cw.Stop()
	for _, build := range builds {
		q := "never-polled-" + build
		key := name + "." + build
		id := wd.GenerateVersionWorkflowID(name, build)
		// Submit the same update as Matching, without adding a poller.
		u, err := cli.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: parent, UpdateName: wd.RegisterWorkerInWorkerDeployment, Args: []any{&d.RegisterWorkerInWorkerDeploymentArgs{Version: &d.WorkerDeploymentVersion{DeploymentName: name, BuildId: build}, TaskQueueName: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW, MaxTaskQueues: 10}}, WaitForStage: client.WorkflowUpdateStageCompleted})
		require.NoError(t, err)
		require.NoError(t, u.Get(ctx, nil))
		present := func() bool {
			r, err := queues.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: nsID, TaskQueue: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
			require.NoError(t, err)
			return r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[name].GetVersions()[build] != nil
		}
		for deadline := time.Now().Add(45 * time.Second); !present(); {
			require.True(t, time.Now().Before(deadline), "missing registration")
			time.Sleep(150 * time.Millisecond)
		}
		require.Contains(t, state().Versions, key)
		var cr client.WorkflowRun
		if build == "attached" {
			controllerID := wciclient.GenerateWorkerControllerInstanceWorkflowID(&deploymentpb.WorkerDeploymentVersion{DeploymentName: name, BuildId: build})
			spec := &wci.WorkerControllerInstanceSpec{ScalingGroupSpecs: map[string]wci.ScalingGroupSpec{"primary": {TaskTypes: []e.TaskQueueType{e.TASK_QUEUE_TYPE_WORKFLOW}, Compute: wci.ComputeProviderSpec{ProviderType: wci.ComputeProviderTypeTestInvoke}}}}
			cr, err = cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: controllerID, TaskQueue: cq}, wci.WorkerControllerInstanceWorkflowType, &wci.WorkerControllerInstanceWorkflowArgs{NamespaceName: ns, NamespaceId: nsID, DeploymentName: name, BuildId: build, State: &wci.WorkerControllerInstanceLocalState{Spec: spec, ValidationStatus: wci.NewValidationStatusSuccess(time.Now().UTC())}})
			require.NoError(t, err)
			_, err = cli.QueryWorkflow(ctx, controllerID, cr.GetRunID(), wci.QueryDescribeWorkerControllerInstance)
			require.NoError(t, err)
		}
		if swap != nil {
			swap.interrupt(t, ctx, cli, ns, name, build, id, cr)
			for deadline := time.Now().Add(45 * time.Second); state().Versions[key] != nil; {
				require.True(t, time.Now().Before(deadline), "parent deletion stalled")
				time.Sleep(200 * time.Millisecond)
			}
		} else {
			require.NoError(t, remove(key))
		}
		require.NoError(t, cli.GetWorkflow(ctx, id, "").Get(ctx, nil))
		if cr != nil {
			require.NoError(t, cr.Get(ctx, nil))
		}
		require.False(t, present())
		require.NotContains(t, state().Versions, key)
		if os.Getenv("DEPLOYMENT_PUBLIC_DELETE") == "1" {
			closed := func() (string, int64) {
				r, err := cli.DescribeWorkflowExecution(ctx, id, "")
				require.NoError(t, err)
				info := r.WorkflowExecutionInfo
				require.Equal(t, e.WORKFLOW_EXECUTION_STATUS_COMPLETED, info.Status)
				return info.Execution.RunId, info.HistoryLength
			}
			run, n := closed()
			require.NoError(t, remove(key))
			again, m := closed()
			require.Equal(t, run, again)
			require.Equal(t, n, m)
			require.False(t, present())
			require.NotContains(t, state().Versions, key)
			t.Logf("verified public repeat controller=%s unchanged=true", build)
		}
		it := cli.GetWorkflowHistory(ctx, id, "", false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var actions []string
		for it.HasNext() {
			event, err := it.Next()
			require.NoError(t, err)
			require.Nil(t, event.GetWorkflowTaskFailedEventAttributes())
			require.Nil(t, event.GetActivityTaskFailedEventAttributes())
			if a := event.GetActivityTaskScheduledEventAttributes(); a != nil {
				actions = append(actions, a.ActivityType.Name)
			}
		}
		require.Contains(t, actions, "CheckIfTaskQueuesHavePollers")
		require.Contains(t, actions, "DeleteWorkerControllerInstance")
		require.Contains(t, actions, "SyncDeploymentVersionUserData")
		t.Logf("verified deletion controller=%s closed=true forgotten=true", build)
	}
}
