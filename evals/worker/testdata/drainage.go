// This file is overlaid into the Go server's workerdeployment package for the SDK eval.
package workerdeployment

import (
	"context"
    computepb "go.temporal.io/api/compute/v1"
    wciclient "go.temporal.io/auto-scaled-workers/wci/client"
    wci "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
    deploymentspb "go.temporal.io/server/api/deployment/v1"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
)

// Send both implementations to the same live visibility store through the frontend.
type drainageVisibility struct {
	manager.VisibilityManager
	sdk client.Client
}

func (v drainageVisibility) CountWorkflowExecutions(ctx context.Context, request *manager.CountWorkflowExecutionsRequest) (*manager.CountWorkflowExecutionsResponse, error) {
	result, err := v.sdk.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
		Namespace: request.Namespace.String(), Query: request.Query,
	})
	if err != nil {
		return nil, err
	}
	return &manager.CountWorkflowExecutionsResponse{Count: result.Count}, nil
}

func DrainageForEval(name, id string, sdk client.Client, matching matchingservice.MatchingServiceClient) (*VersionActivities, *Activities) {
	ns := namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Name: name, Id: id}, nil, "active")
	deps := activityDeps{MatchingClient: matching, MetricsHandler: metrics.NoopMetricsHandler, WorkerDeploymentClient: &ClientImpl{
		visibilityManager: drainageVisibility{sdk: sdk},
		metricsHandler:    metrics.NoopMetricsHandler,
	}}
	return &VersionActivities{namespace: ns, activityDeps: deps}, &Activities{namespace: ns, activityDeps: deps}
}

func ParentForEval(name, id string, history historyservice.HistoryServiceClient) *Activities {
	ns := namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Name: name, Id: id}, nil, "active")
	return &Activities{namespace: ns, activityDeps: activityDeps{WorkerDeploymentClient: &ClientImpl{
		historyClient: history, logger: log.NewNoopLogger(), metricsHandler: metrics.NoopMetricsHandler,
	}}}
}

// Use the server's Go conversion functions with the SDK to update the
// controller created on the isolated queue by the Rust activity.
func ControllerUpdateForEval(c client.Client)func(context.Context,*deploymentspb.UpdateWorkerControllerInstanceInput)(*computepb.ComputeConfigSummary,error){
    return func(ctx context.Context,input *deploymentspb.UpdateWorkerControllerInstanceInput)(*computepb.ComputeConfigSummary,error){
        req:=&wci.UpdateWorkerControllerInstanceRequest{Identity:input.Identity,UpsertScalingGroups:scalingGroupUpdatesToWCI(input.UpsertScalingGroups),RemoveScalingGroups:input.RemoveScalingGroups}
        handle,err:=c.UpdateWorkflow(ctx,client.UpdateWorkflowOptions{WorkflowID:wciclient.GenerateWorkerControllerInstanceWorkflowID(input.Version),UpdateName:wci.UpdateWorkerControllerInstance,Args:[]any{req},WaitForStage:client.WorkflowUpdateStageCompleted})
        if err!=nil{return nil,err}
        var response wci.UpdateWorkerControllerInstanceResponse
        if err:=handle.Get(ctx,&response);err!=nil{return nil,err}
        return wciSpecToComputeConfigSummary(response.Spec),nil
    }
}
