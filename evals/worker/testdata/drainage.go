// This file is overlaid into the Go server's workerdeployment package for the SDK eval.
package workerdeployment

import (
	"context"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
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
		maxIDLengthLimit: func() int { return 1000 },
	}}}
}

// Use the pinned server implementation as the wire-format oracle.
func FamilySummaryForEval(state *deploymentspb.VersionLocalState) *deploymentspb.TaskQueueFamilySummary {
	return buildTaskQueueFamilySummary(state.TaskQueueFamilies)
}
