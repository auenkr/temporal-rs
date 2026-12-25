// Overlaid into the scheduler package to invoke the production activities.
package scheduler

import (
	"time"
    "context"
    schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
    "go.temporal.io/server/common/serviceerror"
    "google.golang.org/grpc"
    "google.golang.org/grpc/status"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/quotas"
)

func ActivitiesForEval(name, id string, frontend workflowservice.WorkflowServiceClient, history historyservice.HistoryServiceClient) *activities {
	return &activities{
		activityDeps: activityDeps{FrontendClient: frontend, HistoryClient: history, Logger: log.NewNoopLogger()},
		namespace:    namespace.Name(name), namespaceID: namespace.ID(id),
		startWorkflowRateLimiter: quotas.NewRateLimiter(30, 30),
		maxBlobSize:              func() int { return 2 * 1024 * 1024 },
		localActivitySleepLimit:  func() time.Duration { return 5 * time.Second },
	}
}

// The direct loopback stub bypasses the History client's service error interceptor.
type evalSchedulerClient struct{schedulerpb.SchedulerServiceClient}

func SchedulerForEval(conn grpc.ClientConnInterface) schedulerpb.SchedulerServiceClient {
    return evalSchedulerClient{schedulerpb.NewSchedulerServiceClient(conn)}
}

func (c evalSchedulerClient) CreateFromMigrationState(ctx context.Context,req *schedulerpb.CreateFromMigrationStateRequest,opts ...grpc.CallOption)(*schedulerpb.CreateFromMigrationStateResponse,error){
    response,err:=c.SchedulerServiceClient.CreateFromMigrationState(ctx,req,opts...)
    return response,serviceerror.FromStatus(status.Convert(err))
}
