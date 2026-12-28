//go:build migrationpoll

package migration

import (
	"context"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
)

func EvalMetadata(ctx context.Context, registry namespace.Registry, shards int32, sharded bool, in MetadataRequest) (*MetadataResponse, error) {
	a := &activities{NamespaceRegistry: registry, HistoryShardCount: shards}
	if sharded {
		return (&shardedActivities{activities: a}).GetMetadata(ctx, in)
	}
	return a.GetMetadata(ctx, in)
}

// Read only the pinned routing options. Do not instantiate real dependencies.
func EvalMigrationRoutes() (string, string, string) {
	return (&replicationWorkerComponent{}).DedicatedActivityWorkerOptions().TaskQueue,
		(&shardedWorkerComponent{}).DedicatedActivityWorkerOptions().TaskQueue,
		shardedActivityPrefix
}

func EvalDescribeTarget(ctx context.Context, metadata cluster.Metadata, in DescribeTargetClusterRequest) (*DescribeTargetClusterResponse, error) {
	return (&shardedActivities{activities: &activities{clusterMetadata: metadata}}).DescribeTargetCluster(ctx, in)
}

func EvalWaitCatchup(ctx context.Context, frontend workflowservice.WorkflowServiceClient, history historyservice.HistoryServiceClient, params CatchUpParams) error {
	return (&activities{frontendClient: frontend, HistoryClient: history, Logger: log.NewNoopLogger()}).WaitCatchup(ctx, params)
}

func EvalShardedWait(ctx context.Context, frontend workflowservice.WorkflowServiceClient, history historyservice.HistoryServiceClient, params CatchUpParams) error {
	a := &shardedActivities{activities: &activities{frontendClient: frontend, HistoryClient: history, Logger: log.NewNoopLogger()}}
	return a.WaitCatchup(ctx, params)
}
