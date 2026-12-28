//go:build migrationpoll

package migration

import (
	"context"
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
