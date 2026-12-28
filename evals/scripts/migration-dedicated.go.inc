//go:build migrationpoll

package migration

import (
	"context"
	"go.temporal.io/server/common/cluster"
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

type evalClusters struct {
	cluster.Metadata
	entries map[string]cluster.ClusterInformation
}

func (c evalClusters) GetAllClusterInfo() map[string]cluster.ClusterInformation {
	return c.entries
}

func EvalDescribeTarget(ctx context.Context, counts map[string]int32, in DescribeTargetClusterRequest) (*DescribeTargetClusterResponse, error) {
	entries := make(map[string]cluster.ClusterInformation)
	for name, count := range counts {
		entries[name] = cluster.ClusterInformation{ShardCount: count}
	}
	a := &activities{clusterMetadata: evalClusters{entries: entries}}
	return (&shardedActivities{activities: a}).DescribeTargetCluster(ctx, in)
}
