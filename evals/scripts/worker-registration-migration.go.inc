package migration

import (
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	workercommon "go.temporal.io/server/service/worker/common"
)

func EvalRegistrations() []workercommon.WorkerComponent {
	classic := &replicationWorkerComponent{initParams: initParams{PersistenceConfig: &config.Persistence{NumHistoryShards: 4}, MetricsHandler: metrics.NoopMetricsHandler, DynamicCollection: dynamicconfig.NewNoopCollection()}}
	return []workercommon.WorkerComponent{classic, &shardedWorkerComponent{activities: &shardedActivities{activities: classic.activities()}}}
}
