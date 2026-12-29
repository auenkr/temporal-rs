// Actions-only routing for the pinned Go reference. Leave other pollers alone.
package worker

import (
	"os"
	"strings"

	"github.com/google/uuid"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/server/common/primitives"
)

func (wm *workerManager) listClient(queue string, system sdkclient.Client) sdkclient.Client {
	switch queue {
	case primitives.DefaultWorkerTaskQueue, primitives.MigrationActivityTQ, primitives.MigrationShardedActivityTQ:
	default:
		return system
	}
	ns := os.Getenv("TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE")
	id, err := uuid.Parse(strings.TrimPrefix(ns, "evals-migration-"))
	if err != nil || ns != "evals-migration-"+id.String() || os.Getenv("POSTGRES_SEEDS") != "127.0.0.1" ||
		os.Getenv("TEMPORAL_WORKER_MIGRATION_LIST") != "1" || os.Getenv("TEMPORAL_WORKER_MIGRATION_COUNTS") != "" ||
		(os.Getenv("DBNAME") != "temporal_list_go" && os.Getenv("DBNAME") != "temporal_list_rust") {
		panic("expected isolated list-only fixture")
	}
	return wm.sdkClientFactory.NewClient(sdkclient.Options{Namespace: ns})
}
