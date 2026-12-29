// Compiled into the pinned Go Worker only by the count handoff job.
package worker

import (
	"os"
	"strings"

	"github.com/google/uuid"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/server/common/primitives"
)

func (wm *workerManager) countClient(queue string, system sdkclient.Client) sdkclient.Client {
	if queue != primitives.MigrationActivityTQ && queue != primitives.MigrationShardedActivityTQ {
		return system
	}
	ns := os.Getenv("TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE")
	id, err := uuid.Parse(strings.TrimPrefix(ns, "evals-migration-"))
	if err != nil || ns != "evals-migration-"+id.String() || os.Getenv("COUNT_GATE") == "" ||
		os.Getenv("TEMPORAL_WORKER_MIGRATION_COUNTS") != "1" || os.Getenv("POSTGRES_SEEDS") != "127.0.0.1" {
		panic("expected isolated count handoff")
	}
	return wm.sdkClientFactory.NewClient(sdkclient.Options{Namespace: ns})
}
