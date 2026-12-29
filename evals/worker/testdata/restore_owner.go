// Copied into the Go Worker package only on the disposable runner.
package worker

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	"go.temporal.io/sdk/client"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/server/common/primitives"
)

func (wm *workerManager) startRestoreEval(options sdkworker.Options) bool {
	dir := os.Getenv("RESTORE_DIR")
	if dir == "" {
		return false
	}
	const control = "evals-restore-control"
	if !filepath.IsAbs(dir) || os.Getenv("GITHUB_ACTIONS") != "true" ||
		os.Getenv("TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE") != control ||
		os.Getenv("POSTGRES_SEEDS") != "127.0.0.1" || os.Getenv("DB_PORT") != "5432" ||
		os.Getenv("DBNAME") != "temporal_restore_live" || os.Getenv("VISIBILITY_DBNAME") != "temporal_restore_live_visibility" {
		panic("requires disposable restore databases")
	}
	data, err := os.ReadFile(filepath.Join(dir, "target.id"))
	if os.IsNotExist(err) {
		// The bootstrap Worker stops before the Operator creates its job.
		return false
	}
	id := string(data)
	if err != nil || uuid.Validate(id) != nil || id == primitives.SystemNamespaceID {
		panic("invalid restore target")
	}
	options.Identity = fmt.Sprintf("restore-go-%d@%s", os.Getpid(), control)
	if os.Getenv("RESTORE_COMPETE") == "1" {
		options.MaxConcurrentActivityExecutionSize = 1
		options.DisableEagerActivities = true
	}
	cl := wm.sdkClientFactory.NewClient(client.Options{Namespace: control})
	w := wm.sdkClientFactory.NewWorker(cl, primitives.DefaultWorkerTaskQueue, options)
	for _, component := range wm.workerComponents {
		if r, ok := component.(interface{ BindRestoreEval(string, string) }); ok {
			r.BindRestoreEval(dir, id)
			component.RegisterWorkflow(w)
			component.RegisterActivities(w)
			wm.workers = []sdkworker.Worker{w}
			if os.Getenv("RESTORE_SHARED") == "1" {
				// Mirror the pinned workerManager's compatibility copy on the
				// default queue and activity-only registration on DLQActivityTQ.
				for _, peer := range wm.workerComponents {
					opts := peer.DedicatedActivityWorkerOptions()
					if opts == nil || opts.TaskQueue != primitives.DLQActivityTQ {
						continue
					}
					if peer.DedicatedWorkflowWorkerOptions() != nil || len(wm.workers) != 1 {
						panic("unexpected DLQ registration")
					}
					peer.RegisterWorkflow(w)
					peer.RegisterActivities(w)
					opts.Options.DisableWorkflowWorker = true
					opts.Options.Identity = options.Identity
					dedicated := wm.sdkClientFactory.NewWorker(cl, opts.TaskQueue, opts.Options)
					peer.RegisterActivities(dedicated)
					wm.workers = append(wm.workers, dedicated)
				}
				if len(wm.workers) != 2 {
					panic("missing DLQ component")
				}
			}
			for _, registered := range wm.workers {
				if err := registered.Start(); err != nil {
					panic(err)
				}
			}
			return true
		}
	}
	panic("restore component missing")
}
