// Copied into pinned Go only for the isolated mixed ring fixture.
package worker

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/resource"
	workercommon "go.temporal.io/server/service/worker/common"
)

type restoreRingComponent struct {
	component workercommon.WorkerComponent
	key       string
}

func (r *restoreRingComponent) DedicatedWorkerOptions(ns *namespace.Namespace) *workercommon.PerNSDedicatedWorkerOptions {
	return &workercommon.PerNSDedicatedWorkerOptions{Enabled: ns.Name() == "evals-restore-control" && ns.ID().String() == r.key && !ns.IsGlobalNamespace()}
}

func (r *restoreRingComponent) Register(w sdkworker.Registry, ns *namespace.Namespace, d workercommon.RegistrationDetails) func() {
	if !r.DedicatedWorkerOptions(ns).Enabled || d.TotalWorkers != 1 || d.Multiplicity != 1 {
		panic("unexpected restore registration")
	}
	r.component.RegisterWorkflow(w)
	r.component.RegisterActivities(w)
	return nil
}

func (s *Service) installRestoreRing() bool {
	dir := os.Getenv("RESTORE_DIR")
	if dir == "" {
		return false
	}
	key := os.Getenv("RESTORE_CONTROL_ID")
	if !filepath.IsAbs(dir) || os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("RESTORE_OVERLAP") != "1" ||
		os.Getenv("TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE") != "evals-restore-control" ||
		os.Getenv("POSTGRES_SEEDS") != "127.0.0.1" || os.Getenv("DB_PORT") != "5432" ||
		os.Getenv("DBNAME") != "global_active" || os.Getenv("VISIBILITY_DBNAME") != "visibility_active" ||
		uuid.Validate(key) != nil || key == primitives.SystemNamespaceID {
		panic("requires disposable mixed restore ring")
	}
	data, err := os.ReadFile(filepath.Join(dir, "target.id"))
	id := string(data)
	if err != nil || uuid.Validate(id) != nil || id == key || id == primitives.SystemNamespaceID {
		panic("invalid restore target")
	}
	for _, component := range s.workerManager.workerComponents {
		if r, ok := component.(interface{ BindRestoreEval(string, string) }); ok {
			r.BindRestoreEval(dir, id)
			manager := s.perNamespaceWorkerManager
			manager.taskQueueName = primitives.DefaultWorkerTaskQueue
			manager.hostName = resource.HostName(fmt.Sprintf("go-global-%d", os.Getpid()))
			manager.components = []workercommon.PerNSWorkerComponent{&restoreRingComponent{component, key}}
			return true
		}
	}
	panic("missing restore component")
}
