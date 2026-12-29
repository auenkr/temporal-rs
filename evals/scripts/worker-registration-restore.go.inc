package restorenamespace

import workercommon "go.temporal.io/server/service/worker/common"

// Record the pinned component's registrations without starting a poller.
func EvalRegistration() workercommon.WorkerComponent {
	return &component{activities: &Activities{}}
}
