package dlq

import workercommon "go.temporal.io/server/service/worker/common"

func EvalRegistration() workercommon.WorkerComponent { return &workerComponent{} }
