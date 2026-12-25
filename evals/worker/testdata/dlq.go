// Overlaid into the DLQ package to run the production component.
package dlq

import workercommon "go.temporal.io/server/service/worker/common"

func ComponentForEval(history HistoryClient, dial TaskClientDialer) workercommon.WorkerComponent {
	return newComponent(workerComponentParams{HistoryClient: history, CurrentClusterName: "active", TaskClientDialer: dial})
}
