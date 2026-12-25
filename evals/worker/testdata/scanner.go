// Overlaid into the scanner package to run the production workflow and activity in another namespace.
package scanner

import (
	"context"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence/serialization"
	"time"

	"go.temporal.io/sdk/activity"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
)

func init() {
	tlScavengerHBInterval = 200 * time.Millisecond
}

func RegisterForEval(r worker.WorkflowRegistry) {
	r.RegisterWorkflowWithOptions(TaskQueueScannerWorkflow, workflow.RegisterOptions{Name: tqScannerWFTypeName})
}

func WorkerForEval(cli sdkclient.Client, tasks persistence.TaskManager, handler metrics.Handler, identity string) worker.Worker {
	ctx := context.WithValue(context.Background(), scannerContextKey, scannerContext{
		logger: log.NewNoopLogger(), metricsHandler: handler, taskManager: tasks,
	})
	work := worker.New(cli, tqScannerTaskQueueName, worker.Options{
		Identity:                  identity,
		BackgroundActivityContext: headers.SetCallerInfo(ctx, headers.SystemBackgroundHighCallerInfo),
	})
	RegisterForEval(work)
	work.RegisterActivityWithOptions(TaskQueueScavengerActivity, activity.RegisterOptions{Name: taskQueueScavengerActivityName})
	return work
}

// StartForEval starts the workflow like the server.
func StartForEval(ctx context.Context, cli sdkclient.Client) error {
	s := &Scanner{context: scannerContext{logger: log.NewNoopLogger()}}
	return s.startWorkflow(ctx, cli, tlScannerWFStartOptions, tqScannerWFTypeName)
}

func RegisterHistoryForEval(r worker.WorkflowRegistry) {
	r.RegisterWorkflowWithOptions(HistoryScannerWorkflow, workflow.RegisterOptions{Name: historyScannerWFTypeName})
}

func HistoryWorkerForEval(cli sdkclient.Client, db persistence.ExecutionManager, history historyservice.HistoryServiceClient, activityOnly bool) worker.Worker {
	return HistoryWorkerAtRate(cli,db,history,activityOnly,100)
}

func HistoryWorkerAtRate(cli sdkclient.Client, db persistence.ExecutionManager, history historyservice.HistoryServiceClient, activityOnly bool,qps int) worker.Worker {
    ctx := context.WithValue(context.Background(), scannerContextKey, scannerContext{
        cfg: &Config{Persistence: &config.Persistence{NumHistoryShards: 4}, PersistenceMaxQPS: func() int { return qps },
			HistoryScannerDataMinAge: func() time.Duration { return 48 * time.Hour }, HistoryScannerVerifyRetention: func() bool { return false }},
		logger: log.NewNoopLogger(), metricsHandler: metrics.NoopMetricsHandler, serializer: serialization.NewSerializer(), executionManager: db, historyClient: history,
	})
	w := worker.New(cli, historyScannerTaskQueueName, worker.Options{Identity: "go", DisableWorkflowWorker: activityOnly, LocalActivityWorkerOnly: !activityOnly, BackgroundActivityContext: ctx})
	if activityOnly {
		w.RegisterActivityWithOptions(HistoryScavengerActivity, activity.RegisterOptions{Name: historyScavengerActivityName})
	} else {
		RegisterHistoryForEval(w)
	}
	return w
}
