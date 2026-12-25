// Overlaid into the scanner package to run the production workflow and activity in another namespace.
package scanner

import (
	"context"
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
