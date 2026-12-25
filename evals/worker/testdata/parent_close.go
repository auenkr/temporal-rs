// Overlaid into the Go processor to inject the live cluster's History client.
package parentclosepolicy

import (
	"context"
	"fmt"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/client"
	"go.temporal.io/server/common/metrics"
	"google.golang.org/grpc"
)

type evalBean struct {
	client.Bean
	history historyservice.HistoryServiceClient
	remote  grpc.ClientConnInterface
}

func (b evalBean) GetHistoryClient() historyservice.HistoryServiceClient { return b.history }

func EvalActivity(history historyservice.HistoryServiceClient, remote grpc.ClientConnInterface) func(context.Context, Request) error {
	p := &Processor{clientBean: evalBean{history: history, remote: remote}, currentCluster: "west", metricsHandler: metrics.NoopMetricsHandler,
		cfg: Config{NumParentClosePolicySystemWorkflows: func() int { return 1000 }}}
	return func(ctx context.Context, r Request) error {
		return ProcessorActivity(context.WithValue(ctx, processorContextKey, p), r)
	}
}

func (b evalBean) GetRemoteFrontendClient(name string) (grpc.ClientConnInterface, workflowservice.WorkflowServiceClient, error) {
	if b.remote == nil || name != "east" {
		return nil, nil, fmt.Errorf("unexpected remote cluster %q", name)
	}
	return b.remote, workflowservice.NewWorkflowServiceClient(b.remote), nil
}
