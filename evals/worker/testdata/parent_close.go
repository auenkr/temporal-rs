// Overlaid into the Go processor to inject the live cluster's History client.
package parentclosepolicy

import (
	"context"
	"fmt"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/client"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"google.golang.org/grpc"
)

type evalBean struct {
	client.Bean
	history historyservice.HistoryServiceClient
	remote  grpc.ClientConnInterface
	target  string
}

func (b evalBean) GetHistoryClient() historyservice.HistoryServiceClient { return b.history }

func EvalActivity(history historyservice.HistoryServiceClient, remote grpc.ClientConnInterface) func(context.Context, Request) error {
	return evalProcessor(history, remote, "west", "east", 1000)
}

func EvalLiveActivity(history historyservice.HistoryServiceClient, remote grpc.ClientConnInterface) func(context.Context, Request) error {
	return evalProcessor(history, remote, "standby", "active", 1)
}

func evalProcessor(history historyservice.HistoryServiceClient, remote grpc.ClientConnInterface, origin, target string, slots int) func(context.Context, Request) error {
	p := &Processor{logger: log.NewNoopLogger(), clientBean: evalBean{history: history, remote: remote, target: target}, currentCluster: origin, metricsHandler: metrics.NoopMetricsHandler,
		cfg: Config{NumParentClosePolicySystemWorkflows: func() int { return slots }}}
	return func(ctx context.Context, r Request) error {
		return ProcessorActivity(context.WithValue(ctx, processorContextKey, p), r)
	}
}

func (b evalBean) GetRemoteFrontendClient(name string) (grpc.ClientConnInterface, workflowservice.WorkflowServiceClient, error) {
	if b.remote == nil || name != b.target {
		return nil, nil, fmt.Errorf("unexpected remote cluster %q", name)
	}
	return b.remote, workflowservice.NewWorkflowServiceClient(b.remote), nil
}
