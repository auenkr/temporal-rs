// Overlaid into the Go processor to inject the live cluster's History client.
package parentclosepolicy

import (
    "context"
    "go.temporal.io/server/api/historyservice/v1"
    "go.temporal.io/server/client"
    "go.temporal.io/server/common/metrics"
)

type evalBean struct {
    client.Bean
    history historyservice.HistoryServiceClient
}

func (b evalBean) GetHistoryClient() historyservice.HistoryServiceClient { return b.history }

func EvalActivity(history historyservice.HistoryServiceClient) func(context.Context, Request) error {
    p := &Processor{clientBean:evalBean{history:history}, metricsHandler:metrics.NoopMetricsHandler,
        cfg:Config{NumParentClosePolicySystemWorkflows:func() int{return 1}}}
    return func(ctx context.Context, r Request) error {
        return ProcessorActivity(context.WithValue(ctx,processorContextKey,p),r)
    }
}
