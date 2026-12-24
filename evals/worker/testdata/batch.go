// Overlaid into the Go server so the reference uses its real activity.
package batcher

import (
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/sdk"
)

type evalFactory struct {
	sdk.ClientFactory
	base client.Client
}

func (f evalFactory) NewClient(options client.Options) client.Client {
	c, err := client.NewClientFromExisting(f.base, options)
	if err != nil {
		panic(err)
	}
	return c
}

func BatchForEval(name, id string, cli client.Client) *activities {
	return &activities{
		activityDeps: activityDeps{
			MetricsHandler: metrics.NoopMetricsHandler,
			Logger:         log.NewNoopLogger(),
			ClientFactory:  evalFactory{base: cli},
			FrontendClient: cli.WorkflowService(),
		},
		namespace:   namespace.Name(name),
		namespaceID: namespace.ID(id),
		rps:         func(string) int { return 50 },
		concurrency: func(string) int { return 5 },
	}
}
