package workerdeployment

import (
	"context"

	deployment "go.temporal.io/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
)

// Compiled into the pinned Go package only in the disposable Actions checkout.
func DescribeFailureForEval(version string, err error) error {
	return describeVersionFailedPrecondition(version, err)
}

func MissingQueuesForEval(ctx context.Context, client matching.MatchingServiceClient, name, id string, previous, next *deployment.WorkerDeploymentVersionInfo) (bool, error) {
	reader := &ClientImpl{matchingClient: client, logger: log.NewNoopLogger()}
	ns := namespace.NewLocalNamespaceForTest(&persistence.NamespaceInfo{Name: name, Id: id}, nil, "active")
	missing, err := reader.checkForMissingTaskQueues(previous, next)
	if err != nil {
		return false, err
	}
	for _, queue := range missing {
		expected, err := reader.isTaskQueueExpectedInNewVersion(ctx, ns, queue, previous)
		if err != nil || expected {
			return expected, err
		}
	}
	return false, nil
}
