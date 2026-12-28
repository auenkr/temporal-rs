package workerdeployment

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	deploy "go.temporal.io/server/api/deployment/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/namespace"
	"google.golang.org/protobuf/proto"
)

type readOracle struct {
	Client
	test *testing.T
}

func (mock readOracle) DescribeVersion(_ context.Context, ns *namespace.Namespace, version string, stats bool) (*deployment.WorkerDeploymentVersionInfo, []*wf.DescribeWorkerDeploymentVersionResponse_VersionTaskQueue, int64, error) {
	require.Equal(mock.test, "evals-deployment-oracle", ns.Name().String())
	require.Equal(mock.test, "probe.build", version)
	require.False(mock.test, stats)
	return &deployment.WorkerDeploymentVersionInfo{TaskQueueInfos: []*deployment.WorkerDeploymentVersionInfo_VersionTaskQueueInfo{
		{Name: "probe-queue", Type: enums.TASK_QUEUE_TYPE_WORKFLOW},
		{Name: "probe-queue", Type: enums.TASK_QUEUE_TYPE_ACTIVITY},
	}}, nil, 77, nil
}

func (mock readOracle) IsVersionMissingTaskQueues(_ context.Context, ns *namespace.Namespace, previous, next string) (bool, error) {
	require.Equal(mock.test, "evals-deployment-oracle", ns.Name().String())
	require.Equal(mock.test, "probe.build", previous)
	require.Contains(mock.test, []string{"probe.missing", "probe.present"}, next)
	return next == "probe.missing", nil
}

func TestDeploymentReadOracle(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	provider := &Activities{
		activityDeps: activityDeps{WorkerDeploymentClient: readOracle{test: t}},
		namespace:    namespace.NewLocalNamespaceForTest(&persistence.NamespaceInfo{Name: "evals-deployment-oracle"}, &persistence.NamespaceConfig{}, "active"),
	}
	save := func(label string, result proto.Message) {
		data, err := proto.Marshal(result)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), label+".pb"), data, 0600))
	}
	info, err := provider.DescribeVersionFromWorkerDeployment(t.Context(), &deploy.DescribeVersionFromWorkerDeploymentActivityArgs{Version: "probe.build"})
	require.NoError(t, err)
	save("describe", info)
	for _, label := range []string{"missing", "present"} {
		result, err := provider.IsVersionMissingTaskQueues(t.Context(), &deploy.IsVersionMissingTaskQueuesArgs{PrevCurrentVersion: "probe.build", NewCurrentVersion: "probe." + label})
		require.NoError(t, err)
		save(label, result)
	}
}
