package identity

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	wc "go.temporal.io/auto-scaled-workers/wci/client"
	controller "go.temporal.io/auto-scaled-workers/wci/workflow"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/testsuite"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/protobuf/proto"
)

func TestRestart(t *testing.T) {
	ns := namespace.NewLocalNamespaceForTest(&persistence.NamespaceInfo{Name: "fixture"}, nil, "active")
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{wc.WorkerControllerEnabledComputeProviders.Key(): []string{"aws-lambda"}}, log.NewNoopLogger())
	activities := controller.NewActivities(ns, dc, nil, nil)
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.InvokeWorker)
	dcvt := sdk.PreferProtoDataConverter
	path := os.Getenv("SAVED_INPUT")
	if os.Getenv("PHASE") == "first" {
		cfg, err := dcvt.ToPayload(map[string]any{"arn": "arn:aws:lambda:us-east-1:000000000000:function:fixture"})
		require.NoError(t, err)
		input, err := dcvt.ToPayload(&controller.InvokeWorkerActivityRequest{
			RequestContext: controller.RequestContext{NamespaceName: "fixture", DeploymentName: "demo", DeploymentBuildID: "build"},
			ComputeConfig:  &iface.ComputeProviderSpec{ProviderType: iface.ComputeProviderTypeAWSLambda, Config: cfg},
		})
		require.NoError(t, err)
		data, err := proto.Marshal(input)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, data, 0600))
	}
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var input common.Payload
	require.NoError(t, proto.Unmarshal(data, &input))
	var req controller.InvokeWorkerActivityRequest
	require.NoError(t, dcvt.FromPayload(&input, &req))
	_, err = env.ExecuteActivity(activities.InvokeWorker, &req)
	require.NoError(t, err)
}
