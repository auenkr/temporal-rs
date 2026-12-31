package identity

import (
	"context"
	"encoding/json"
	"errors"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"os"
	"testing"
	"time"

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

// Capture real SDK retry metadata before handing the input to fresh processes.
func TestLaunchSchedule(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	capture := func(ctx context.Context) error {
		info := activity.GetInfo(ctx)
		phase := "distinct"
		if info.ActivityID == "launch-1" {
			phase = "first"
			if info.Attempt == 2 {
				phase = "restart"
			}
		}
		fields := [4]string{info.WorkflowNamespace, info.WorkflowExecution.ID, info.WorkflowExecution.RunID, info.ActivityID}
		for _, v := range fields {
			if v == "" {
				return errors.New("missing identity")
			}
		}
		raw, err := json.Marshal(fields)
		if err != nil {
			return err
		}
		if err = os.WriteFile(os.Getenv("SCHEDULE")+"/"+phase, raw, 0600); err != nil {
			return err
		}
		if phase == "first" {
			return errors.New("simulate lost completion")
		}
		return nil
	}
	env.RegisterActivity(capture)
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		for _, id := range []string{"launch-1", "launch-2"} {
			opts := workflow.ActivityOptions{ActivityID: id, StartToCloseTimeout: time.Minute, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 2}}
			if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), capture).Get(ctx, nil); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, env.GetWorkflowError())
}
