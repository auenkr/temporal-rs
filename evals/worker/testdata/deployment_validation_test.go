package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	e "go.temporal.io/api/enums/v1"
	h "go.temporal.io/api/history/v1"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	controller "go.temporal.io/auto-scaled-workers/wci/workflow"
	wci "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/protobuf/proto"
)

func validationWorkflow(enabled bool) func(workflow.Context, *wci.ValidateWorkerControllerInstanceSpecWorkflowArgs) error {
	return func(ctx workflow.Context, args *wci.ValidateWorkerControllerInstanceSpecWorkflowArgs) error {
		return controller.ValidateSpecWorkflow(ctx, func() controller.WorkerControllerValidateWorkflowVersion {
			return controller.ValidateWorkflowCheckWorkerControllerEnabledVersion
		}, func() bool { return enabled }, args, &controller.Activities{})
	}
}

func registerValidation(w worker.Worker, ns string, enabled bool) {
	w.RegisterWorkflowWithOptions(validationWorkflow(enabled), workflow.RegisterOptions{Name: wci.WorkerControllerInstanceValidateWorkflowType})
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		wciclient.WorkerControllerEnabledComputeProviders.Key(): []string{"test-invoke", "aws-ecs", "aws-lambda"},
	}, log.NewNoopLogger())
	entry := namespace.NewLocalNamespaceForTest(&persistence.NamespaceInfo{Name: ns}, nil, "active")
	activities := controller.NewActivities(entry, dc, nil, nil)
	w.RegisterActivity(activities.ValidateSpec)
}

func checkValidation(t *testing.T, ctx context.Context, c client.Client, enabled bool, owner, ns string, pid int) {
	t.Helper()
	cases := []struct {
		name, message string
		activity      bool
	}{
		{"disabled", "worker controller is disabled in namespace", false},
		{"missing", "upsert scaling groups must be provided", false},
		{"empty", "spec must have at least one entry", false},
		{"mask", "Scaling group 'primary' has an update mask but nothing to compare with", false},
		{"undefined", "entry primary: task type undefined not allowed in compute spec", false},
		{"duplicate", "entry primary: task type Workflow appears in more than one entry", false},
		{"bad-provider", "entry primary: invalid compute provider type 'unknown'", false},
		{"bad-algorithm", "entry primary: invalid scaling algorithm type 'unknown'", false},
		{"region", "primary: region_ids is not supported because this server has no region configured", true},
		{"unavailable", "primary: Could not instantiate compute provider with type 'test-worker-set'", true},
		{"invalid-config", "primary: illegal_field found in config", true},
		{"valid", "", true},
		{"ecs-role", `primary: ECS compute provider requires "role" to be configured`, true},
		{"ecs-id", `primary: ECS compute provider requires "role_external_id" to be configured`, true},
		{"ecs-cluster", "primary: ECS cluster ARN or name not found or invalid", true},
		{"ecs-service", "primary: ECS service name or ARN not found or invalid", true},
		{"ecs-region", "primary: region must be specified when cluster is not an ARN", true},
		{"ecs-arn", "primary: failed to extract region from cluster ARN: region not found in ARN: arn:aws:ecs::000000000000:cluster/fixture", true},
		{"ecs-role-type", "primary: role ARN must be an IAM resource: arn:aws:ecs::000000000000:role/fixture", true},
		{"ecs-role-resource", "primary: role ARN must reference a role: arn:aws:iam::000000000000:user/fixture", true},
		{"lambda-role", `primary: AWS Lambda compute provider requires "role" to be configured`, true},
		{"lambda-id", `primary: AWS Lambda compute provider requires "role_external_id" to be configured`, true},
		{"lambda-arn", "primary: cannot connect to the compute provider: AWS Lambda Function ARN not found or invalid", true},
		{"lambda-region", "primary: cannot connect to the compute provider: region not found in ARN: arn:aws:lambda::000000000000:function:fixture", true},
	}
	for _, tc := range cases {
		if (tc.name == "disabled") == enabled {
			continue
		}
		cfg := map[string]any{}
		// Every AWS fixture fails before pinned Go constructs a cloud client.
		switch tc.name {
		case "ecs-role", "lambda-role":
			cfg["role"] = false
		case "ecs-id", "lambda-id":
			cfg["role"] = "fixture"
		case "ecs-cluster", "lambda-arn":
			cfg["role"], cfg["role_external_id"] = "fixture", "fixture"
		case "lambda-region":
			cfg["role"], cfg["role_external_id"] = "fixture", "fixture"
			cfg["arn"] = "arn:aws:lambda::000000000000:function:fixture"
		case "ecs-service", "ecs-region", "ecs-arn", "ecs-role-type", "ecs-role-resource":
			cfg["role"], cfg["role_external_id"], cfg["cluster"] = "fixture", "fixture", "fixture"
			if tc.name != "ecs-service" {
				cfg["service"] = "example"
			}
			switch tc.name {
			case "ecs-arn":
				cfg["cluster"] = "arn:aws:ecs::000000000000:cluster/fixture"
			case "ecs-role-type":
				cfg["region"], cfg["role"] = "us-east-1", "arn:aws:ecs::000000000000:role/fixture"
			case "ecs-role-resource":
				cfg["region"], cfg["role"] = "us-east-1", "arn:aws:iam::000000000000:user/fixture"
			}
		case "invalid-config":
			cfg["illegal_field"] = "present"
		}
		payload, err := sdk.PreferProtoDataConverter.ToPayload(cfg)
		require.NoError(t, err)
		change := wci.ScalingGroupSpecUpdate{Spec: wci.ScalingGroupSpec{
			TaskTypes: []e.TaskQueueType{e.TASK_QUEUE_TYPE_WORKFLOW},
			Compute:   wci.ComputeProviderSpec{ProviderType: wci.ComputeProviderTypeTestInvoke, Config: payload},
		}}
		if strings.HasPrefix(tc.name, "ecs-") {
			change.Spec.Compute.ProviderType = wci.ComputeProviderTypeAWSECS
		} else if strings.HasPrefix(tc.name, "lambda-") {
			change.Spec.Compute.ProviderType = wci.ComputeProviderTypeAWSLambda
		}
		switch tc.name {
		case "mask":
			change.UpdateMask = []string{"provider.details"}
		case "undefined":
			change.Spec.TaskTypes[0] = e.TASK_QUEUE_TYPE_UNSPECIFIED
		case "duplicate":
			change.Spec.TaskTypes = append(change.Spec.TaskTypes, e.TASK_QUEUE_TYPE_WORKFLOW)
		case "bad-provider":
			change.Spec.Compute.ProviderType = "unknown"
		case "bad-algorithm":
			change.Spec.Scaling = &wci.ScalingAlgorithmSpec{ScalingAlgorithm: "unknown"}
		case "region":
			change.Spec.RegionIds = []string{"local"}
		case "unavailable":
			change.Spec.Compute.ProviderType = wci.ComputeProviderTypeTestWorkerSet
		}
		args := &wci.ValidateWorkerControllerInstanceSpecWorkflowArgs{UpsertScalingGroups: map[string]wci.ScalingGroupSpecUpdate{"primary": change}}
		if tc.name == "missing" {
			args.UpsertScalingGroups = nil
		}
		if tc.name == "empty" {
			delete(args.UpsertScalingGroups, "primary")
		}
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "eval-validate-" + tc.name, TaskQueue: "eval-cleanup-controller", WorkflowExecutionTimeout: time.Minute}, wci.WorkerControllerInstanceValidateWorkflowType, args)
		require.NoError(t, err)
		err = run.Get(ctx, nil)
		kind := "success"
		if tc.message != "" {
			kind = "InvalidArgument"
			if !enabled {
				kind = "FailedPrecondition"
			}
			var app *temporal.ApplicationError
			require.ErrorAs(t, err, &app, tc.name)
			require.Equal(t, kind, app.Type(), tc.name)
			require.Equal(t, tc.message, app.Message(), tc.name)
			require.Equal(t, !enabled, app.NonRetryable(), tc.name)
		} else {
			require.NoError(t, err)
		}
		hist := &h.History{}
		it := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var scheduled, started int
		for it.HasNext() {
			ev, err := it.Next()
			require.NoError(t, err)
			hist.Events = append(hist.Events, ev)
			require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
			require.Nil(t, ev.GetActivityTaskTimedOutEventAttributes())
			if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
				scheduled++
				require.Equal(t, "ValidateSpec", a.ActivityType.Name)
				require.Equal(t, 15*time.Second, a.StartToCloseTimeout.AsDuration())
				require.Equal(t, int32(1), a.RetryPolicy.MaximumAttempts)
				var req controller.ValidateSpecRequest
				require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
				require.Equal(t, ns, req.NamespaceName)
				require.Equal(t, change.Spec, req.Spec.ScalingGroupSpecs["primary"])
			}
			if a := ev.GetActivityTaskStartedEventAttributes(); a != nil {
				started++
				require.Equal(t, int32(1), a.Attempt)
				if owner == "rust" {
					require.Equal(t, fmt.Sprintf("temporal-system@rust-worker-%d@%s-controller", pid, ns), a.Identity)
				}
			}
		}
		require.Equal(t, scheduled, started)
		if tc.activity {
			require.Equal(t, 1, scheduled)
		} else {
			require.Zero(t, scheduled)
		}
		data, err := proto.Marshal(hist)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), run.GetID()+".pb"), data, 0600))
		replayer := worker.NewWorkflowReplayer()
		replayer.RegisterWorkflowWithOptions(validationWorkflow(!enabled), workflow.RegisterOptions{Name: wci.WorkerControllerInstanceValidateWorkflowType})
		require.NoError(t, replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
		t.Logf("validation case=%s type=%s activities=%d message=%s", tc.name, kind, scheduled, tc.message)
	}
}
