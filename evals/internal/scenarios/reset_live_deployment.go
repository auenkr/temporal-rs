package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// ResetLiveDeployment keeps the Go namespace worker running through History
// takeover. Unlike reset_reactivation, the deployment workflow owns its state.
func ResetLiveDeployment(history string) Scenario {
	return Scenario{Name: "reset_live_deployment", Once: true, Run: func(ctx context.Context, env *Env) error {
		if history != cluster.Go {
			if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
				return err
			}
		}
		w := resetWorkflow{env: env, id: uuid.NewString(), queue: "reset-live-" + uuid.NewString()}
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: w.id, TaskQueue: w.queue}, "reset")
		if err != nil {
			return err
		}
		if err := w.completeTask(ctx, run.GetRunID(), false); err != nil {
			return err
		}
		version := &deploymentpb.WorkerDeploymentVersion{DeploymentName: "live-" + uuid.NewString(), BuildId: "inactive"}
		versionID := "temporal-sys-worker-deployment-version:" + version.DeploymentName + ":" + version.BuildId
		// Register with Matching exactly as a versioned worker does. Never promote
		// the version. The per-namespace worker starts the real version workflow.
		pollCtx, stop := context.WithCancel(ctx)
		defer stop()
		done := make(chan error, 1)
		go func() {
			_, err := env.Client.WorkflowService().PollWorkflowTaskQueue(pollCtx, &workflowservice.PollWorkflowTaskQueueRequest{
				Namespace: env.Namespace, Identity: "register-" + uuid.NewString(),
				TaskQueue: &taskqueuepb.TaskQueue{Name: w.queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				DeploymentOptions: &deploymentpb.WorkerDeploymentOptions{
					DeploymentName: version.DeploymentName, BuildId: version.BuildId,
					WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
				},
			})
			done <- err
		}()
		// Leave the run ID empty so the query follows continue-as-new.
		check := func(want enumspb.WorkerDeploymentVersionStatus) error {
			queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			result, err := env.Client.QueryWorkflow(queryCtx, versionID, "", "describe-version")
			if err != nil {
				return err
			}
			var response deploymentspb.QueryDescribeVersionResponse
			if err := result.Get(&response); err != nil {
				return err
			}
			state := response.GetVersionState()
			if state.GetVersion().GetDeploymentName() != version.DeploymentName || state.GetVersion().GetBuildId() != version.BuildId {
				return fmt.Errorf("unexpected version %v", state.GetVersion())
			}
			if state.GetTaskQueueFamilies()[w.queue].GetTaskQueues()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)] == nil {
				return fmt.Errorf("version has not registered workflow queue %q", w.queue)
			}
			if state.GetStatus() != want {
				return fmt.Errorf("version status %s, want %s", state.GetStatus(), want)
			}
			if want == enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING && state.GetDrainageInfo().GetStatus() != enumspb.VERSION_DRAINAGE_STATUS_DRAINING {
				return fmt.Errorf("drainage status %s", state.GetDrainageInfo().GetStatus())
			}
			return nil
		}
		inactive := func() error { return check(enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE) }
		if err := eventually(ctx, 40*time.Second, inactive); err != nil {
			select {
			case pollErr := <-done:
				return fmt.Errorf("registration poll %v: %w", pollErr, err)
			default:
			}
			return fmt.Errorf("register inactive deployment: %w", err)
		}
		stop()
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
		if history != cluster.Go {
			if err := env.Cluster.SwapHistory(ctx, history); err != nil {
				return err
			}
			if err := eventually(ctx, 25*time.Second, inactive); err != nil {
				return fmt.Errorf("inactive after takeover: %w", err)
			}
		}
		fmt.Printf("reset_live_deployment history=%s before=INACTIVE version=%s\n", history, versionID)
		override := &workflowpb.VersioningOverride{Override: &workflowpb.VersioningOverride_Pinned{
			Pinned: &workflowpb.VersioningOverride_PinnedOverride{
				Behavior: workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED, Version: version,
			},
		}}
		op := &workflowpb.PostResetOperation{Variant: &workflowpb.PostResetOperation_UpdateWorkflowOptions_{
			UpdateWorkflowOptions: &workflowpb.PostResetOperation_UpdateWorkflowOptions{
				WorkflowExecutionOptions: &workflowpb.WorkflowExecutionOptions{VersioningOverride: override},
				UpdateMask:               &fieldmaskpb.FieldMask{Paths: []string{"versioning_override"}},
			},
		}}
		response, err := env.Client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
			Namespace: env.Namespace, WorkflowExecution: w.execution(run.GetRunID()), Reason: "reactivate inactive deployment",
			RequestId: uuid.NewString(), WorkflowTaskFinishEventId: 4, PostResetOperations: []*workflowpb.PostResetOperation{op},
		})
		if err != nil {
			return fmt.Errorf("reset to inactive version: %w", err)
		}
		if response.GetRunId() == "" || response.GetRunId() == run.GetRunID() {
			return fmt.Errorf("no new reset run")
		}
		if err := eventually(ctx, 45*time.Second, func() error { return check(enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING) }); err != nil {
			return fmt.Errorf("real deployment after reset: %w", err)
		}
		fmt.Printf("reset_live_deployment history=%s after=DRAINING version=%s\n", history, versionID)
		return nil
	}}
}
