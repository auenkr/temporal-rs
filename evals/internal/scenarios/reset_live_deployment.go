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
	"go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		parentID := "temporal-sys-worker-deployment:" + version.DeploymentName
		if err := eventually(ctx, 45*time.Second, func() error {
			probe, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			kind := enumspb.TASK_QUEUE_TYPE_WORKFLOW
			data, err := matchingservice.NewMatchingServiceClient(conn).GetTaskQueueUserData(probe, &matchingservice.GetTaskQueueUserDataRequest{
				NamespaceId: ns.GetNamespaceInfo().GetId(), TaskQueue: w.queue, TaskQueueType: kind,
			})
			if err != nil {
				return err
			}
			typed := data.GetUserData().GetData().GetPerType()[int32(kind)]
			entry := typed.GetDeploymentData().GetDeploymentsData()[version.DeploymentName].GetVersions()[version.BuildId]
			if entry.GetDeleted() || entry.GetStatus() != enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING {
				return fmt.Errorf("Matching version data: %v", entry)
			}
			result, err := env.Client.QueryWorkflow(probe, parentID, "", "describe-deployment")
			if err != nil {
				return fmt.Errorf("query parent: %w", err)
			}
			var parent deploymentspb.QueryDescribeWorkerDeploymentResponse
			if err := result.Get(&parent); err != nil {
				return err
			}
			summary := parent.GetState().GetVersions()[version.DeploymentName+"."+version.BuildId]
			if summary.GetStatus() != enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING || summary.GetDrainageInfo().GetStatus() != enumspb.VERSION_DRAINAGE_STATUS_DRAINING {
				return fmt.Errorf("parent summary: %v", summary)
			}
			if err := checkDeploymentUpsert(probe, env, parentID, false); err != nil {
				return err
			}
			if err := checkDeploymentUpsert(probe, env, versionID, true); err != nil {
				return err
			}
			if err := check(enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING); err != nil {
				return err
			}
			fmt.Printf("reset_live_deployment history=%s queue=DRAINING revision=%d parent=DRAINING\n", history, entry.GetRevisionNumber())
			return nil
		}); err != nil {
			return fmt.Errorf("deployment propagation: %w", err)
		}
		return nil
	}}
}

// Require the SDK version upsert on the latest run, and walk back to the run
// that received reactivation so an early in-memory query cannot pass the test.
func checkDeploymentUpsert(ctx context.Context, env *Env, id string, requireSignal bool) error {
	desc, err := env.Client.DescribeWorkflowExecution(ctx, id, "")
	if err != nil {
		return err
	}
	latest := desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	w := resetWorkflow{env: env, id: id}
	run := latest
	for depth := 0; run != "" && depth < 10; depth++ {
		events, err := w.history(ctx, run)
		if err != nil {
			return err
		}
		if len(events) == 0 {
			return fmt.Errorf("empty deployment history %s", run)
		}
		upsert := false
		for _, event := range events {
			attrs := event.GetUpsertWorkflowSearchAttributesEventAttributes()
			if attrs.GetSearchAttributes().GetIndexedFields()["TemporalChangeVersion"] != nil {
				upsert = true
			}
			if requireSignal && depth > 0 && event.GetWorkflowExecutionSignaledEventAttributes().GetSignalName() == "reactivate-version" {
				fmt.Printf("deployment %s signal_run=%s latest=%s TemporalChangeVersion=true\n", id, run, latest)
				return nil
			}
		}
		if depth == 0 {
			if !upsert {
				return fmt.Errorf("missing TemporalChangeVersion upsert on %s run %s", id, latest)
			}
			if !requireSignal {
				return nil
			}
		}
		run = events[0].GetWorkflowExecutionStartedEventAttributes().GetContinuedExecutionRunId()
	}
	return fmt.Errorf("no continuation after reactivation for %s latest %s", id, latest)
}
