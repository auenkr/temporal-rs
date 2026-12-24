package scenarios

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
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

// ResetReactivation observes the signal at the version workflow's address. A passive
// recipient keeps every event visible without running a deployment worker.
func ResetReactivation(original string) Scenario {
	return Scenario{Name: "reset_reactivation", Once: true, Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		matching := matchingservice.NewMatchingServiceClient(conn)
		version := &deploymentpb.WorkerDeploymentVersion{DeploymentName: "reset-" + uuid.NewString(), BuildId: "inactive"}
		receiver := resetWorkflow{
			env: env, namespaceID: ns.GetNamespaceInfo().GetId(), queue: "receiver-" + uuid.NewString(),
			id: "temporal-sys-worker-deployment-version:" + version.DeploymentName + ":" + version.BuildId,
		}
		target, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: receiver.id, TaskQueue: receiver.queue}, "reactivation-receiver")
		if err != nil {
			return fmt.Errorf("start reactivation receiver: %w", err)
		}
		var want []string
		check := func() error {
			events, err := receiver.history(ctx, target.GetRunID())
			if err != nil {
				return err
			}
			var got []string
			for _, event := range events {
				signal := event.GetWorkflowExecutionSignaledEventAttributes()
				if signal == nil {
					continue
				}
				if signal.GetSignalName() != "reactivate-version" || signal.GetIdentity() != "history-service" || signal.GetInput() != nil {
					return fmt.Errorf("unexpected version signal: %v", signal)
				}
				got = append(got, signal.GetRequestId())
			}
			if !slices.Equal(got, want) {
				return fmt.Errorf("reactivation requests: got %v, want %v", got, want)
			}
			return nil
		}
		// Separate task queues give each reset a fresh membership lookup. The sender
		// deduplicates per namespace and deployment version across these queues.
		for _, tc := range []struct {
			status          enumspb.WorkerDeploymentVersionStatus
			revision        int64
			oneTime, signal bool
		}{
			{enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, 19, false, false},
			{enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE, 17, false, true},
			{enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE, 17, false, false},
			{enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE, 16, true, false},
			{enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE, 18, true, true},
		} {
			w := resetWorkflow{env: env, namespaceID: receiver.namespaceID, id: uuid.NewString(), queue: "reactivate-" + uuid.NewString()}
			run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: w.id, TaskQueue: w.queue}, "reset")
			if err != nil {
				return err
			}
			if err := w.completeTask(ctx, run.GetRunID(), false); err != nil {
				return err
			}
			_, err = matching.SyncDeploymentUserData(ctx, &matchingservice.SyncDeploymentUserDataRequest{
				NamespaceId: w.namespaceID, TaskQueue: w.queue, DeploymentName: version.DeploymentName,
				TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
				UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
					version.BuildId: {Status: tc.status, RevisionNumber: tc.revision},
				},
			})
			if err != nil {
				return fmt.Errorf("seed revision %d: %w", tc.revision, err)
			}
			override := &workflowpb.VersioningOverride{Override: &workflowpb.VersioningOverride_Pinned{
				Pinned: &workflowpb.VersioningOverride_PinnedOverride{
					Behavior: workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED, Version: version,
				},
			}}
			if tc.oneTime {
				override.Override = &workflowpb.VersioningOverride_OneTime{OneTime: &workflowpb.VersioningOverride_OneTimeOverride{TargetDeploymentVersion: version}}
			}
			op := &workflowpb.PostResetOperation{Variant: &workflowpb.PostResetOperation_UpdateWorkflowOptions_{
				UpdateWorkflowOptions: &workflowpb.PostResetOperation_UpdateWorkflowOptions{
					WorkflowExecutionOptions: &workflowpb.WorkflowExecutionOptions{VersioningOverride: override},
					UpdateMask:               &fieldmaskpb.FieldMask{Paths: []string{"versioning_override"}},
				},
			}}
			response, err := env.Client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
				Namespace: env.Namespace, WorkflowExecution: w.execution(run.GetRunID()), Reason: "reactivate",
				RequestId: uuid.NewString(), WorkflowTaskFinishEventId: 4, PostResetOperations: []*workflowpb.PostResetOperation{op},
			})
			if err != nil {
				return fmt.Errorf("reset revision %d: %w", tc.revision, err)
			}
			if response.GetRunId() == "" || response.GetRunId() == run.GetRunID() {
				return fmt.Errorf("no new run for revision %d", tc.revision)
			}
			if tc.signal {
				id := uuid.NewSHA1(uuid.Nil, []byte(fmt.Sprintf("reactivation-signal:%d", tc.revision)))
				want = append(want, id.String())
				if err := eventually(ctx, 10*time.Second, check); err != nil {
					return fmt.Errorf("revision %d: %w", tc.revision, err)
				}
			}
		}
		if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		if err := check(); err != nil {
			return fmt.Errorf("after Go takeover: %w", err)
		}
		return env.Cluster.SwapHistory(ctx, original)
	}}
}
