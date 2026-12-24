package scenarios

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// ResetOverrides exercises History's membership check against the selected Matching service.
func ResetOverrides(original string) Scenario {
	return Scenario{Name: "reset_overrides", Once: true, Run: func(ctx context.Context, env *Env) error {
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
		type result struct {
			w    resetWorkflow
			run  string
			want *workflowpb.VersioningOverride
		}
		var results []result
		for _, kind := range []string{"pinned", "one-time"} {
			queue := "reset-" + kind + "-" + uuid.NewString()
			run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "reset")
			if err != nil {
				return err
			}
			w := resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue}
			first := run.GetRunID()
			if err := w.completeTask(ctx, first, false); err != nil {
				return err
			}
			// The same deployment and build on an activity queue must not satisfy a workflow check.
			for _, queueType := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_ACTIVITY, enumspb.TASK_QUEUE_TYPE_WORKFLOW} {
				build := "member"
				if queueType == enumspb.TASK_QUEUE_TYPE_ACTIVITY {
					build = "activity-only"
				}
				_, err = matching.SyncDeploymentUserData(ctx, &matchingservice.SyncDeploymentUserDataRequest{
					NamespaceId: w.namespaceID, TaskQueue: queue, DeploymentName: "reset-deployment",
					TaskQueueTypes: []enumspb.TaskQueueType{queueType},
					UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
						build: {Status: enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, RevisionNumber: 1},
					},
				})
				if err != nil {
					return fmt.Errorf("seed %s: %w", queueType, err)
				}
			}
			for _, build := range []string{"activity-only", "member"} {
				version := &deploymentpb.WorkerDeploymentVersion{DeploymentName: "reset-deployment", BuildId: build}
				override := &workflowpb.VersioningOverride{Override: &workflowpb.VersioningOverride_Pinned{
					Pinned: &workflowpb.VersioningOverride_PinnedOverride{
						Behavior: workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED, Version: version,
					},
				}}
				if kind == "one-time" {
					override.Override = &workflowpb.VersioningOverride_OneTime{OneTime: &workflowpb.VersioningOverride_OneTimeOverride{TargetDeploymentVersion: version}}
				}
				op := &workflowpb.PostResetOperation{Variant: &workflowpb.PostResetOperation_UpdateWorkflowOptions_{
					UpdateWorkflowOptions: &workflowpb.PostResetOperation_UpdateWorkflowOptions{
						WorkflowExecutionOptions: &workflowpb.WorkflowExecutionOptions{VersioningOverride: override},
						UpdateMask:               &fieldmaskpb.FieldMask{Paths: []string{"versioning_override"}},
					},
				}}
				response, err := env.Client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
					Namespace: env.Namespace, WorkflowExecution: w.execution(first), Reason: kind,
					RequestId: uuid.NewString(), WorkflowTaskFinishEventId: 4,
					PostResetOperations: []*workflowpb.PostResetOperation{op},
				})
				if build == "activity-only" {
					var failed *serviceerror.FailedPrecondition
					want := fmt.Sprintf("Pinned version 'reset-deployment:activity-only' is not present in task queue '%s' of type 'Workflow'", queue)
					if !errors.As(err, &failed) || failed.Error() != want {
						return fmt.Errorf("%s rejection: got %v, want %s", kind, err, want)
					}
					current, err := env.Client.DescribeWorkflowExecution(ctx, w.id, "")
					if err != nil {
						return err
					}
					if err := equal("current run after rejected override", current.GetWorkflowExecutionInfo().GetExecution().GetRunId(), first); err != nil {
						return err
					}
					continue
				}
				if err != nil {
					return fmt.Errorf("%s member: %w", kind, err)
				}
				events, err := w.history(ctx, response.GetRunId())
				if err != nil {
					return err
				}
				found := 0
				for _, event := range events {
					if attrs := event.GetWorkflowExecutionOptionsUpdatedEventAttributes(); attrs != nil {
						found++
						if !proto.Equal(attrs.GetVersioningOverride(), override) {
							return fmt.Errorf("%s reset event: %v", kind, attrs)
						}
					}
				}
				if found != 1 {
					return fmt.Errorf("%s reset: %d options events", kind, found)
				}
				results = append(results, result{w, response.GetRunId(), override})
			}
		}
		if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		history, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer history.Close()
		for _, r := range results {
			state, err := historyservice.NewHistoryServiceClient(history).DescribeMutableState(ctx, &historyservice.DescribeMutableStateRequest{
				NamespaceId: r.w.namespaceID, Execution: r.w.execution(r.run),
			})
			if err != nil {
				return err
			}
			got := state.GetDatabaseMutableState().GetExecutionInfo().GetVersioningInfo().GetVersioningOverride()
			if !proto.Equal(got, r.want) {
				return fmt.Errorf("override after Go takeover: got %v, want %v", got, r.want)
			}
		}
		return env.Cluster.SwapHistory(ctx, original)
	}}
}
