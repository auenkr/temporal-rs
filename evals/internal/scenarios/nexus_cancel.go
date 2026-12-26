package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	commonnexus "go.temporal.io/server/common/nexus"
)

const cancelReason = "standalone handoff"

func cancelAttempt(ctx context.Context, env *Env, id string, attempt int) error {
	call, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	queue := "standalone-" + id
	wf := env.Client.WorkflowService()
	task, err := wf.PollNexusTaskQueue(call, &workflowservice.PollNexusTaskQueueRequest{
		Namespace: env.Namespace, Identity: "cancel-control", TaskQueue: &taskqueuepb.TaskQueue{Name: queue},
	})
	if err != nil {
		return fmt.Errorf("cancel attempt %d: %w", attempt, err)
	}
	input := task.GetRequest().GetCancelOperation()
	if input.GetOperationToken() != "async-token" || input.GetService() != "completion" || input.GetOperation() != "capture" || task.GetRequest().GetHeader()["x-cancel-control"] != id {
		return fmt.Errorf("wrong cancel attempt %d: %v", attempt, task.GetRequest())
	}
	fmt.Printf("standalone cancellation attempt %d for %s\n", attempt, id)
	if attempt < 3 {
		_, err = wf.RespondNexusTaskFailed(call, &workflowservice.RespondNexusTaskFailedRequest{
			Namespace: env.Namespace, Identity: "cancel-control", TaskToken: task.TaskToken, PollerGroupId: task.PollerGroupId,
			Failure: &failurepb.Failure{Message: "retry cancellation", FailureInfo: &failurepb.Failure_NexusHandlerFailureInfo{
				NexusHandlerFailureInfo: &failurepb.NexusHandlerFailureInfo{Type: "UNAVAILABLE", RetryBehavior: enumspb.NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE},
			}},
		})
	} else {
		_, err = wf.RespondNexusTaskCompleted(call, &workflowservice.RespondNexusTaskCompletedRequest{
			Namespace: env.Namespace, Identity: "cancel-control", TaskToken: task.TaskToken, PollerGroupId: task.PollerGroupId,
			Response: &nexuspb.Response{Variant: &nexuspb.Response_CancelOperation{CancelOperation: &nexuspb.CancelOperationResponse{}}},
		})
	}
	return err
}

func seedCancellation(ctx context.Context, env *Env, req *historyservice.CompleteNexusOperationChasmRequest) (time.Time, error) {
	_, id, run, err := commonnexus.CompletionTarget(req.Completion)
	if err != nil {
		return time.Time{}, err
	}
	wf := env.Client.WorkflowService()
	request := &workflowservice.RequestCancelNexusOperationExecutionRequest{
		Namespace: env.Namespace, OperationId: id, RunId: run, RequestId: uuid.NewString(), Reason: cancelReason,
	}
	for range 2 {
		if _, err := wf.RequestCancelNexusOperationExecution(ctx, request); err != nil {
			return time.Time{}, err
		}
	}
	if err := cancelAttempt(ctx, env, id, 1); err != nil {
		return time.Time{}, err
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		desc, err := wf.DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace: env.Namespace, OperationId: id, RunId: run,
		})
		if err != nil {
			return time.Time{}, err
		}
		info := desc.GetInfo().GetCancellationInfo()
		if info.GetState() == enumspb.NEXUS_OPERATION_CANCELLATION_STATE_BACKING_OFF && info.GetAttempt() == 1 && info.GetLastAttemptFailure() != nil && info.GetNextAttemptScheduleTime() != nil {
			return info.GetNextAttemptScheduleTime().AsTime(), nil
		}
		if time.Now().After(deadline) {
			return time.Time{}, fmt.Errorf("Go did not persist cancellation backoff: %v", info)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
