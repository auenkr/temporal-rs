package scenarios

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	commonnexus "go.temporal.io/server/common/nexus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const cancelReason = "standalone handoff"

func cancelAttempt(ctx context.Context, env *Env, id string, attempt int) error {
	return answerCancel(ctx, env, id, attempt, attempt < 3)
}

func answerCancel(ctx context.Context, env *Env, id string, attempt int, retry bool) error {
	return answerCancelEndpoint(ctx, env, id, attempt, retry, "")
}

func answerCancelEndpoint(ctx context.Context, env *Env, id string, attempt int, retry bool, endpoint string) error {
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
	if endpoint != "" && task.GetRequest().GetEndpoint() != endpoint {
		return fmt.Errorf("cancel endpoint got %q want %q", task.GetRequest().GetEndpoint(), endpoint)
	}
	input := task.GetRequest().GetCancelOperation()
	if input.GetOperationToken() != "async-token" || input.GetService() != "completion" || input.GetOperation() != "capture" || task.GetRequest().GetHeader()["x-cancel-control"] != id {
		return fmt.Errorf("wrong cancel attempt %d", attempt)
	}
	fmt.Printf("standalone cancellation attempt %d for %s\n", attempt, id)
	if retry {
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

func requestCancellation(ctx context.Context, env *Env, req *historyservice.CompleteNexusOperationChasmRequest, closed bool) error {
	_, id, run, err := commonnexus.CompletionTarget(req.Completion)
	if err != nil {
		return err
	}
	wf := env.Client.WorkflowService()
	request := &workflowservice.RequestCancelNexusOperationExecutionRequest{
		Namespace: env.Namespace, OperationId: id, RequestId: "cancel-" + id, Reason: cancelReason,
	}
	for _, runID := range []string{"", run} {
		request.RunId = runID
		deadline := time.Now().Add(8 * time.Second)
		_, err := wf.RequestCancelNexusOperationExecution(ctx, request)
		for err != nil && strings.Contains(err.Error(), "connect: connection refused") && time.Now().Before(deadline) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
			_, err = wf.RequestCancelNexusOperationExecution(ctx, request)
		}
		if err != nil {
			return fmt.Errorf("cancel request run=%q closed=%v: %w", runID, closed, err)
		}
	}
	request.RequestId = uuid.NewString()
	_, err = wf.RequestCancelNexusOperationExecution(ctx, request)
	want := "cancellation already requested"
	if closed {
		want = "operation already completed"
	}
	if serviceerror.ToStatus(err).Code() != codes.FailedPrecondition || !strings.Contains(err.Error(), want) {
		return fmt.Errorf("conflicting cancellation expected %q: %T %v", want, err, err)
	}
	return nil
}

func seedCancellation(ctx context.Context, env *Env, req *historyservice.CompleteNexusOperationChasmRequest) (time.Time, error) {
	if err := requestCancellation(ctx, env, req, false); err != nil {
		return time.Time{}, err
	}
	_, id, run, err := commonnexus.CompletionTarget(req.Completion)
	if err != nil {
		return time.Time{}, err
	}
	if err := cancelAttempt(ctx, env, id, 1); err != nil {
		return time.Time{}, err
	}
	return cancellationBackoff(ctx, env, id, run)
}

func cancellationBackoff(ctx context.Context, env *Env, id, run string) (time.Time, error) {
	wf := env.Client.WorkflowService()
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

func resumeCancellation(ctx context.Context, env *Env, req *historyservice.CompleteNexusOperationChasmRequest, retryAt time.Time) error {
	if !time.Now().Before(retryAt) {
		return fmt.Errorf("handoff missed cancellation backoff: %v", retryAt)
	}
	_, id, _, err := commonnexus.CompletionTarget(req.Completion)
	if err != nil {
		return err
	}
	if err := requestCancellation(ctx, env, req, false); err != nil {
		return err
	}
	for _, attempt := range []int{2, 3} {
		if err := cancelAttempt(ctx, env, id, attempt); err != nil {
			return err
		}
		if time.Now().Before(retryAt.Add(-time.Second)) {
			return fmt.Errorf("attempt %d bypassed cancellation backoff", attempt)
		}
		retryAt = time.Now().Add(8 * time.Second)
	}
	return nil
}

func checkCancellation(info *nexuspb.NexusOperationExecutionCancellationInfo) error {
	if info.GetState() != enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED || info.GetAttempt() != 3 || info.GetReason() != cancelReason || info.GetRequestedTime() == nil || info.GetLastAttemptCompleteTime() == nil || info.GetLastAttemptFailure() != nil || info.GetNextAttemptScheduleTime() != nil {
		return fmt.Errorf("cancellation after handoff: %v", info)
	}
	return nil
}

func finishReverseCancellation(ctx context.Context, env *Env, history historyservice.HistoryServiceClient, req *historyservice.CompleteNexusOperationChasmRequest) error {
	_, id, run, err := commonnexus.CompletionTarget(req.Completion)
	if err != nil {
		return err
	}
	retryAt, err := cancellationBackoff(ctx, env, id, run)
	if err != nil {
		return err
	}
	if err := resumeCancellation(ctx, env, req, retryAt); err != nil {
		return err
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		desc, err := env.Client.WorkflowService().DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace: env.Namespace, OperationId: id, RunId: run,
		})
		if err != nil {
			return err
		}
		if desc.GetInfo().GetStatus() != enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING {
			return fmt.Errorf("acceptance closed operation: %v", desc)
		}
		if err := checkCancellation(desc.GetInfo().GetCancellationInfo()); err == nil {
			break
		} else if time.Now().After(deadline) {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
	if _, err := history.CompleteNexusOperationChasm(ctx, req); err != nil {
		return err
	}
	if _, err := history.CompleteNexusOperationChasm(ctx, req); status.Code(err) != codes.FailedPrecondition {
		return fmt.Errorf("reverse completion replay: %v", err)
	}
	return requestCancellation(ctx, env, req, true)
}
