package scenarios

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
)

// Deliberately leave the first delivery unanswered on a private queue.
var TimeoutVisibility = Scenario{Name: "workflow_timeout_visibility", Run: timeoutVisibility}

func timeoutVisibility(ctx context.Context, e *Env) error {
	id := uuid.NewString()
	queue := "timeout-" + id
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       id,
		TaskQueue:                queue,
		WorkflowTaskTimeout:      3 * time.Second,
		WorkflowExecutionTimeout: 2 * time.Minute,
	}, "timeout-visibility")
	if err != nil {
		return err
	}
	visible := func(status enumspb.WorkflowExecutionStatus) error {
		return eventually(ctx, 20*time.Second, func() error {
			page, err := e.Client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
				Namespace: e.Namespace,
				Query:     "WorkflowId = '" + id + "'",
			})
			if err != nil {
				return err
			}
			if len(page.Executions) != 1 {
				return fmt.Errorf("expected one visibility record, got %d", len(page.Executions))
			}
			row := page.Executions[0]
			if row.Execution.GetRunId() != run.GetRunID() || row.Status != status || row.TaskQueue != queue {
				return fmt.Errorf("unexpected visibility record %v, want status %v", row, status)
			}
			if status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED && (row.CloseTime == nil || row.HistoryLength != 8) {
				return fmt.Errorf("missing close time or wrong history length: %v", row)
			}
			return nil
		})
	}
	if err := visible(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING); err != nil {
		return fmt.Errorf("start visibility: %w", err)
	}
	service := e.Client.WorkflowService()
	poll := func() (*workflowservice.PollWorkflowTaskQueueResponse, error) {
		return service.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: e.Namespace,
			TaskQueue: &taskqueuepb.TaskQueue{Name: queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
			Identity:  "queue-eval",
		})
	}
	first, err := poll()
	if err != nil {
		return err
	}
	if len(first.TaskToken) == 0 || first.Attempt != 1 {
		return fmt.Errorf("expected first delivery, got attempt %d", first.Attempt)
	}
	ns, err := service.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: e.Namespace})
	if err != nil {
		return err
	}
	if err := verifyDuplicateStart(ctx, e.Namespace, ns.GetNamespaceInfo().GetId(), queue, first); err != nil {
		return err
	}
	second, err := poll()
	if err != nil {
		return err
	}
	if second.WorkflowExecution.GetRunId() != run.GetRunID() || second.Attempt != 2 || bytes.Equal(first.TaskToken, second.TaskToken) {
		return fmt.Errorf("expected redelivery for %s, got %v attempt %d", run.GetRunID(), second.WorkflowExecution, second.Attempt)
	}
	_, err = service.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: e.Namespace,
		Identity:  "queue-eval",
		TaskToken: first.TaskToken,
	})
	var stale *serviceerror.NotFound
	if !errors.As(err, &stale) {
		return fmt.Errorf("expected expired token rejection, got %v", err)
	}
	_, err = service.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: e.Namespace,
		Identity:  "queue-eval",
		TaskToken: second.TaskToken,
		Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{Result: &commonpb.Payloads{}},
			},
		}},
	})
	if err != nil {
		return fmt.Errorf("complete redelivery: %w", err)
	}
	if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT, 1); err != nil {
		return err
	}
	if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, 2); err != nil {
		return err
	}
	return visible(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED)
}
