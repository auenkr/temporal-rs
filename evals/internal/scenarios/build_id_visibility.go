package scenarios

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
)

// Send the same unversioned stamp as Go's Test_BuildIdIndexedOnCompletion_UnversionedWorker.
// A private queue keeps the SDK worker from answering the task first.
func buildIDVisibility(ctx context.Context, e *Env) error {
	id := uuid.NewString()
	queue := "build-id-" + id
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: id, TaskQueue: queue, WorkflowExecutionTimeout: time.Minute,
	}, "build-id-visibility")
	if err != nil {
		return err
	}
	service := e.Client.WorkflowService()
	task, err := service.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: e.Namespace,
		TaskQueue: &taskqueuepb.TaskQueue{Name: queue},
		Identity:  id,
	})
	if err != nil {
		return err
	}
	if err := equal("polled run", task.GetWorkflowExecution().GetRunId(), run.GetRunID()); err != nil {
		return err
	}
	_, err = service.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace:          e.Namespace,
		Identity:           id,
		TaskToken:          task.TaskToken,
		WorkerVersionStamp: &commonpb.WorkerVersionStamp{BuildId: "1.0"},
		Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
			},
		}},
	})
	if err != nil {
		return err
	}
	return eventually(ctx, 30*time.Second, func() error {
		page, err := e.Client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Namespace: e.Namespace,
			Query:     fmt.Sprintf("RunId = '%s' AND BuildIds = 'unversioned:1.0' AND ExecutionStatus = 'Completed'", run.GetRunID()),
		})
		if err != nil {
			return err
		}
		if err := equal("indexed executions", len(page.GetExecutions()), 1); err != nil {
			return err
		}
		payload := page.Executions[0].GetSearchAttributes().GetIndexedFields()["BuildIds"]
		if payload == nil {
			return fmt.Errorf("listed execution has no BuildIds")
		}
		var ids []string
		if err := converter.GetDefaultDataConverter().FromPayload(payload, &ids); err != nil {
			return err
		}
		if !slices.Equal(ids, []string{"unversioned", "unversioned:1.0"}) {
			return fmt.Errorf("unexpected BuildIds %q", ids)
		}
		return nil
	})
}
