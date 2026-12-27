package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Start on the Rust frontend, poll Go matching, then send the token back to
// Go history via the Rust frontend. Use a private queue with no SDK worker.
func workflowSmoke(ctx context.Context, client workflowservice.WorkflowServiceClient, namespace string) (*commonpb.WorkflowExecution, *historypb.History, error) {
	return workflowSmokeFrom(ctx, client, client, namespace, 7243)
}

func smokeStartRequest(namespace string) *workflowservice.StartWorkflowExecutionRequest {
	id := uuid.NewString()
	queue := &taskqueuepb.TaskQueue{Name: "smoke-" + id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	return &workflowservice.StartWorkflowExecutionRequest{
		Namespace: namespace, WorkflowId: id, RequestId: uuid.NewString(),
		WorkflowType: &commonpb.WorkflowType{Name: "SmokeWorkflow"}, TaskQueue: queue,
		WorkflowExecutionTimeout: durationpb.New(2 * time.Minute),
		WorkflowTaskTimeout:      durationpb.New(20 * time.Second),
		Identity:                 "mixed-frontend-smoke",
	}
}

func workflowSmokeFrom(ctx context.Context, starter, client workflowservice.WorkflowServiceClient, namespace string, httpPort int) (*commonpb.WorkflowExecution, *historypb.History, error) {
	return workflowSmokeRequest(ctx, starter, client, namespace, httpPort, smokeStartRequest(namespace))
}

func workflowSmokeRequest(ctx context.Context, starter, client workflowservice.WorkflowServiceClient, namespace string, httpPort int, req *workflowservice.StartWorkflowExecutionRequest) (*commonpb.WorkflowExecution, *historypb.History, error) {
	id, queue := req.WorkflowId, req.TaskQueue
	// Let the Go peers learn the new namespace and the new frontend join
	// membership. Keep the same request ID across transient startup failures.
	startCtx, cancelStart := context.WithTimeout(ctx, 45*time.Second)
	defer cancelStart()
	var started *workflowservice.StartWorkflowExecutionResponse
	for {
		var err error
		started, err = starter.StartWorkflowExecution(startCtx, req)
		if err == nil {
			break
		}
		if startCtx.Err() != nil || (status.Code(err) != codes.Unavailable && status.Code(err) != codes.NotFound) {
			return nil, nil, fmt.Errorf("start workflow: %w", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	execution := &commonpb.WorkflowExecution{WorkflowId: id, RunId: started.GetRunId()}
	pollCtx, cancelPoll := context.WithTimeout(ctx, 65*time.Second)
	defer cancelPoll()
	// A long poll that began while Matching still saw the old owner can
	// expire empty. Poll again within the same deadline, as an SDK does.
	var task *workflowservice.PollWorkflowTaskQueueResponse
	for {
		var err error
		task, err = client.PollWorkflowTaskQueue(pollCtx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: namespace, TaskQueue: queue, Identity: req.Identity,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("poll workflow task: %w", err)
		}
		if len(task.TaskToken) != 0 || task.WorkflowExecution != nil || task.History != nil {
			break
		}
	}
	if execution.RunId == "" || !proto.Equal(task.GetWorkflowExecution(), execution) || len(task.GetTaskToken()) == 0 || len(task.GetHistory().GetEvents()) == 0 {
		return nil, nil, fmt.Errorf("expected a task with history for %v, received %v", execution, task.GetWorkflowExecution())
	}
	command := &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
				Result: &commonpb.Payloads{Payloads: []*commonpb.Payload{{
					Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte(`{"answer":42}`),
				}}},
			},
		},
	}
	_, err := client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: namespace, TaskToken: task.TaskToken, Identity: req.Identity, Commands: []*commandpb.Command{command},
	})
	if err != nil {
		return nil, nil, fmt.Errorf("complete workflow task: %w", err)
	}
	history, err := smokeHistory(ctx, client, namespace, execution, httpPort)
	return execution, history, err
}

func smokeHistory(ctx context.Context, client workflowservice.WorkflowServiceClient, namespace string, execution *commonpb.WorkflowExecution, httpPort int) (*historypb.History, error) {
	resp, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: namespace, Execution: execution,
	})
	if err != nil {
		return nil, fmt.Errorf("read workflow history: %w", err)
	}
	events := resp.GetHistory().GetEvents()
	want := []enumspb.EventType{
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
	}
	if len(events) != len(want) || len(resp.NextPageToken) != 0 {
		return nil, fmt.Errorf("expected one page with five workflow events, got %d events", len(events))
	}
	for i, event := range events {
		if event.GetEventType() != want[i] || event.GetEventId() != int64(i+1) {
			return nil, fmt.Errorf("unexpected event at index %d: %v", i, event)
		}
	}
	if err := checkHTTPResult(ctx, namespace, execution, httpPort); err != nil {
		return nil, err
	}
	return resp.History, nil
}
