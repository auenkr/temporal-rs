package scenarios

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	servererrors "go.temporal.io/server/common/serviceerror"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// Bypass Matching so the outcome can only come from the replacement History host.
func verifyDuplicateStart(ctx context.Context, namespace, nsID, queue string, first *workflowservice.PollWorkflowTaskQueueResponse) error {
	events := first.GetHistory().GetEvents()
	if len(events) != 3 || events[2].GetEventId() != first.StartedEventId {
		return fmt.Errorf("expected initial start in first poll history")
	}
	start := events[2].GetWorkflowTaskStartedEventAttributes()
	if start.GetRequestId() == "" {
		return fmt.Errorf("missing workflow task start request ID")
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	h := historyservice.NewHistoryServiceClient(conn)
	req := &historyservice.RecordWorkflowTaskStartedRequest{
		NamespaceId:       nsID,
		WorkflowExecution: first.WorkflowExecution,
		ScheduledEventId:  start.ScheduledEventId,
		RequestId:         start.RequestId,
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: namespace,
			Identity:  "queue-eval",
			TaskQueue: &taskqueuepb.TaskQueue{Name: queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		},
	}
	replay, err := h.RecordWorkflowTaskStarted(ctx, req)
	if err != nil {
		return fmt.Errorf("same-request replay: %w", err)
	}
	if replay.StartedEventId != first.StartedEventId || replay.ScheduledEventId != start.ScheduledEventId || replay.Attempt != first.Attempt {
		return fmt.Errorf("replay changed task identity: %v", replay)
	}
	req.RequestId = uuid.NewString()
	_, err = h.RecordWorkflowTaskStarted(ctx, req)
	var duplicate *servererrors.TaskAlreadyStarted
	if !errors.As(servererrors.FromStatus(status.Convert(err)), &duplicate) {
		return fmt.Errorf("expected TaskAlreadyStarted for competing poll, got %v", err)
	}
	fmt.Printf("History reused start %d and rejected competing request for %s\n", first.StartedEventId, first.WorkflowExecution.GetRunId())
	return nil
}
