package scenarios

import (
	"context"
	"fmt"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
)

// Check both sides of the relationship and reject duplicated child events, including on replay.
func verifyChildHistory(ctx context.Context, e *Env, run client.WorkflowRun) error {
	history := e.Client.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var initiated, started, completed int64
	var childID, childRun string
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			return err
		}
		switch event.GetEventType() {
		case enumspb.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED:
			if initiated != 0 {
				return fmt.Errorf("duplicate child initiation at %d", event.EventId)
			}
			initiated = event.EventId
			childID = event.GetStartChildWorkflowExecutionInitiatedEventAttributes().GetWorkflowId()
		case enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED:
			a := event.GetChildWorkflowExecutionStartedEventAttributes()
			if initiated == 0 || started != 0 || a.GetInitiatedEventId() != initiated || a.GetWorkflowExecution().GetWorkflowId() != childID {
				return fmt.Errorf("unexpected child start at %d", event.EventId)
			}
			started = event.EventId
			childRun = a.GetWorkflowExecution().GetRunId()
		case enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED:
			a := event.GetChildWorkflowExecutionCompletedEventAttributes()
			if started == 0 || completed != 0 || a.GetInitiatedEventId() != initiated || a.GetStartedEventId() != started ||
				a.GetWorkflowExecution().GetRunId() != childRun || a.GetWorkflowExecution().GetWorkflowId() != childID {
				return fmt.Errorf("unexpected child completion at %d", event.EventId)
			}
			completed = event.EventId
		}
	}
	if completed == 0 || childID == "" || childRun == "" {
		return fmt.Errorf("incomplete child history: initiated=%d started=%d completed=%d", initiated, started, completed)
	}
	child := e.Client.GetWorkflowHistory(ctx, childID, childRun, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	if !child.HasNext() {
		return fmt.Errorf("empty child history")
	}
	start, err := child.Next()
	if err != nil {
		return err
	}
	a := start.GetWorkflowExecutionStartedEventAttributes()
	if a.GetParentWorkflowExecution().GetWorkflowId() != run.GetID() || a.GetParentWorkflowExecution().GetRunId() != run.GetRunID() ||
		a.GetParentInitiatedEventId() != initiated || a.GetParentWorkflowNamespace() != e.Namespace {
		return fmt.Errorf("child %s/%s has unexpected parent", childID, childRun)
	}
	return wantResult(ctx, e.Client.GetWorkflow(ctx, childID, childRun), "hello")
}
