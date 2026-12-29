package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

func policyChild(ctx workflow.Context, fail bool) (string, error) {
	if fail {
		return "", temporal.NewApplicationError("child rejected", "ChildRejected")
	}
	var value string
	selector := workflow.NewSelector(ctx)
	selector.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) {})
	selector.AddReceive(workflow.GetSignalChannel(ctx, finishSignal), func(ch workflow.ReceiveChannel, _ bool) {
		ch.Receive(ctx, &value)
	})
	selector.Select(ctx)
	return value, ctx.Err()
}

func policyParent(ctx workflow.Context, policy enumspb.ParentClosePolicy, fail bool) (string, error) {
	ctx = workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:        workflow.GetInfo(ctx).WorkflowExecution.ID + "-child",
		ParentClosePolicy: policy,
	})
	future := workflow.ExecuteChildWorkflow(ctx, policyChild, fail)
	var execution workflow.Execution
	if err := future.GetChildWorkflowExecution().Get(ctx, &execution); err != nil {
		return "", err
	}
	if fail {
		err := future.Get(ctx, nil)
		var child *temporal.ChildWorkflowExecutionError
		var app *temporal.ApplicationError
		if !errors.As(err, &child) || !errors.As(err, &app) || app.Type() != "ChildRejected" {
			return "", fmt.Errorf("unexpected child failure %v", err)
		}
	}
	return execution.RunID, nil
}

func verifyChildPolicies(ctx context.Context, e *Env) error {
	for _, tc := range []struct {
		policy enumspb.ParentClosePolicy
		end    enumspb.EventType
	}{
		{enumspb.PARENT_CLOSE_POLICY_TERMINATE, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED},
		{enumspb.PARENT_CLOSE_POLICY_TERMINATE, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED},
		{enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED},
		{enumspb.PARENT_CLOSE_POLICY_ABANDON, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED},
	} {
		fail := tc.end == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED
		parent, err := e.start(ctx, policyParent, tc.policy, fail)
		if err != nil {
			return err
		}
		var runID string
		if err := parent.Get(ctx, &runID); err != nil {
			return fmt.Errorf("parent waiting for %v: %w", tc.end, err)
		}
		if runID == "" {
			return fmt.Errorf("missing child run for %v", tc.end)
		}
		id := parent.GetID() + "-child"
		if fail {
			n, err := e.countEvents(ctx, parent, enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED)
			if err != nil || n != 1 {
				return fmt.Errorf("parent child failure count %d, error %v", n, err)
			}
		}
		if tc.policy == enumspb.PARENT_CLOSE_POLICY_ABANDON {
			if err := e.Client.SignalWorkflow(ctx, id, runID, finishSignal, "survived"); err != nil {
				return err
			}
			if err := wantResult(ctx, e.Client.GetWorkflow(ctx, id, runID), "survived"); err != nil {
				return err
			}
		}
		history := e.Client.GetWorkflowHistory(ctx, id, runID, true, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
		if !history.HasNext() {
			return fmt.Errorf("missing child close for %v", tc.end)
		}
		end, err := history.Next()
		if err != nil {
			return err
		}
		if end.GetEventType() != tc.end {
			return fmt.Errorf("child closed with %v, expected %v", end.GetEventType(), tc.end)
		}
		if tc.end == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED && end.GetWorkflowExecutionTerminatedEventAttributes().GetReason() != "by parent close policy" {
			return fmt.Errorf("unexpected termination reason for %s", id)
		}
		if tc.end == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED && os.Getenv("CHILD_TASK_IDENTITY") == "true" {
			if _, err := childTaskEvents(ctx, e, id, runID, nil); err != nil {
				return err
			}
			if err := heldChildCompletion(ctx, e); err != nil {
				return err
			}
		}
	}
	return nil
}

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

const childCron = "@every 1h"

func cronParent(ctx workflow.Context) (string, error) {
	ctx = workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:        workflow.GetInfo(ctx).WorkflowExecution.ID + "-cron",
		CronSchedule:      childCron,
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_TERMINATE,
	})
	var child workflow.Execution
	if err := workflow.ExecuteChildWorkflow(ctx, policyChild, false).GetChildWorkflowExecution().Get(ctx, &child); err != nil {
		return "", err
	}
	return child.RunID, nil
}

// Closing the parent before the first tick must terminate the delayed child without dispatching it.
func verifyCronChild(ctx context.Context, e *Env) error {
	parent, err := e.start(ctx, cronParent)
	if err != nil {
		return err
	}
	var run string
	if err := parent.Get(ctx, &run); err != nil {
		return err
	}
	if run == "" {
		return fmt.Errorf("missing cron child run")
	}
	id := parent.GetID() + "-cron"
	var initiated int64
	h := e.Client.GetWorkflowHistory(ctx, parent.GetID(), parent.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for h.HasNext() {
		event, err := h.Next()
		if err != nil {
			return err
		}
		if a := event.GetStartChildWorkflowExecutionInitiatedEventAttributes(); a != nil {
			if initiated != 0 || a.GetCronSchedule() != childCron || a.GetWorkflowId() != id {
				return fmt.Errorf("unexpected cron initiation %v", a)
			}
			initiated = event.EventId
		}
	}
	if initiated == 0 {
		return fmt.Errorf("missing cron initiation")
	}
	h = e.Client.GetWorkflowHistory(ctx, id, run, true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for h.HasNext() {
		event, err := h.Next()
		if err != nil {
			return err
		}
		if event.EventId == 1 {
			a := event.GetWorkflowExecutionStartedEventAttributes()
			delay := a.GetFirstWorkflowTaskBackoff().AsDuration()
			if a.GetCronSchedule() != childCron || a.GetInitiator() != enumspb.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE || delay < time.Hour-time.Second || delay > time.Hour || a.GetParentInitiatedEventId() != initiated || a.GetParentWorkflowExecution().GetRunId() != parent.GetRunID() {
				return fmt.Errorf("unexpected cron start %v", a)
			}
		} else if event.EventId == 2 && event.GetWorkflowExecutionTerminatedEventAttributes().GetReason() == "by parent close policy" {
			return nil
		} else {
			return fmt.Errorf("unexpected delayed child event %v", event)
		}
	}
	return fmt.Errorf("missing delayed child termination")
}
