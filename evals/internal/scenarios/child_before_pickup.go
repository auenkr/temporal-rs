package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc/codes"
)

// No worker listens on the child's unique queue while its parent is open.
func unpolledChildParent(ctx workflow.Context, id string) (string, error) {
	ctx = workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:        id,
		TaskQueue:         id,
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_TERMINATE,
	})
	var execution workflow.Execution
	err := workflow.ExecuteChildWorkflow(ctx, policyChild, false).GetChildWorkflowExecution().Get(ctx, &execution)
	return execution.RunID, err
}

func ChildBeforePickup(ctx context.Context, e *Env) error {
	id := "unpolled-" + uuid.NewString()
	parent, err := e.start(ctx, unpolledChildParent, id)
	if err != nil {
		return err
	}
	var run string
	if err := parent.Get(ctx, &run); err != nil || run == "" {
		return fmt.Errorf("child run %q: %v", run, err)
	}
	history := e.Client.GetWorkflowHistory(ctx, parent.GetID(), parent.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var initiated, started int64
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			return err
		}
		if a := event.GetStartChildWorkflowExecutionInitiatedEventAttributes(); a != nil {
			if initiated != 0 || a.GetWorkflowId() != id || a.GetTaskQueue().GetName() != id || a.GetParentClosePolicy() != enumspb.PARENT_CLOSE_POLICY_TERMINATE {
				return fmt.Errorf("unexpected child initiation for %s", id)
			}
			initiated = event.EventId
		}
		if a := event.GetChildWorkflowExecutionStartedEventAttributes(); a != nil {
			if started != 0 || initiated == 0 || a.GetInitiatedEventId() != initiated || a.GetWorkflowExecution().GetWorkflowId() != id || a.GetWorkflowExecution().GetRunId() != run {
				return fmt.Errorf("unexpected child start for %s", id)
			}
			started = event.EventId
		}
	}
	if started == 0 {
		return errors.New("missing child start")
	}
	child := e.Client.GetWorkflowHistory(ctx, id, run, true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for i := int64(1); i <= 3; i++ {
		if !child.HasNext() {
			return fmt.Errorf("missing child event %d", i)
		}
		event, err := child.Next()
		if err != nil || event.GetEventId() != i {
			return fmt.Errorf("child event %d: %v", i, err)
		}
		switch i {
		case 1:
			a := event.GetWorkflowExecutionStartedEventAttributes()
			if a.GetParentWorkflowExecution().GetWorkflowId() != parent.GetID() || a.GetParentWorkflowExecution().GetRunId() != parent.GetRunID() || a.GetParentInitiatedEventId() != initiated || a.GetParentWorkflowNamespace() != e.Namespace {
				return fmt.Errorf("wrong parent for %s", run)
			}
		case 2:
			if event.GetWorkflowTaskScheduledEventAttributes().GetTaskQueue().GetName() != id {
				return fmt.Errorf("wrong child queue for %s", run)
			}
		case 3:
			if event.GetWorkflowExecutionTerminatedEventAttributes().GetReason() != "by parent close policy" {
				return fmt.Errorf("unexpected child event before pickup %s", event.EventType)
			}
		}
	}
	e.terminated = append(e.terminated, childClose{id, run, 3})

	// Keep a long RPC deadline and cancel the outstanding poll at the observation boundary.
	quiet, cancel := context.WithTimeout(ctx, 65*time.Second)
	defer cancel()
	timer := time.AfterFunc(5*time.Second, cancel)
	defer timer.Stop()
	for quiet.Err() == nil {
		task, err := e.Client.WorkflowService().PollWorkflowTaskQueue(quiet, &wf.PollWorkflowTaskQueueRequest{
			Namespace: e.Namespace, TaskQueue: &taskqueuepb.TaskQueue{Name: id}, Identity: "after-child-close",
		})
		if len(task.GetTaskToken()) != 0 || task.GetWorkflowExecution() != nil {
			return fmt.Errorf("child task delivered after termination %s", run)
		}
		if err != nil && !(quiet.Err() == context.Canceled && (errors.Is(err, context.Canceled) || serviceerror.ToStatus(err).Code() == codes.Canceled)) {
			return err
		}
	}
	if ctx.Err() != nil || quiet.Err() != context.Canceled {
		return fmt.Errorf("interrupted post-close poll: %v", quiet.Err())
	}
	fmt.Printf("parent=%s initiated=%d started=%d child=%s run=%s closed before pickup no delivery for 5s\n", parent.GetRunID(), initiated, started, id, run)
	return nil
}
