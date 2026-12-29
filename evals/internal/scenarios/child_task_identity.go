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
	tokenpb "go.temporal.io/server/api/token/v1"
)

// Keep the parent open until a real worker has acquired the child's first task.
func heldChildParent(ctx workflow.Context, queue string) (string, error) {
	ctx = workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:        queue,
		TaskQueue:         queue,
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_TERMINATE,
	})
	var execution workflow.Execution
	if err := workflow.ExecuteChildWorkflow(ctx, policyChild, false).GetChildWorkflowExecution().Get(ctx, &execution); err != nil {
		return "", err
	}
	var release bool
	workflow.GetSignalChannel(ctx, finishSignal).Receive(ctx, &release)
	return execution.RunID, nil
}

func heldChildCompletion(ctx context.Context, e *Env) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	id := "held-" + uuid.NewString()
	parent, err := e.start(ctx, heldChildParent, id)
	if err != nil {
		return err
	}
	svc := e.Client.WorkflowService()
	task, err := svc.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{
		Namespace: e.Namespace, TaskQueue: &taskqueuepb.TaskQueue{Name: id}, Identity: "held-child",
	})
	if err != nil {
		return err
	}
	var token tokenpb.Task
	if err := token.Unmarshal(task.TaskToken); err != nil || token.WorkflowId != id || token.RunId != task.GetWorkflowExecution().GetRunId() || token.StartedEventId != task.StartedEventId || token.Attempt != 1 {
		return fmt.Errorf("unexpected held child task for %s: %v", id, err)
	}
	if err := e.Client.SignalWorkflow(ctx, parent.GetID(), parent.GetRunID(), finishSignal, true); err != nil {
		return err
	}
	var run string
	if err := parent.Get(ctx, &run); err != nil || run != token.RunId {
		return fmt.Errorf("child run %s, token run %s: %v", run, token.RunId, err)
	}
	closeEvents := e.Client.GetWorkflowHistory(ctx, id, run, true, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
	if !closeEvents.HasNext() {
		return errors.New("missing held child close")
	}
	end, err := closeEvents.Next()
	if err != nil || end.GetWorkflowExecutionTerminatedEventAttributes().GetReason() != "by parent close policy" {
		return fmt.Errorf("held child close %v: %v", end, err)
	}
	before, err := childTaskEvents(ctx, e, id, run, &token)
	if err != nil {
		return err
	}
	_, err = svc.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: e.Namespace, Identity: "held-child", TaskToken: task.TaskToken,
	})
	var missing *serviceerror.NotFound
	if !errors.As(err, &missing) || missing.Message != "Workflow task not found." {
		return fmt.Errorf("held child completion %T: %v", err, err)
	}
	after, err := childTaskEvents(ctx, e, id, run, &token)
	if err != nil || before != after {
		return fmt.Errorf("held child history changed: %v", err)
	}
	fmt.Printf("held child run=%s scheduled=%d started=%d late completion typed NotFound unchanged history\n", run, token.ScheduledEventId, token.StartedEventId)
	return nil
}

func childTaskEvents(ctx context.Context, e *Env, id, run string, token *tokenpb.Task) (string, error) {
	it := e.Client.GetWorkflowHistory(ctx, id, run, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var events string
	var scheduled, started, failed, closed int64
	for it.HasNext() {
		event, err := it.Next()
		if err != nil {
			return "", err
		}
		events += fmt.Sprintf(" %d=%s", event.EventId, event.EventType)
		if a := event.GetWorkflowTaskScheduledEventAttributes(); a != nil {
			scheduled = event.EventId
		}
		if a := event.GetWorkflowTaskStartedEventAttributes(); a != nil {
			started = event.EventId
			if scheduled == 0 || a.ScheduledEventId != scheduled {
				return "", fmt.Errorf("unlinked start %s", events)
			}
		}
		if token != nil && event.GetWorkflowTaskCompletedEventAttributes() != nil {
			return "", fmt.Errorf("unexpected completion %s", events)
		}
		if a := event.GetWorkflowTaskFailedEventAttributes(); a != nil {
			failed = event.EventId
			if a.ScheduledEventId != scheduled || a.StartedEventId != started {
				return "", fmt.Errorf("unlinked failure %s", events)
			}
		}
		if event.GetWorkflowExecutionTerminatedEventAttributes() != nil {
			closed = event.EventId
		}
	}
	fmt.Printf("child termination id=%s run=%s events=%s\n", id, run, events)
	if closed == 0 || (token != nil && (scheduled != token.ScheduledEventId || started != token.StartedEventId || started == 0 || failed != started+1 || closed != failed+1)) {
		return "", fmt.Errorf("termination identity mismatch %s", events)
	}
	return events, nil
}
