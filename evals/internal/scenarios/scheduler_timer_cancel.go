package scenarios

import (
	"context"
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/workflow"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
)

func SchedulerTimerCancel(original string) Scenario {
	return schedulerScenario(original, "scheduler_timer_cancel")
}

func SchedulerTimerCancelRestart(original string) Scenario {
	return schedulerScenario(original, "scheduler_timer_cancel_restart")
}

func SchedulerTimerCancelPending(original string) Scenario {
	return schedulerScenario(original, "scheduler_timer_cancel_pending")
}

func SchedulerTimerTerminate(original string) Scenario {
	return schedulerScenario(original, "scheduler_timer_terminate")
}

func checkTimerTermination(ctx context.Context, env *Env, id string, inv *schedulerpb.InvokerState) error {
	if len(inv.CancelWorkflows) != 0 || len(inv.TerminateWorkflows) != 0 {
		return fmt.Errorf("waiting for termination acknowledgment: %v", inv)
	}
	leader, replacement := inv.BufferedStarts[0], inv.BufferedStarts[1]
	history := env.Client.GetWorkflowHistory(ctx, leader.WorkflowId, leader.RunId, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var closed time.Time
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			return err
		}
		if event.GetWorkflowExecutionCancelRequestedEventAttributes() != nil {
			return fmt.Errorf("unexpected cancel before termination: %v", event)
		}
		if termination := event.GetWorkflowExecutionTerminatedEventAttributes(); termination != nil {
			if !closed.IsZero() || termination.Identity != "temporal-scheduler-"+env.Namespace+"-"+id || termination.Reason != "terminated by schedule overlap policy" {
				return fmt.Errorf("unexpected termination: %v", event)
			}
			closed = event.EventTime.AsTime()
		}
	}
	if closed.IsZero() || !closed.Equal(leader.Completed.CloseTime.AsTime()) || !closed.Equal(replacement.DesiredTime.AsTime()) {
		return fmt.Errorf("termination close %v did not release replacement: %v", closed, inv)
	}
	started, err := env.Client.GetWorkflowHistory(ctx, replacement.WorkflowId, replacement.RunId, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
	if err != nil {
		return err
	}
	if started.GetWorkflowExecutionStartedEventAttributes() == nil || started.EventTime.AsTime().Before(closed) {
		return fmt.Errorf("replacement started before termination at %v: %v", closed, started)
	}
	fmt.Printf("scheduler terminate leader=%s closed=%v replacement=%s started=%v\n", leader.RunId, closed, replacement.RunId, started.EventTime.AsTime())
	return nil
}

func cancelTimerWorkflow(ctx workflow.Context, input string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return bufferedWorkflow(ctx, input)
}

func checkTimerCancellation(ctx context.Context, env *Env, id string, inv *schedulerpb.InvokerState, blocked bool) error {
	if len(inv.CancelWorkflows) != 0 || len(inv.TerminateWorkflows) != 0 {
		return fmt.Errorf("waiting for cancellation acknowledgment: %v", inv)
	}
	leader, replacement := inv.BufferedStarts[0], inv.BufferedStarts[1]
	history := env.Client.GetWorkflowHistory(ctx, leader.WorkflowId, leader.RunId, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var requested int64
	var closed time.Time
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			return err
		}
		if request := event.GetWorkflowExecutionCancelRequestedEventAttributes(); request != nil {
			if requested != 0 || request.Identity != "temporal-scheduler-"+env.Namespace+"-"+id || request.Cause != "cancelled by schedule overlap policy" {
				return fmt.Errorf("unexpected cancellation request: %v", event)
			}
			requested = event.EventId
		}
		if event.GetWorkflowExecutionCanceledEventAttributes() != nil {
			if requested == 0 || event.EventId <= requested {
				return fmt.Errorf("canceled before request: %v", event)
			}
			closed = event.EventTime.AsTime()
		}
	}
	if requested == 0 || blocked != closed.IsZero() {
		return fmt.Errorf("cancellation event=%d close=%v blocked=%t", requested, closed, blocked)
	}
	if blocked {
		return nil
	}
	started, err := env.Client.GetWorkflowHistory(ctx, replacement.WorkflowId, replacement.RunId, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
	if err != nil {
		return err
	}
	if started.GetWorkflowExecutionStartedEventAttributes() == nil || started.EventTime.AsTime().Before(closed) {
		return fmt.Errorf("replacement started before cancellation closed at %v: %v", closed, started)
	}
	fmt.Printf("scheduler cancel leader=%s requestEvent=%d closed=%v replacement=%s started=%v\n", leader.RunId, requested, closed, replacement.RunId, started.EventTime.AsTime())
	return nil
}
