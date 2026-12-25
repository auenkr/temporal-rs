package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
)

// ApplicationSubset runs the same scenario functions under both SDK workers.
func ApplicationSubset() []Scenario {
	var selected []Scenario
	for _, s := range All {
		switch s.Name {
		case "workflow_complete", "workflow_activity", "signal", "query", "visibility_list":
			selected = append(selected, s)
		}
	}
	return append(selected, Scenario{Name: "execution_timeout", Run: applicationExecutionTimeout}, Scenario{Name: "cancellation", Run: applicationCancellation}, Scenario{Name: "heartbeat_cancel", Run: applicationHeartbeatCancel}, Scenario{Name: "heartbeat_retry", Run: applicationHeartbeatRetry})
}

// SetupExternalApplication never constructs or starts a Go poller.
func SetupExternalApplication(ctx context.Context, c *cluster.Cluster, namespace string) (*Env, string, error) {
	env, err := setupNamespace(ctx, c, namespace, false)
	if err != nil {
		return nil, "", err
	}
	env.observed = new([]client.WorkflowRun)
	return env, taskQueue, nil
}

// VerifyApplication checks every run, including the three visibility fixtures.
// A process alone cannot prove that this worker actually consumed the tasks.
func (e *Env) VerifyApplication(ctx context.Context, identity string, iterations int) (int, int, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	workflows, activities := 0, 0
	for _, run := range *e.observed {
		events := e.Client.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		before := workflows
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				return 0, 0, err
			}
			var got string
			switch event.GetEventType() {
			case enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED:
				got = event.GetWorkflowTaskStartedEventAttributes().GetIdentity()
				workflows++
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
				got = event.GetActivityTaskStartedEventAttributes().GetIdentity()
				activities++
			default:
				continue
			}
			if got != identity {
				return 0, 0, fmt.Errorf("run %s event %d worker %q, want %q", run.GetRunID(), event.EventId, got, identity)
			}
		}
		if workflows == before {
			return 0, 0, fmt.Errorf("no workflow worker evidence for %s", run.GetRunID())
		}
	}
	if len(*e.observed) != 11*iterations || activities != 8*iterations || iterations < 1 {
		return 0, 0, fmt.Errorf("incomplete application evidence: %d runs, %d activity starts for %d iterations", len(*e.observed), activities, iterations)
	}
	return workflows, activities, nil
}

// Leave the normal signal waiter idle after the SDK poller completes its first task.
func applicationExecutionTimeout(ctx context.Context, e *Env) error {
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: taskQueue, WorkflowExecutionTimeout: 3 * time.Second}, waitWorkflow)
	if err != nil {
		return err
	}
	if e.observed != nil {
		*e.observed = append(*e.observed, run)
	}
	var timeout *temporal.TimeoutError
	if err := run.Get(ctx, nil); !errors.As(err, &timeout) {
		return fmt.Errorf("expected workflow timeout, got %v", err)
	}
	want := []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT}
	return checkApplicationHistory(ctx, e, run, want)
}

func applicationCancellation(ctx context.Context, e *Env) error {
	run, err := e.start(ctx, cancelWorkflow)
	if err != nil {
		return err
	}
	if err := cancelAfterTimer(ctx, e, run); err != nil {
		return err
	}
	return checkApplicationHistory(ctx, e, run, []enumspb.EventType{
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enumspb.EVENT_TYPE_TIMER_STARTED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enumspb.EVENT_TYPE_TIMER_CANCELED, enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
	})
}

func checkApplicationHistory(ctx context.Context, e *Env, run client.WorkflowRun, want []enumspb.EventType) error {
	events := e.Client.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var got []enumspb.EventType
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			return err
		}
		if event.EventId != int64(len(got)+1) {
			return fmt.Errorf("application history gap at %d", event.EventId)
		}
		got = append(got, event.EventType)
	}

	if !slices.Equal(got, want) {
		return fmt.Errorf("wrong application history %v, want %v", got, want)
	}
	return nil
}
