package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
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
	return selected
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
	if len(*e.observed) != 7*iterations || activities != 4*iterations || iterations < 1 {
		return 0, 0, fmt.Errorf("incomplete application evidence: %d runs, %d activity starts for %d iterations", len(*e.observed), activities, iterations)
	}
	return workflows, activities, nil
}
