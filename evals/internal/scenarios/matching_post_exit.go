package scenarios

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

// MatchingPostExit isolates History dispatch from polls already in flight at SIGTERM.
func MatchingPostExit(ctx context.Context, e *Env) error {
	dir := os.Getenv("MATCHING_TRACE_DIR")
	if dir == "" {
		return fmt.Errorf("post-exit control requires Matching tracing")
	}
	if err := e.Cluster.StopService("matching"); err != nil {
		return err
	}
	marker := filepath.Join(dir, "offline")
	if err := os.WriteFile(marker, nil, 0600); err != nil {
		return err
	}
	queue := "post-exit-" + uuid.NewString()
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: queue, TaskQueue: queue, WorkflowExecutionTimeout: 2 * time.Minute,
	}, completeWorkflow, "retry")
	if err != nil {
		return err
	}
	// Hold the same outage after StartWorkflowExecution acknowledges each run.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(5 * time.Second):
	}
	if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 1); err != nil {
		return err
	}
	if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, 0); err != nil {
		return err
	}
	if err := os.Remove(marker); err != nil {
		return err
	}
	if err := e.Cluster.StartService(ctx, "matching"); err != nil {
		return err
	}
	if err := eventually(ctx, 45*time.Second, func() error { return e.wantBacklog(ctx, queue, 1) }); err != nil {
		return err
	}
	w := worker.New(e.Client, queue, worker.Options{})
	w.RegisterWorkflow(completeWorkflow)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	if err := wantResult(ctx, run, "completed:retry"); err != nil {
		return err
	}
	for kind, count := range map[enumspb.EventType]int{
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED:      1,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED:        1,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:      1,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED:         0,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT:      0,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED: 1,
	} {
		if err := e.wantEvents(ctx, run, kind, count); err != nil {
			return err
		}
	}
	return nil
}
