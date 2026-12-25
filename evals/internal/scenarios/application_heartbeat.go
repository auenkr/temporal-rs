package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

func heartbeatWork(ctx context.Context, marker string) (string, error) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		activity.RecordHeartbeat(ctx, marker)
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
		}
	}
}

func heartbeatCancelWorkflow(ctx workflow.Context) error {
	active := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute, HeartbeatTimeout: 2 * time.Second, WaitForCancellation: true})
	err := workflow.ExecuteActivity(active, heartbeatWork, "ready").Get(active, nil)
	if !temporal.IsCanceledError(err) {
		return fmt.Errorf("expected activity cancellation, got %v", err)
	}
	cleanup, _ := workflow.NewDisconnectedContext(ctx)
	value, err := runEcho(cleanup, "cleanup")
	if err != nil {
		return err
	}
	if value != "cleanup" {
		return errors.New("unexpected cleanup result")
	}
	return temporal.NewCanceledError()
}

func applicationHeartbeatCancel(ctx context.Context, e *Env) error {
	run, err := e.start(ctx, heartbeatCancelWorkflow)
	if err != nil {
		return err
	}
	// A retryable activity's start event may not be durable until it closes.
	if err := eventually(ctx, 30*time.Second, func() error {
		d, err := e.Client.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		if err != nil {
			return err
		}
		if len(d.PendingActivities) != 1 {
			return fmt.Errorf("pending activities: %d", len(d.PendingActivities))
		}
		a := d.PendingActivities[0]
		details := a.GetHeartbeatDetails().GetPayloads()
		if a.GetState() != enumspb.PENDING_ACTIVITY_STATE_STARTED || a.GetActivityType().GetName() != "heartbeatWork" || a.GetAttempt() != 1 || a.GetLastHeartbeatTime() == nil || len(details) != 1 || string(details[0].GetData()) != `"ready"` {
			return fmt.Errorf("heartbeat not ready: %v", a)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := e.Client.CancelWorkflow(ctx, run.GetID(), run.GetRunID()); err != nil {
		return err
	}
	var canceled *temporal.CanceledError
	if err := run.Get(ctx, nil); !errors.As(err, &canceled) {
		return fmt.Errorf("expected canceled workflow, got %v", err)
	}
	return checkApplicationHistory(ctx, e, run, []enumspb.EventType{
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
	})
}
