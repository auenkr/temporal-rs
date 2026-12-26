package scenarios

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// No checkpoint is supplied in the input. Attempt two must recover it from History.
func checkpointActivity(ctx context.Context) (string, error) {
	switch activity.GetInfo(ctx).Attempt {
	case 1:
		if activity.HasHeartbeatDetails(ctx) {
			return "", errors.New("unexpected initial heartbeat")
		}
		activity.RecordHeartbeat(ctx, uuid.NewString())
		return "", activity.ErrResultPending
	case 2:
		var checkpoint string
		if err := activity.GetHeartbeatDetails(ctx, &checkpoint); err != nil {
			return "", err
		}
		return checkpoint, nil
	default:
		return "", errors.New("unexpected attempt")
	}
}

func heartbeatRetryWorkflow(ctx workflow.Context) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute, HeartbeatTimeout: 2 * time.Second, RetryPolicy: &temporal.RetryPolicy{InitialInterval: 100 * time.Millisecond, MaximumAttempts: 2}})
	var value string
	err := workflow.ExecuteActivity(ctx, checkpointActivity).Get(ctx, &value)
	return value, err
}

func applicationHeartbeatRetry(ctx context.Context, e *Env) error {
	run, err := e.start(ctx, heartbeatRetryWorkflow)
	if err != nil {
		return err
	}
	var checkpoint string
	if err := eventually(ctx, 10*time.Second, func() error {
		d, err := e.Client.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		if err != nil {
			return err
		}
		if len(d.PendingActivities) != 1 {
			return fmt.Errorf("pending activities: %d", len(d.PendingActivities))
		}
		a := d.PendingActivities[0]
		details := a.GetHeartbeatDetails().GetPayloads()
		if a.GetState() != enumspb.PENDING_ACTIVITY_STATE_STARTED || a.GetActivityType().GetName() != "checkpointActivity" || a.GetAttempt() != 1 || a.GetLastHeartbeatTime() == nil || len(details) != 1 {
			return fmt.Errorf("checkpoint not ready: %v", a)
		}
		if err := json.Unmarshal(details[0].GetData(), &checkpoint); err != nil {
			return err
		}
		_, err = uuid.Parse(checkpoint)
		return err
	}); err != nil {
		return err
	}
	return verifyHeartbeatRetry(ctx, e, run, checkpoint)
}

func verifyHeartbeatRetry(ctx context.Context, e *Env, run client.WorkflowRun, checkpoint string) error {
	var restored string
	if err := run.Get(ctx, &restored); err != nil {
		return err
	}
	if restored != checkpoint {
		return fmt.Errorf("restored %q, expected %q", restored, checkpoint)
	}
	events := e.Client.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		ev, err := events.Next()
		if err != nil {
			return err
		}
		if ev.EventType == enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED {
			a := ev.GetActivityTaskStartedEventAttributes()
			if a.GetAttempt() != 2 || a.GetScheduledEventId() != 5 || a.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType() != enumspb.TIMEOUT_TYPE_HEARTBEAT {
				return fmt.Errorf("wrong retry start %v", a)
			}
		}
		if ev.EventType == enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED {
			a := ev.GetActivityTaskCompletedEventAttributes()
			payloads := a.GetResult().GetPayloads()
			if a.GetScheduledEventId() != 5 || a.GetStartedEventId() != 6 || len(payloads) != 1 || string(payloads[0].GetData()) != fmt.Sprintf("%q", checkpoint) {
				return fmt.Errorf("wrong retry completion %v", a)
			}
		}
	}
	return checkApplicationHistory(ctx, e, run, []enumspb.EventType{
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
	})
}
