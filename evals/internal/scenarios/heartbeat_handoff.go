package scenarios

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
)

// The isolated activity queue lets the probe keep both real tokens and control
// exactly when the old completion races the already-started retry.
func heartbeatHandoffWorkflow(ctx workflow.Context, queue string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{TaskQueue: queue, StartToCloseTimeout: time.Minute, HeartbeatTimeout: 8 * time.Second, RetryPolicy: &temporal.RetryPolicy{InitialInterval: 100 * time.Millisecond, MaximumAttempts: 2}})
	var value string
	err := workflow.ExecuteActivity(ctx, checkpointActivity).Get(ctx, &value)
	return value, err
}

func HeartbeatHandoff(original string, baseline bool) Scenario {
	return Scenario{Name: "heartbeat_handoff", Once: true, Run: func(ctx context.Context, e *Env) error {
		other := "rust"
		if original == "rust" {
			other = "go"
		}
		if baseline {
			other = "go"
		}
		for _, next := range []string{original, other} {
			if err := heartbeatTakeover(ctx, e, next, e.Cluster.CrashHistory); err != nil {
				return fmt.Errorf("History %s -> %s: %w", original, next, err)
			}
		}
		return e.Cluster.CrashHistory(ctx, original)
	}}
}

func heartbeatTakeover(ctx context.Context, e *Env, next string, replace func(context.Context, string) error) error {
	svc := e.Client.WorkflowService()
	ns, err := svc.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: e.Namespace})
	if err != nil {
		return err
	}
	queue := "checkpoint-" + uuid.NewString()
	run, err := e.start(ctx, heartbeatHandoffWorkflow, queue)
	if err != nil {
		return err
	}
	poll := func(attempt int32) (*workflowservice.PollActivityTaskQueueResponse, error) {
		for {
			task, err := svc.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{Namespace: e.Namespace, Identity: "heartbeat-handoff", TaskQueue: &taskqueuepb.TaskQueue{Name: queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}})
			if err != nil {
				return nil, err
			}
			if len(task.GetTaskToken()) == 0 {
				continue
			}
			if task.GetWorkflowExecution().GetRunId() != run.GetRunID() || task.GetAttempt() != attempt || task.GetActivityType().GetName() != "checkpointActivity" {
				return nil, fmt.Errorf("unexpected poll for attempt %d: %v", attempt, task)
			}
			return task, nil
		}
	}
	first, err := poll(1)
	if err != nil {
		return err
	}
	if len(first.GetHeartbeatDetails().GetPayloads()) != 0 {
		return fmt.Errorf("unexpected first checkpoint")
	}
	nsID := ns.GetNamespaceInfo().GetId()
	before, err := inspectRun(ctx, nsID, run)
	if err != nil {
		return err
	}
	checkpoint := uuid.NewString()
	dc := converter.GetDefaultDataConverter()
	details, err := dc.ToPayloads(checkpoint)
	if err != nil {
		return err
	}
	_, err = svc.RecordActivityTaskHeartbeat(ctx, &workflowservice.RecordActivityTaskHeartbeatRequest{Namespace: e.Namespace, Identity: "heartbeat-handoff", TaskToken: first.TaskToken, Details: details})
	if err != nil {
		return err
	}
	describe := func(attempt int32) error {
		d, err := svc.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{Namespace: e.Namespace, Execution: first.WorkflowExecution})
		if err != nil {
			return err
		}
		if len(d.PendingActivities) != 1 {
			return fmt.Errorf("attempt %d pending count %d", attempt, len(d.PendingActivities))
		}
		a := d.PendingActivities[0]
		if a.GetState() != enumspb.PENDING_ACTIVITY_STATE_STARTED || a.GetAttempt() != attempt || a.GetActivityId() != first.ActivityId || !proto.Equal(a.GetHeartbeatDetails(), details) || (attempt == 1 && a.GetLastHeartbeatTime() == nil) {
			return fmt.Errorf("attempt %d checkpoint mismatch: %v", attempt, a)
		}
		return nil
	}
	if err := describe(1); err != nil {
		return err
	}
	pid := e.Cluster.PIDs()["history"]
	if err := replace(ctx, next); err != nil {
		return err
	}
	retry, err := poll(2)
	if err != nil {
		return err
	}
	if bytes.Equal(first.TaskToken, retry.TaskToken) || retry.ActivityId != first.ActivityId || !proto.Equal(retry.HeartbeatDetails, details) {
		return fmt.Errorf("retry did not recover original activity checkpoint: %v", retry)
	}
	var restored string
	if err := dc.FromPayloads(retry.HeartbeatDetails, &restored); err != nil || restored != checkpoint {
		return fmt.Errorf("decode restored checkpoint %q: %v", restored, err)
	}
	after, err := inspectRun(ctx, nsID, run)
	if err != nil {
		return err
	}
	if pid == e.Cluster.PIDs()["history"] || before.shard != after.shard || before.epoch >= after.epoch || before.next != after.next {
		return fmt.Errorf("invalid History takeover: %d/%d -> %d/%d", before.epoch, before.next, after.epoch, after.next)
	}
	if err := describe(2); err != nil {
		return err
	}
	complete := func(token []byte, value string) error {
		result, err := dc.ToPayloads(value)
		if err != nil {
			return err
		}
		_, err = svc.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{Namespace: e.Namespace, Identity: "heartbeat-handoff", TaskToken: token, Result: result})
		return err
	}
	err = complete(first.TaskToken, "stale-"+checkpoint)
	var stale *serviceerror.NotFound
	if !errors.As(err, &stale) || stale.Error() != "invalid activityID or activity already timed out or invoking workflow is completed" {
		return fmt.Errorf("unexpected stale response: %T %v", err, err)
	}
	if err := describe(2); err != nil {
		return err
	}
	if err := complete(retry.TaskToken, restored); err != nil {
		return err
	}
	return verifyHeartbeatRetry(ctx, e, run, checkpoint)
}

// Repeat the shutdown on the replacement process, where the original stall occurred.
func HeartbeatGraceful(original string) Scenario {
	return Scenario{Name: "heartbeat_graceful", Run: func(ctx context.Context, e *Env) error {
		if original != "go" {
			return fmt.Errorf("graceful control requires Go History, got %s", original)
		}
		for i := 1; i <= 2; i++ {
			if err := heartbeatTakeover(ctx, e, original, e.Cluster.SwapHistory); err != nil {
				return fmt.Errorf("graceful restart %d: %w", i, err)
			}
		}
		return nil
	}}
}
