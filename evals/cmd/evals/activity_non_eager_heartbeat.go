package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	tokens "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func nonEagerHeartbeat(ctx context.Context, cell *restoreCluster, req *wf.StartActivityExecutionRequest) (*wf.PollActivityTaskQueueResponse, error) {
	client := cell.workflow
	for _, single := range []bool{true, false} {
		control := proto.Clone(req).(*wf.StartActivityExecutionRequest)
		control.ActivityId, control.RequestId, control.TaskQueue.Name = uuid.NewString(), uuid.NewString(), uuid.NewString()
		if single {
			control.RetryPolicy.MaximumAttempts = 1
		} else {
			control.HeartbeatTimeout = nil
		}
		task, err := nonEagerPickup(ctx, cell, control)
		if err != nil {
			return nil, fmt.Errorf("control single=%t: %w", single, err)
		}
		_, err = client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: req.Namespace, TaskToken: task.TaskToken, Identity: req.Identity})
		if err != nil {
			return nil, fmt.Errorf("control completion: %w", err)
		}
	}
	return nonEagerPickup(ctx, cell, req)
}

func nonEagerPickup(ctx context.Context, cell *restoreCluster, req *wf.StartActivityExecutionRequest) (*wf.PollActivityTaskQueueResponse, error) {
	client := cell.workflow
	var start *wf.StartActivityExecutionResponse
	var rejection error
	if err := awaitRestore(ctx, "non-eager start response", func(call context.Context) error {
		var err error
		start, err = client.StartActivityExecution(call, req)
		if status.Code(err) == codes.Unimplemented {
			rejection = err
			return nil
		}
		return err
	}); err != nil {
		return nil, err
	}
	if rejection != nil {
		return nil, fmt.Errorf("non-eager attempts=%d heartbeat=%t rejected: %w", req.RetryPolicy.MaximumAttempts, req.HeartbeatTimeout != nil, rejection)
	}
	if start.GetEagerActivityTask() != nil || start.GetRunId() == "" {
		return nil, fmt.Errorf("expected scheduled run without eager task")
	}
	query := &wf.DescribeActivityExecutionRequest{Namespace: req.Namespace, ActivityId: req.ActivityId, RunId: start.RunId, IncludeOutcome: true}
	resp, err := client.DescribeActivityExecution(ctx, query)
	info := resp.GetInfo()
	if err != nil || info.GetRunId() != start.RunId || info.GetEagerExecutionAccepted() || info.GetAttempt() != 1 || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_SCHEDULED || info.GetRetryPolicy().GetMaximumAttempts() != req.RetryPolicy.MaximumAttempts || info.GetHeartbeatTimeout().AsDuration() != req.HeartbeatTimeout.AsDuration() || resp.GetOutcome() != nil {
		return nil, fmt.Errorf("non-eager scheduled state=%s attempt=%d: %v", info.GetRunState(), info.GetAttempt(), err)
	}
	wait, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	poll := &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, TaskQueue: req.TaskQueue, Identity: req.Identity}
	task, err := client.PollActivityTaskQueue(wait, poll)
	var token tokens.Task
	if err != nil || proto.Unmarshal(task.GetTaskToken(), &token) != nil || token.ActivityAttemptStamp != 1 || task.GetAttempt() != 1 || task.GetStartedTime() == nil || task.GetActivityId() != req.ActivityId || task.GetActivityRunId() != start.RunId || task.GetHeartbeatTimeout().AsDuration() != req.HeartbeatTimeout.AsDuration() {
		return nil, fmt.Errorf("non-eager pickup attempt=%d stamp=%d: %v", task.GetAttempt(), token.ActivityAttemptStamp, err)
	}
	fmt.Printf("non-eager attempts=%d heartbeat=%t scheduled=1 matching=1\n", req.RetryPolicy.MaximumAttempts, req.HeartbeatTimeout != nil)
	return task, nil
}
