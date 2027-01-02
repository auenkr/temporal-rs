package main

import (
	"context"
	"fmt"
	"time"

	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
)

// Each activity has its own private queue. Let the timers run concurrently,
// including while a workflow task holds the buffered variant open.
func parallelTimeoutAttempts(ctx context.Context, client wf.WorkflowServiceClient, req *wf.StartWorkflowExecutionRequest, run *common.WorkflowExecution, schedules []*command.Command, tokens map[string][]byte) error {
	ctx, cancel := context.WithTimeout(ctx, 16*time.Second)
	defer cancel()
	beat := func(token []byte, attempt int32) error {
		_, err := client.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{
			Namespace: req.Namespace, Identity: req.Identity, TaskToken: token, Details: activityBeat(run, attempt),
		})
		return err
	}
	if err := beat(tokens["heartbeat"], 1); err != nil {
		return err
	}
	prior := &failure.Failure{Message: run.RunId, FailureInfo: &failure.Failure_ApplicationFailureInfo{
		ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "BeforeHeartbeat"},
	}}
	if _, err := client.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{
		Namespace: req.Namespace, Identity: req.Identity, TaskToken: tokens["mixed"], Failure: prior,
	}); err != nil {
		return err
	}
	for _, cmd := range schedules {
		a := cmd.GetScheduleActivityTaskCommandAttributes()
		if a.ActivityId == "queued" || a.ActivityId == "trigger" {
			continue
		}
		poll, err := client.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, Identity: req.Identity, TaskQueue: a.TaskQueue})
		if err != nil || !proto.Equal(poll.GetWorkflowExecution(), run) || poll.GetActivityId() != a.ActivityId || poll.GetAttempt() != 2 {
			return fmt.Errorf("wrong retry for %s: %v", a.ActivityId, err)
		}
		if a.ActivityId == "heartbeat" && !proto.Equal(poll.HeartbeatDetails, activityBeat(run, 1)) {
			return fmt.Errorf("missing first heartbeat on retry")
		}
		if a.ActivityId != "deadline" {
			if err := beat(poll.TaskToken, 2); err != nil {
				return err
			}
		}
		if a.ActivityId == "heartbeat" && a.RetryPolicy.MaximumAttempts == 3 {
			third, err := client.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, Identity: req.Identity, TaskQueue: a.TaskQueue})
			if err != nil || !proto.Equal(third.GetWorkflowExecution(), run) || third.GetActivityId() != a.ActivityId || third.GetAttempt() != 3 || !proto.Equal(third.GetHeartbeatDetails(), activityBeat(run, 2)) {
				return fmt.Errorf("missing second heartbeat on third attempt: %v", err)
			}
			if err := beat(third.TaskToken, 3); err != nil {
				return err
			}
		}
	}
	return awaitRestoreFor(ctx, 8*time.Second, "parallel terminal timeouts", func(ctx context.Context) error {
		desc, err := client.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: req.Namespace, Execution: run})
		if err != nil || len(desc.GetPendingActivities()) != 1 || desc.PendingActivities[0].ActivityId != "queued" || desc.GetPendingWorkflowTask() == nil {
			return fmt.Errorf("waiting for queued sibling only: %v", err)
		}
		return nil
	})
}

func checkParallelTimeouts(h *history.History, run *common.WorkflowExecution, kind string) error {
	schedules := make(map[int64]string)
	starts := make(map[int64]*history.ActivityTaskStartedEventAttributes)
	seen := make(map[string]bool)
	var flush int64
	for _, e := range h.Events {
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
			schedules[e.EventId] = a.ActivityId
		}
		if e.GetWorkflowTaskCompletedEventAttributes() != nil && len(schedules) != 0 && len(seen) == 0 {
			flush = e.EventId
		}
		if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
			starts[e.EventId] = a
			if (kind == "buffered-timeouts" || kind == "failed-timeouts") && schedules[a.ScheduledEventId] != "trigger" && (flush == 0 || len(seen) != 0) {
				return fmt.Errorf("expected all timeout starts after the task and before results")
			}
		}
		a := e.GetActivityTaskTimedOutEventAttributes()
		if a == nil {
			continue
		}
		id := schedules[a.ScheduledEventId]
		s := starts[a.StartedEventId]
		prior := a.Failure.GetCause()
		attempt := int32(2)
		if id == "heartbeat" && (kind == "completed-timeouts" || kind == "failed-timeouts") {
			attempt = 3
		}
		if seen[id] || s == nil || s.ScheduledEventId != a.ScheduledEventId || s.Attempt != attempt || prior == nil || !proto.Equal(s.LastFailure, prior) || a.RetryState != api.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED {
			return fmt.Errorf("invalid parallel timeout %s: %v start=%v", id, a, s)
		}
		seen[id] = true
		last := a.Failure.GetTimeoutFailureInfo()
		if id == "deadline" {
			if last.GetTimeoutType() != api.TIMEOUT_TYPE_START_TO_CLOSE || prior.GetTimeoutFailureInfo().GetTimeoutType() != api.TIMEOUT_TYPE_START_TO_CLOSE || last.LastHeartbeatDetails != nil {
				return fmt.Errorf("wrong deadline failure: %v", a)
			}
		} else if last.GetTimeoutType() != api.TIMEOUT_TYPE_HEARTBEAT || !proto.Equal(last.LastHeartbeatDetails, activityBeat(run, attempt)) ||
			(id == "mixed" && (prior.Message != run.RunId || prior.GetApplicationFailureInfo().GetType() != "BeforeHeartbeat")) ||
			(id == "heartbeat" && (prior.GetTimeoutFailureInfo().GetTimeoutType() != api.TIMEOUT_TYPE_HEARTBEAT || prior.GetTimeoutFailureInfo().LastHeartbeatDetails != nil)) {
			return fmt.Errorf("wrong heartbeat failure %s: %v", id, a)
		}
		fmt.Printf("LOW %s id=%s schedule=%d start=%d end=%d timeout=%s attempt=%d\n", kind, id, a.ScheduledEventId, a.StartedEventId, e.EventId, last.TimeoutType, attempt)
	}
	if !seen["mixed"] || !seen["heartbeat"] || !seen["deadline"] || len(seen) != 3 {
		return fmt.Errorf("missing parallel timeouts: %v", seen)
	}
	return nil
}

func closeParallelTimeouts(ctx context.Context, client wf.WorkflowServiceClient, req *wf.StartWorkflowExecutionRequest, run *common.WorkflowExecution, kind string, task func(bool, ...*command.Command) error) (*history.History, error) {
	result := activityBeat(run, 3)
	cause := &failure.Failure{Message: run.RunId, FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "RetriesExhausted"}}}
	cmd := &command.Command{CommandType: api.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{
		CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{Result: result},
	}}
	if kind == "failed-timeouts" {
		cmd = &command.Command{CommandType: api.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION, Attributes: &command.Command_FailWorkflowExecutionCommandAttributes{
			FailWorkflowExecutionCommandAttributes: &command.FailWorkflowExecutionCommandAttributes{Failure: cause},
		}}
	}
	if err := task(false, cmd); err != nil {
		return nil, err
	}
	h, err := fullLocalHistory(ctx, client, req.Namespace, run)
	if err != nil || len(h.GetEvents()) < 2 {
		return nil, fmt.Errorf("missing %s history: %v", kind, err)
	}
	last := h.Events[len(h.Events)-1]
	done := h.Events[len(h.Events)-2]
	if done.GetWorkflowTaskCompletedEventAttributes() == nil {
		return nil, fmt.Errorf("missing final workflow task")
	}
	if kind == "failed-timeouts" {
		a := last.GetWorkflowExecutionFailedEventAttributes()
		if a.GetWorkflowTaskCompletedEventId() != done.EventId || !proto.Equal(a.GetFailure(), cause) || a.GetRetryState() != api.RETRY_STATE_RETRY_POLICY_NOT_SET {
			return nil, fmt.Errorf("wrong failure close: %v", a)
		}
	} else if a := last.GetWorkflowExecutionCompletedEventAttributes(); a.GetWorkflowTaskCompletedEventId() != done.EventId || !proto.Equal(a.GetResult(), result) {
		return nil, fmt.Errorf("wrong completion close: %v", a)
	}
	return h, checkParallelTimeouts(h, run, kind)
}
