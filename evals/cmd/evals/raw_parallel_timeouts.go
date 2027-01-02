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

func timerFreeTimeouts(kind string) bool {
	return kind == "timer-free-completed" || kind == "timer-free-failed"
}

func failedTimeouts(kind string) bool {
	return kind == "failed-timeouts" || kind == "drained-failed" || kind == "timer-free-failed"
}

func drainedTimeouts(kind string) bool {
	return kind == "drained-completed" || kind == "drained-failed" || timerFreeTimeouts(kind)
}

func bufferedTimeouts(kind string) bool {
	return kind == "buffered-timeouts" || failedTimeouts(kind)
}

func heartbeatAttempts(kind string) int32 {
	switch kind {
	case "timer-free-completed":
		return 1
	case "drained-completed":
		return 4
	case "drained-failed":
		return 5
	case "completed-timeouts", "failed-timeouts", "timer-free-failed":
		return 3
	default:
		return 2
	}
}

func timeoutDetails(kind string, run *common.WorkflowExecution, attempt int32) *common.Payloads {
	if timerFreeTimeouts(kind) {
		return nil
	}
	return activityBeat(run, attempt)
}

// Each activity has its own private queue. Let the timers run concurrently,
// including while a workflow task holds the buffered variant open.
func parallelTimeoutAttempts(ctx context.Context, client wf.WorkflowServiceClient, req *wf.StartWorkflowExecutionRequest, run *common.WorkflowExecution, schedules []*command.Command, tokens map[string][]byte, kind string) error {
	ctx, cancel := context.WithTimeout(ctx, 16*time.Second)
	defer cancel()
	beat := func(token []byte, attempt int32) error {
		if kind == "timer-free-completed" {
			return nil
		}
		_, err := client.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{
			Namespace: req.Namespace, Identity: req.Identity, TaskToken: token, Details: timeoutDetails(kind, run, attempt),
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
		if a.ActivityId == "queued" || a.ActivityId == "trigger" || a.RetryPolicy.MaximumAttempts == 1 {
			continue
		}
		poll, err := client.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, Identity: req.Identity, TaskQueue: a.TaskQueue})
		if err != nil || !proto.Equal(poll.GetWorkflowExecution(), run) || poll.GetActivityId() != a.ActivityId || poll.GetAttempt() != 2 {
			return fmt.Errorf("wrong retry for %s: %v", a.ActivityId, err)
		}
		if a.ActivityId == "heartbeat" && !proto.Equal(poll.HeartbeatDetails, timeoutDetails(kind, run, 1)) {
			return fmt.Errorf("missing first heartbeat on retry")
		}
		if a.ActivityId != "deadline" {
			if err := beat(poll.TaskToken, 2); err != nil {
				return err
			}
		}
		for attempt := int32(3); attempt <= a.RetryPolicy.MaximumAttempts; attempt++ {
			next, err := client.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, Identity: req.Identity, TaskQueue: a.TaskQueue})
			if err != nil || !proto.Equal(next.GetWorkflowExecution(), run) || next.GetActivityId() != a.ActivityId || next.GetAttempt() != attempt || !proto.Equal(next.GetHeartbeatDetails(), timeoutDetails(kind, run, attempt-1)) {
				return fmt.Errorf("missing previous heartbeat on attempt %d: %v", attempt, err)
			}
			if err := beat(next.TaskToken, attempt); err != nil {
				return err
			}
		}
	}
	return awaitRestoreFor(ctx, 8*time.Second, "parallel terminal timeouts", func(ctx context.Context) error {
		desc, err := client.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: req.Namespace, Execution: run})
		pending := desc.GetPendingActivities()
		ready := len(pending) == 1 && pending[0].ActivityId == "queued"
		if drainedTimeouts(kind) {
			ready = len(pending) == 0
		}
		if err != nil || !ready || desc.GetPendingWorkflowTask() == nil {
			return fmt.Errorf("waiting for %s, pending activities=%d: %v", kind, len(pending), err)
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
		if timerFreeTimeouts(kind) && (e.GetTimerStartedEventAttributes() != nil || e.GetTimerFiredEventAttributes() != nil) {
			return fmt.Errorf("unexpected user timer in %s", kind)
		}
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
			schedules[e.EventId] = a.ActivityId
		}
		if e.GetWorkflowTaskCompletedEventAttributes() != nil && len(schedules) != 0 && len(seen) == 0 {
			flush = e.EventId
		}
		if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
			starts[e.EventId] = a
			if kind == "timer-free-failed" && schedules[a.ScheduledEventId] == "trigger" {
				prior := a.LastFailure.GetTimeoutFailureInfo()
				if a.Attempt != 2 || prior.GetTimeoutType() != api.TIMEOUT_TYPE_HEARTBEAT || prior.GetLastHeartbeatDetails() != nil {
					return fmt.Errorf("invalid successful trigger retry: %v", a)
				}
				fmt.Println("LOW timer-free trigger succeeded on attempt two after heartbeat expiry")
			}
			if bufferedTimeouts(kind) && schedules[a.ScheduledEventId] != "trigger" && (flush == 0 || len(seen) != 0) {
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
		if id == "heartbeat" {
			attempt = heartbeatAttempts(kind)
		}
		if seen[id] || s == nil || s.ScheduledEventId != a.ScheduledEventId || s.Attempt != attempt || (prior == nil) != (attempt == 1) || !proto.Equal(s.LastFailure, prior) || a.RetryState != api.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED {
			return fmt.Errorf("invalid parallel timeout %s: %v start=%v", id, a, s)
		}
		seen[id] = true
		last := a.Failure.GetTimeoutFailureInfo()
		if id == "deadline" {
			if last.GetTimeoutType() != api.TIMEOUT_TYPE_START_TO_CLOSE || prior.GetTimeoutFailureInfo().GetTimeoutType() != api.TIMEOUT_TYPE_START_TO_CLOSE || last.LastHeartbeatDetails != nil {
				return fmt.Errorf("wrong deadline failure: %v", a)
			}
		} else if last.GetTimeoutType() != api.TIMEOUT_TYPE_HEARTBEAT || !proto.Equal(last.LastHeartbeatDetails, timeoutDetails(kind, run, attempt)) ||
			(id == "mixed" && (prior.Message != run.RunId || prior.GetApplicationFailureInfo().GetType() != "BeforeHeartbeat")) ||
			(id == "heartbeat" && attempt > 1 && (prior.GetTimeoutFailureInfo().GetTimeoutType() != api.TIMEOUT_TYPE_HEARTBEAT || prior.GetTimeoutFailureInfo().LastHeartbeatDetails != nil)) {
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
	result := activityBeat(run, heartbeatAttempts(kind))
	cause := &failure.Failure{Message: run.RunId, FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "RetriesExhausted"}}}
	cmd := &command.Command{CommandType: api.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{
		CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{Result: result},
	}}
	if failedTimeouts(kind) {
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
	if failedTimeouts(kind) {
		a := last.GetWorkflowExecutionFailedEventAttributes()
		if a.GetWorkflowTaskCompletedEventId() != done.EventId || !proto.Equal(a.GetFailure(), cause) || a.GetRetryState() != api.RETRY_STATE_RETRY_POLICY_NOT_SET {
			return nil, fmt.Errorf("wrong failure close: %v", a)
		}
	} else if a := last.GetWorkflowExecutionCompletedEventAttributes(); a.GetWorkflowTaskCompletedEventId() != done.EventId || !proto.Equal(a.GetResult(), result) {
		return nil, fmt.Errorf("wrong completion close: %v", a)
	}
	return h, checkParallelTimeouts(h, run, kind)
}
