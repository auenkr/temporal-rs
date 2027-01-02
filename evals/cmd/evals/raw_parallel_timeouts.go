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
			if kind == "buffered-timeouts" && schedules[a.ScheduledEventId] != "trigger" && (flush == 0 || len(seen) != 0) {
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
		if seen[id] || s == nil || s.ScheduledEventId != a.ScheduledEventId || s.Attempt != 2 || prior == nil || !proto.Equal(s.LastFailure, prior) || a.RetryState != api.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED {
			return fmt.Errorf("invalid parallel timeout %s: %v start=%v", id, a, s)
		}
		seen[id] = true
		last := a.Failure.GetTimeoutFailureInfo()
		if id == "deadline" {
			if last.GetTimeoutType() != api.TIMEOUT_TYPE_START_TO_CLOSE || prior.GetTimeoutFailureInfo().GetTimeoutType() != api.TIMEOUT_TYPE_START_TO_CLOSE || last.LastHeartbeatDetails != nil {
				return fmt.Errorf("wrong deadline failure: %v", a)
			}
		} else if last.GetTimeoutType() != api.TIMEOUT_TYPE_HEARTBEAT || !proto.Equal(last.LastHeartbeatDetails, activityBeat(run, 2)) ||
			(id == "mixed" && (prior.Message != run.RunId || prior.GetApplicationFailureInfo().GetType() != "BeforeHeartbeat")) ||
			(id == "heartbeat" && (prior.GetTimeoutFailureInfo().GetTimeoutType() != api.TIMEOUT_TYPE_HEARTBEAT || prior.GetTimeoutFailureInfo().LastHeartbeatDetails != nil)) {
			return fmt.Errorf("wrong heartbeat failure %s: %v", id, a)
		}
		fmt.Printf("LOW %s id=%s schedule=%d start=%d end=%d timeout=%s\n", kind, id, a.ScheduledEventId, a.StartedEventId, e.EventId, last.TimeoutType)
	}
	if !seen["mixed"] || !seen["heartbeat"] || !seen["deadline"] || len(seen) != 3 {
		return fmt.Errorf("missing parallel timeouts: %v", seen)
	}
	return nil
}
