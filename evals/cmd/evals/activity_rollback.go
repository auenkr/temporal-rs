package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (c *restoreCluster) stopThroughRetry(ctx context.Context, timing *retryTiming) (func() error, error) {
	for index, peer := range c.peers {
		args := peer.Args
		if len(args) != 7 || args[5] != "--service" || args[6] != "history" {
			continue
		}
		if err := stopRestoreServer(peer); err != nil {
			return nil, fmt.Errorf("stop temporary History: %w", err)
		}
		c.peers[index] = nil
		if !time.Now().Before(timing.due) {
			return nil, fmt.Errorf("temporary History stopped too late")
		}
		fmt.Printf("temporary History stopped pid=%d remaining=%s\n", peer.Process.Pid, time.Until(timing.due))
		deadline := timing.due
		if os.Getenv("ROLLBACK_EXPIRED") == "true" {
			info, err := timing.state(ctx)
			if err != nil || info.FirstScheduledTime == nil || info.ScheduleToCloseTimeout.AsDuration() != 55*time.Second {
				return nil, fmt.Errorf("invalid schedule-to-close budget: %v", err)
			}
			deadline = info.FirstScheduledTime.AsTime().Add(info.ScheduleToCloseTimeout.AsDuration())
			if !deadline.After(timing.due) {
				return nil, fmt.Errorf("retry outside schedule-to-close budget")
			}
			fmt.Printf("schedule-to-close deadline=%s gap=%s\n", deadline, deadline.Sub(timing.due))
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Until(deadline.Add(2 * time.Second))):
		}
		info, err := timing.state(ctx)
		if err != nil || info.Attempt != 2 || info.StartedEventId != 0 || info.Stamp != 1 || !info.ScheduledTime.AsTime().Equal(timing.due) {
			return nil, fmt.Errorf("pending retry changed during outage: %v", err)
		}
		return func() error {
			replacement, err := c.launch(ctx, peer.Path, "rollback-passive", "history")
			if err == nil {
				c.peers[index] = replacement
				fmt.Printf("passive History restarted pid=%d\n", replacement.Process.Pid)
			}
			return err
		}, nil
	}
	return nil, fmt.Errorf("expected a separate temporary History process")
}

func (f *continuityFixture) verifyExpiredRetry(ctx context.Context, old, owner *restoreCluster, timing *retryTiming) error {
	activity := f.inflight
	until := time.Now().Add(8 * time.Second)
	for time.Now().Before(until) {
		call, cancel := context.WithDeadline(ctx, until.Add(2*time.Second))
		task, err := owner.workflow.PollActivityTaskQueue(call, activity.poll)
		cancel()
		if len(task.GetTaskToken()) != 0 || task.GetWorkflowExecution() != nil || (err != nil && status.Code(err) != codes.DeadlineExceeded) {
			return fmt.Errorf("unexpected late activity attempt=%d: %v", task.GetAttempt(), err)
		}
	}
	if err := awaitRestore(ctx, "rollback timeout replicated", func(call context.Context) error {
		h, err := fullLocalHistory(call, owner.workflow, f.name, activity.execution)
		if err != nil || len(h.GetEvents()) != 7 {
			return fmt.Errorf("expected timeout history: %v %v", h, err)
		}
		event := h.Events[5]
		attrs := event.GetActivityTaskTimedOutEventAttributes()
		failure := attrs.GetFailure()
		info := failure.GetTimeoutFailureInfo()
		deadline := h.Events[4].EventTime.AsTime().Add(55 * time.Second)
		if event.Version != 11 || event.EventTime.AsTime().Before(deadline) || !deadline.After(timing.due) || attrs.GetScheduledEventId() != 5 || attrs.GetStartedEventId() != 0 ||
			attrs.GetRetryState() != enums.RETRY_STATE_TIMEOUT || info.GetTimeoutType() != enums.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE || !proto.Equal(info.GetLastHeartbeatDetails(), activity.beat) ||
			failure.GetCause().GetMessage() != "retry after effect" || h.Events[6].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("unexpected rollback timeout: %v", event)
		}
		other, err := fullLocalHistory(call, old.workflow, f.name, activity.execution)
		if err != nil || !proto.Equal(h, other) {
			return fmt.Errorf("timeout histories differ: %v", err)
		}
		fmt.Printf("terminal timeout=%v retry=%v after_deadline=%s\n", info.TimeoutType, attrs.RetryState, event.EventTime.AsTime().Sub(deadline))
		return nil
	}); err != nil {
		return err
	}
	_, err := owner.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: f.name, TaskToken: activity.first.TaskToken, Identity: activity.poll.Identity})
	if status.Code(err) != codes.NotFound {
		return fmt.Errorf("expired attempt completion: %v", err)
	}
	for _, file := range []string{"calls", activity.execution.RunId + "-a"} {
		data, err := os.ReadFile(filepath.Join(f.dir, file))
		if err != nil || string(data) != "active attempt=1\n" {
			return fmt.Errorf("unexpected worker effects %q: %v", data, err)
		}
	}
	fmt.Println("rollback timeout verified attempts=1 keyed=1 completions=0 late_delivery=0")
	return nil
}
