package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/payloads"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (c *restoreCluster) standaloneHistory() (int, *exec.Cmd) {
	for index, peer := range c.peers {
		if peer != nil && len(peer.Args) == 7 && peer.Args[5] == "--service" && peer.Args[6] == "history" {
			return index, peer
		}
	}
	return -1, nil
}

func (c *restoreCluster) stopThroughRetry(ctx context.Context, timing *retryTiming) (func() error, error) {
	if index, peer := c.standaloneHistory(); peer != nil {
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

func (f *continuityFixture) rejectLateDelivery(ctx context.Context, owner *restoreCluster, until time.Time) error {
	activity := f.inflight
	for time.Now().Before(until) {
		call, cancel := context.WithDeadline(ctx, until.Add(2*time.Second))
		task, err := owner.workflow.PollActivityTaskQueue(call, activity.poll)
		cancel()
		if len(task.GetTaskToken()) != 0 || task.GetWorkflowExecution() != nil || (err != nil && status.Code(err) != codes.DeadlineExceeded) {
			return fmt.Errorf("unexpected late activity attempt=%d: %v", task.GetAttempt(), err)
		}
	}
	return ctx.Err()
}

func (f *continuityFixture) verifyExpiredRetry(ctx context.Context, old, owner *restoreCluster, timing *retryTiming) error {
	activity := f.inflight
	if err := f.rejectLateDelivery(ctx, owner, time.Now().Add(8*time.Second)); err != nil {
		return err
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
	if err := f.checkTerminalAttempt(ctx, owner); err != nil {
		return err
	}
	fmt.Println("rollback timeout verified attempts=1 keyed=1 completions=0 late_delivery=0")
	return nil
}

func (f *continuityFixture) checkTerminalAttempt(ctx context.Context, owner *restoreCluster) error {
	activity := f.inflight
	_, err := owner.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: f.name, TaskToken: activity.first.TaskToken, Identity: activity.poll.Identity})
	if status.Code(err) != codes.NotFound {
		return fmt.Errorf("terminal attempt completion: %v", err)
	}
	for _, file := range []string{"calls", activity.execution.RunId + "-a"} {
		data, err := os.ReadFile(filepath.Join(f.dir, file))
		if err != nil || string(data) != "active attempt=1\n" {
			return fmt.Errorf("unexpected worker effects %q: %v", data, err)
		}
	}
	return nil
}

func (f *continuityFixture) requestActivityCancel(call context.Context, owner *restoreCluster) error {
	a := f.inflight
	if _, err := owner.workflow.SignalWorkflowExecution(call, &wf.SignalWorkflowExecutionRequest{
		Namespace: f.name, WorkflowExecution: a.execution, SignalName: "cancel-activity", RequestId: uuid.NewString(),
	}); err != nil {
		return err
	}
	task, err := owner.workflow.PollWorkflowTaskQueue(call, &wf.PollWorkflowTaskQueueRequest{Namespace: f.name, TaskQueue: a.poll.TaskQueue, Identity: a.poll.Identity})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), a.execution) || task.GetStartedEventId() != 8 {
		return fmt.Errorf("cancellation workflow task started=%d: %v", task.GetStartedEventId(), err)
	}
	request := &command.Command{CommandType: enums.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK, Attributes: &command.Command_RequestCancelActivityTaskCommandAttributes{
		RequestCancelActivityTaskCommandAttributes: &command.RequestCancelActivityTaskCommandAttributes{ScheduledEventId: 5},
	}}
	if _, err := owner.workflow.RespondWorkflowTaskCompleted(call, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: f.name, TaskToken: task.TaskToken, Identity: a.poll.Identity, Commands: []*command.Command{request},
	}); err != nil {
		return err
	}
	return nil
}

func (f *continuityFixture) cancelPendingRetry(ctx context.Context, owner, passive *restoreCluster, due time.Time) error {
	a := f.inflight
	call, cancel := context.WithDeadline(ctx, due)
	defer cancel()
	if err := f.requestActivityCancel(call, owner); err != nil {
		return err
	}
	h, err := fullLocalHistory(call, owner.workflow, f.name, a.execution)
	if err != nil || len(h.GetEvents()) != 12 {
		return fmt.Errorf("cancellation history %v: %v", h, err)
	}
	req := h.Events[9].GetActivityTaskCancelRequestedEventAttributes()
	terminal := h.Events[10].GetActivityTaskCanceledEventAttributes()
	if req.GetScheduledEventId() != 5 || req.GetWorkflowTaskCompletedEventId() != 9 || h.Events[9].Version != 2 || h.Events[10].Version != 2 ||
		terminal.GetScheduledEventId() != 5 || terminal.GetStartedEventId() != 0 || terminal.GetLatestCancelRequestedEventId() != 10 || terminal.GetIdentity() != a.poll.Identity ||
		!proto.Equal(terminal.GetDetails(), payloads.EncodeString("ACTIVITY_ID_NOT_STARTED")) || !h.Events[10].EventTime.AsTime().Before(due) || h.Events[11].GetWorkflowTaskScheduledEventAttributes() == nil {
		return fmt.Errorf("unexpected cancellation: %v %v", req, terminal)
	}
	if err := f.checkTerminalAttempt(call, owner); err != nil {
		return err
	}
	f.canceledHistory = h
	return awaitRestore(call, "cancellation replicated during backoff", func(probe context.Context) error {
		return f.checkCanceledHistory(probe, passive)
	})
}

func (f *continuityFixture) checkCanceledHistory(ctx context.Context, cell *restoreCluster) error {
	h, err := fullLocalHistory(ctx, cell.workflow, f.name, f.inflight.execution)
	if err != nil || !proto.Equal(h, f.canceledHistory) {
		return fmt.Errorf("%s cancellation history changed: %v %v", cell.name, h, err)
	}
	return nil
}

func (f *continuityFixture) finishRunningCancel(ctx context.Context, passive, owner *restoreCluster) error {
	a := f.inflight
	heartbeat := &wf.RecordActivityTaskHeartbeatRequest{
		Namespace: f.name, TaskToken: a.first.TaskToken, Identity: a.poll.Identity, Details: a.beat,
	}
	beat, err := owner.workflow.RecordActivityTaskHeartbeat(ctx, heartbeat)
	if err != nil || !beat.GetCancelRequested() {
		return fmt.Errorf("first promoted heartbeat missing cancellation: %v %v", beat, err)
	}
	fmt.Println("first promoted heartbeat saw cancellation")
	pendingRestart := os.Getenv("PENDING_CANCEL_RESTART") == "true"
	if pendingRestart {
		pending, err := fullLocalHistory(ctx, owner.workflow, f.name, a.execution)
		if err != nil || len(pending.GetEvents()) != 10 || pending.Events[9].GetActivityTaskCancelRequestedEventAttributes().GetScheduledEventId() != 5 {
			return fmt.Errorf("expected pending cancellation before restart: %v %v", pending, err)
		}
		f.canceledHistory = pending
		cursor, cursorErr := reverseReaderNext(ctx)
		fmt.Printf("before cancellation restart reverse reader=%d err=%v\n", cursor, cursorErr)
		if trace := owner.cancelStream; trace != nil {
			if (trace.mode == "durable" || trace.bootstrap != nil) && (cursorErr != nil || cursor <= 0) {
				return fmt.Errorf("missing pre-restart checkpoint: %d %v", cursor, cursorErr)
			}
			if unackedHigh() && os.Getenv("RESTORE_RUST_PEERS") == "matching_both" {
				trace.bootstrap.pauseSibling.Store(true)
			}
			trace.hold.Store(true)
			if _, err := trace.disconnect(); err != nil {
				return err
			}
		}
		restart := time.Now()
		if err := f.restartCancelOwner(ctx, owner); err != nil {
			return err
		}
		repeat, err := owner.workflow.RecordActivityTaskHeartbeat(ctx, heartbeat)
		if err != nil || !repeat.GetCancelRequested() {
			return fmt.Errorf("repeat heartbeat missing cancellation: %v %v", repeat, err)
		}
		if err := f.checkCanceledHistory(ctx, owner); err != nil {
			return err
		}
		fmt.Println("repeat heartbeat saw cancellation before acknowledgment")
		if trace := owner.cancelStream; trace == nil || trace.mode == "ready" {
			if trace != nil {
				close(trace.release)
			}
			if err := waitForReplicationAcks(ctx, passive.name, restart, time.Time{}); err != nil {
				return fmt.Errorf("reverse stream before worker acknowledgment: %w", err)
			}
		}
	}
	details := payloads.EncodeString("worker-canceled-" + a.execution.RunId)
	if _, err := owner.workflow.RespondActivityTaskCanceled(ctx, &wf.RespondActivityTaskCanceledRequest{
		Namespace: f.name, TaskToken: a.first.TaskToken, Identity: a.poll.Identity, Details: details,
	}); err != nil {
		return err
	}
	h, err := fullLocalHistory(ctx, owner.workflow, f.name, a.execution)
	if err != nil || len(h.GetEvents()) != 13 {
		return fmt.Errorf("running cancellation history: %v %v", h, err)
	}
	req := h.Events[9].GetActivityTaskCancelRequestedEventAttributes()
	start := h.Events[10].GetActivityTaskStartedEventAttributes()
	terminal := h.Events[11].GetActivityTaskCanceledEventAttributes()
	if h.Events[9].Version != 1 || req.GetScheduledEventId() != 5 || req.GetWorkflowTaskCompletedEventId() != 9 || start.GetAttempt() != 1 || start.GetScheduledEventId() != 5 ||
		h.Events[11].Version != 2 || terminal.GetScheduledEventId() != 5 || terminal.GetStartedEventId() != 11 || terminal.GetLatestCancelRequestedEventId() != 10 ||
		terminal.GetIdentity() != a.poll.Identity || !proto.Equal(terminal.GetDetails(), details) || h.Events[12].GetWorkflowTaskScheduledEventAttributes() == nil {
		return fmt.Errorf("invalid running cancellation: %v %v %v", req, start, terminal)
	}
	f.canceledHistory = h
	if err := f.checkTerminalAttempt(ctx, owner); err != nil {
		return err
	}
	if trace := owner.cancelStream; trace != nil {
		if err := trace.recoverTerminal(ctx, f, passive, owner); err != nil {
			return err
		}
	}
	if err := awaitRestore(ctx, "worker cancellation replicated", func(call context.Context) error {
		return f.checkCanceledHistory(call, passive)
	}); err != nil {
		return err
	}
	if !pendingRestart {
		if err := f.restartCancelOwner(ctx, owner); err != nil {
			return err
		}
		if err := f.checkTerminalAttempt(ctx, owner); err != nil {
			return err
		}
	}
	if err := f.checkCanceledHistory(ctx, owner); err != nil {
		return err
	}
	fmt.Println("running cancellation verified after restart")
	return nil
}

func (f *continuityFixture) restartCancelOwner(ctx context.Context, owner *restoreCluster) error {
	index, prior := owner.standaloneHistory()
	if prior == nil {
		return fmt.Errorf("expected isolated History owner")
	}
	if err := stopRestoreServer(prior); err != nil {
		return err
	}
	owner.peers[index] = nil
	binary := prior.Path
	if swapLow() && os.Getenv("RESTORE_RUST_PEERS") == "matching_both" {
		binary = os.Getenv("RUST_SERVER")
	}
	next, err := owner.launch(ctx, binary, "canceled-restart", "history")
	if err != nil {
		return err
	}
	owner.peers[index] = next
	fmt.Printf("canceled History restarted pid=%d->%d\n", prior.Process.Pid, next.Process.Pid)
	return awaitRestore(ctx, "worker cancellation recovered", func(call context.Context) error {
		return f.checkCanceledHistory(call, owner)
	})
}

func (f *continuityFixture) verifyCanceledRetry(ctx context.Context, old, owner *restoreCluster, due time.Time) error {
	if !time.Now().Before(due) {
		return fmt.Errorf("ownership returned after retry deadline")
	}
	fmt.Printf("canceled retry fenced remaining=%s\n", time.Until(due))
	if err := f.rejectLateDelivery(ctx, owner, due.Add(8*time.Second)); err != nil {
		return err
	}
	if err := f.checkTerminalAttempt(ctx, owner); err != nil {
		return err
	}
	for _, cell := range []*restoreCluster{old, owner} {
		if err := f.checkCanceledHistory(ctx, cell); err != nil {
			return err
		}
	}
	fmt.Printf("rollback cancellation verified after_due=%s keyed=1 completions=0 late_delivery=0\n", time.Since(due))
	return nil
}
