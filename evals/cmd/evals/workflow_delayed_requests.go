package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const backoffNamespace = "delayed-sws-backoff"

func delayedRequests(ctx context.Context, api wf.WorkflowServiceClient, ns, impl string) error {
	for _, withStart := range []bool{false, true} {
		if err := delayedRequestCase(ctx, api, ns, impl, withStart, false); err != nil {
			return fmt.Errorf("delayed frontend=%s withStart=%t: %w", impl, withStart, err)
		}
	}
	if os.Getenv("EVALS_SWS_BACKOFF") == "true" {
		for _, timer := range []bool{false, true} {
			if err := delayedRequestCase(ctx, api, backoffNamespace, impl, true, timer); err != nil {
				return fmt.Errorf("configured frontend=%s timer=%t: %w", impl, timer, err)
			}
		}
	}
	return nil
}

func delayedRequestCase(ctx context.Context, api wf.WorkflowServiceClient, ns, impl string, withStart, timer bool) error {
	delay := 5 * time.Minute
	if timer {
		delay = 10 * time.Second
	}
	run, err := startDelayedRun(ctx, api, ns, delay)
	if err != nil {
		return err
	}
	queue := &taskqueuepb.TaskQueue{Name: run.WorkflowId}
	const identity = "delayed-worker"
	id := uuid.NewString()
	var first *historypb.History
	for attempt := range 2 {
		var link *commonpb.Link
		if withStart {
			resp, err := api.SignalWithStartWorkflowExecution(ctx, &wf.SignalWithStartWorkflowExecutionRequest{
				Namespace: ns, WorkflowId: run.WorkflowId, RequestId: id, SignalName: "early", Identity: identity,
				WorkflowType: &commonpb.WorkflowType{Name: "DelayedClose"}, TaskQueue: queue,
			})
			if err != nil || resp.GetRunId() != run.RunId || resp.GetStarted() {
				return fmt.Errorf("signal with start: %v %v", resp, err)
			}
			link = resp.SignalLink
		} else {
			resp, err := api.SignalWorkflowExecution(ctx, &wf.SignalWorkflowExecutionRequest{
				Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: run.WorkflowId},
				RequestId: id, SignalName: "early", Identity: identity,
			})
			if err != nil {
				return err
			}
			link = resp.Link
		}
		event := link.GetWorkflowEvent()
		if event.GetRunId() != run.RunId || event.GetWorkflowId() != run.WorkflowId || event.GetNamespace() != ns ||
			event.GetRequestIdRef().GetRequestId() != id || event.GetRequestIdRef().GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
			return fmt.Errorf("wrong signal link: %v", link)
		}
		h, err := fullLocalHistory(ctx, api, ns, run)
		if err != nil {
			return err
		}
		if attempt == 0 {
			first = h
		} else if !proto.Equal(first, h) {
			return fmt.Errorf("duplicate changed history: %v -> %v", first, h)
		}
	}

	// Plain Signal preserves backoff. SignalWithStart on a running workflow
	// schedules the task under the pinned default configuration.
	want := []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED}
	scheduled := withStart && ns != backoffNamespace
	if scheduled {
		want = append(want, enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED)
	}
	read := func() (*historypb.History, error) {
		h, err := fullLocalHistory(ctx, api, ns, run)
		if err != nil || len(h.GetEvents()) != len(want) {
			return nil, fmt.Errorf("expected %v, got %v: %v", want, h, err)
		}
		for i, kind := range want {
			if h.Events[i].EventType != kind || h.Events[i].EventId != int64(i+1) {
				return nil, fmt.Errorf("event %d expected %v: %v", i+1, kind, h.Events[i])
			}
		}
		return h, nil
	}
	h, err := read()
	if err != nil {
		return err
	}
	sig := h.Events[1].GetWorkflowExecutionSignaledEventAttributes()
	if sig.GetRequestId() != id || sig.GetIdentity() != identity || sig.GetSignalName() != "early" {
		return fmt.Errorf("signal attributes: %v", sig)
	}
	if timer {
		return checkBackoffTimer(ctx, api, ns, impl, run, queue, h, delay)
	}
	cancel := &wf.RequestCancelWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: run, RequestId: uuid.NewString(), FirstExecutionRunId: uuid.NewString(),
		Identity: identity, Reason: "cancel before start",
	}
	if _, err := api.RequestCancelWorkflowExecution(ctx, cancel); status.Code(err) != codes.NotFound {
		return fmt.Errorf("wrong first run: %v", err)
	}
	if _, err := read(); err != nil {
		return err
	}
	cancel.FirstExecutionRunId = run.RunId
	for range 2 {
		if _, err := api.RequestCancelWorkflowExecution(ctx, cancel); err != nil {
			return err
		}
	}
	cancelIndex := len(want)
	want = append(want, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED)
	if !scheduled {
		want = append(want, enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED)
	}
	h, err = read()
	if err != nil {
		return err
	}
	attr := h.Events[cancelIndex].GetWorkflowExecutionCancelRequestedEventAttributes()
	if attr.GetCause() != cancel.Reason || attr.GetIdentity() != identity {
		return fmt.Errorf("cancel attributes: %v", attr)
	}
	poll, stop := context.WithTimeout(ctx, 20*time.Second)
	task, err := api.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: identity})
	stop()
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || len(task.GetTaskToken()) == 0 {
		return fmt.Errorf("poll before start: %v %v", task, err)
	}
	want = append(want, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED)
	h, err = read()
	if err != nil || !proto.Equal(h, task.GetHistory()) {
		return fmt.Errorf("task history differs: %v %v %v", h, task.GetHistory(), err)
	}
	cmd := &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CancelWorkflowExecutionCommandAttributes{
			CancelWorkflowExecutionCommandAttributes: &commandpb.CancelWorkflowExecutionCommandAttributes{},
		},
	}
	if _, err := api.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: ns, TaskToken: task.TaskToken, Identity: identity, Commands: []*commandpb.Command{cmd},
	}); err != nil {
		return err
	}
	want = append(want, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED)
	if _, err := api.RequestCancelWorkflowExecution(ctx, cancel); err != nil {
		return err
	}
	if _, err := api.SignalWorkflowExecution(ctx, &wf.SignalWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: run, SignalName: "late", RequestId: uuid.NewString(),
	}); status.Code(err) != codes.NotFound {
		return fmt.Errorf("signal after cancellation: %v", err)
	}
	if _, err := read(); err != nil {
		return err
	}
	if err := checkWorkflowDuration(ctx, api, ns, impl, run, enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED); err != nil {
		return err
	}
	fmt.Printf("Delayed requests frontend=%s withStart=%t events=%d canceled before execution backoff=%t\n", impl, withStart, len(want), ns == backoffNamespace)
	return nil
}

// Poll before the deadline so a missing timer cannot be hidden by another mutation.
func checkBackoffTimer(ctx context.Context, api wf.WorkflowServiceClient, ns, impl string, run *commonpb.WorkflowExecution, queue *taskqueuepb.TaskQueue, before *historypb.History, delay time.Duration) error {
	return finishSignalTask(ctx, api, ns, impl, run, queue, before, delay, 2)
}

// scheduled is the zero-based position of the only task schedule. For an
// immediate wake-up it is already in before, followed by any later signals.
func finishSignalTask(ctx context.Context, api wf.WorkflowServiceClient, ns, impl string, run *commonpb.WorkflowExecution, queue *taskqueuepb.TaskQueue, before *historypb.History, delay time.Duration, scheduled int) error {
	const worker = "backoff-worker"
	poll, cancel := context.WithTimeout(ctx, 40*time.Second)
	task, err := api.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: worker})
	cancel()
	events := task.GetHistory().GetEvents()
	prefix := len(before.Events)
	started := max(prefix, scheduled+1)
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || len(events) != started+1 ||
		!proto.Equal(before, &historypb.History{Events: events[:prefix]}) ||
		events[scheduled].GetWorkflowTaskScheduledEventAttributes() == nil ||
		events[started].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != events[scheduled].EventId {
		return fmt.Errorf("timer task: %v %v", task, err)
	}
	elapsed := events[scheduled].EventTime.AsTime().Sub(events[0].EventTime.AsTime())
	// Persisted timer deadlines have millisecond precision.
	if (scheduled == prefix && elapsed < delay-time.Millisecond) || (scheduled < prefix && elapsed >= delay) {
		return fmt.Errorf("unexpected task schedule after %s for delay %s at index %d", elapsed, delay, scheduled)
	}
	cmd := &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
		},
	}
	if _, err := api.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: ns, TaskToken: task.TaskToken, Identity: worker, Commands: []*commandpb.Command{cmd},
	}); err != nil {
		return err
	}
	closed, err := fullLocalHistory(ctx, api, ns, run)
	completed := len(events)
	if err != nil || len(closed.GetEvents()) != completed+2 || !proto.Equal(task.History, &historypb.History{Events: closed.Events[:completed]}) ||
		closed.Events[completed].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != events[started].EventId ||
		closed.Events[completed+1].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != closed.Events[completed].EventId {
		return fmt.Errorf("timer completion: %v %v", closed, err)
	}
	fmt.Printf("SignalWithStart timer frontend=%s duplicate=unchanged events=%d elapsed=%s\n", impl, len(closed.Events), elapsed)
	return nil
}
