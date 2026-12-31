package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The backoff setting controls signals to existing runs. On creation the
// requested start delay must apply even in the default namespace.
func createDelayedWithSignal(ctx context.Context, api wf.WorkflowServiceClient, defaultNS, impl string) error {
	for _, ns := range []string{defaultNS, backoffNamespace} {
		if err := signalCreateCase(ctx, api, ns, impl); err != nil {
			return fmt.Errorf("SignalWithStart create frontend=%s namespace=%s: %w", impl, ns, err)
		}
	}
	return nil
}

func signalCreateCase(ctx context.Context, api wf.WorkflowServiceClient, ns, impl string) error {
	const delay = 10 * time.Second
	id := "signal-create-" + uuid.NewString()
	payload := func(value string) *commonpb.Payloads {
		return &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte(value)}}}
	}
	req := &wf.SignalWithStartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: id, RequestId: uuid.NewString(), Identity: "signal-creator",
		WorkflowType:             &commonpb.WorkflowType{Name: "DelayedSignalCreate"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: id},
		WorkflowExecutionTimeout: durationpb.New(5 * time.Minute),
		WorkflowStartDelay:       durationpb.New(delay),
		Input:                    payload("start"),
		SignalName:               "initial",
		SignalInput:              payload("signal"),
	}
	create := api.SignalWithStartWorkflowExecution
	concurrent := os.Getenv("EVALS_SWS_CONCURRENT") == "true"
	if concurrent {
		create = concurrentSignalCreate
	}
	created, err := create(ctx, req)
	if err != nil || !created.GetStarted() || created.GetRunId() == "" || created.GetFirstExecutionRunId() != created.GetRunId() {
		return fmt.Errorf("create: %v %v", created, err)
	}
	run := &commonpb.WorkflowExecution{WorkflowId: id, RunId: created.RunId}
	link := created.GetSignalLink().GetWorkflowEvent()
	if link.GetNamespace() != ns || link.GetWorkflowId() != id || link.GetRunId() != run.RunId ||
		link.GetRequestIdRef().GetRequestId() != req.RequestId || link.GetRequestIdRef().GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
		return fmt.Errorf("signal link: %v", link)
	}
	initial, err := fullLocalHistory(ctx, api, ns, run)
	if err != nil || len(initial.GetEvents()) != 2 {
		return fmt.Errorf("initial history: %v %v", initial, err)
	}
	start := initial.Events[0].GetWorkflowExecutionStartedEventAttributes()
	signal := initial.Events[1].GetWorkflowExecutionSignaledEventAttributes()
	if initial.Events[0].EventId != 1 || initial.Events[1].EventId != 2 ||
		!proto.Equal(start.GetFirstWorkflowTaskBackoff(), req.WorkflowStartDelay) || !proto.Equal(start.GetInput(), req.Input) ||
		signal.GetSignalName() != req.SignalName || signal.GetRequestId() != req.RequestId || signal.GetIdentity() != req.Identity ||
		!proto.Equal(signal.GetInput(), req.SignalInput) {
		return fmt.Errorf("start/signal attributes: %v", initial)
	}
	replay := func(events int) error {
		before, err := fullLocalHistory(ctx, api, ns, run)
		if err != nil || len(before.GetEvents()) != events {
			return fmt.Errorf("expected %d events before replay: %v %v", events, before, err)
		}
		got, err := api.SignalWithStartWorkflowExecution(ctx, req)
		if err != nil || !proto.Equal(got, created) {
			return fmt.Errorf("replay returned %v %v, want %v", got, err, created)
		}
		// Resolve the current run independently to detect an unexpected successor.
		after, err := fullLocalHistory(ctx, api, ns, &commonpb.WorkflowExecution{WorkflowId: id})
		if err != nil || !proto.Equal(before, after) {
			return fmt.Errorf("replay changed history: %v -> %v %v", before, after, err)
		}
		return nil
	}
	if err := replay(2); err != nil {
		return fmt.Errorf("during delay: %w", err)
	}
	if err := checkBackoffTimer(ctx, api, ns, impl, run, req.TaskQueue, initial, delay); err != nil {
		return err
	}
	if err := replay(6); err != nil {
		return fmt.Errorf("after completion: %w", err)
	}
	if concurrent {
		if os.Getenv("EVALS_SWS_MIXED") == "true" {
			if err := mixedSignalReadback(ctx, api, ns, run, 6); err != nil {
				return err
			}
		}
		if err := checkSignalCreateRows(ctx, api, req, run.RunId, 6); err != nil {
			return err
		}
		fmt.Printf("Concurrent creation frontend=%s backoff=%t run=%s rows=1 signals=1\n", impl, ns == backoffNamespace, run.RunId)
	}
	fmt.Printf("Delayed creation frontend=%s backoff=%t run=%s replay=open,closed events=6\n", impl, ns == backoffNamespace, run.RunId)
	return nil
}
