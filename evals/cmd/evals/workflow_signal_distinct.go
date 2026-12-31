package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Read through Go before allowing any other writer to signal the new run.
func verifyRustSignalPrefix(ctx context.Context, api wf.WorkflowServiceClient, req *wf.SignalWithStartWorkflowExecutionRequest, runID string) error {
	run := &commonpb.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: runID}
	h, err := fullLocalHistory(ctx, api, req.Namespace, run)
	if err != nil || runID == "" || len(h.GetEvents()) != 2 {
		return fmt.Errorf("Go read of Rust creation: %v %v", h, err)
	}
	start := h.Events[0].GetWorkflowExecutionStartedEventAttributes()
	signal := h.Events[1].GetWorkflowExecutionSignaledEventAttributes()
	if !proto.Equal(start.GetInput(), req.Input) || !proto.Equal(start.GetFirstWorkflowTaskBackoff(), req.WorkflowStartDelay) ||
		signal.GetRequestId() != req.RequestId || !proto.Equal(signal.GetInput(), req.SignalInput) {
		return fmt.Errorf("unexpected Rust creation prefix: %v", h)
	}
	fmt.Printf("Controlled Rust creation run=%s request=%s Go read events=2 before release\n", runID, req.RequestId)
	return nil
}

func distinctSignalCreate(ctx context.Context, api wf.WorkflowServiceClient, ns string) error {
	const delay = 10 * time.Second
	id := "distinct-" + uuid.NewString()
	payload := func(value string) *commonpb.Payloads {
		return &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte(value)}}}
	}
	var requests [4]*wf.SignalWithStartWorkflowExecutionRequest
	byID := make(map[string]*wf.SignalWithStartWorkflowExecutionRequest)
	for i := range requests {
		key := uuid.NewString()
		requests[i] = &wf.SignalWithStartWorkflowExecutionRequest{
			Namespace: ns, WorkflowId: id, RequestId: key, Identity: fmt.Sprintf("caller-%d", i),
			WorkflowType:             &commonpb.WorkflowType{Name: "DistinctDelayedSignals"},
			TaskQueue:                &taskqueuepb.TaskQueue{Name: id},
			WorkflowExecutionTimeout: durationpb.New(5 * time.Minute),
			WorkflowStartDelay:       durationpb.New(delay),
			Input:                    payload("start-" + key),
			SignalName:               fmt.Sprintf("signal-%d", i),
			SignalInput:              payload("signal-" + key),
		}
		byID[key] = requests[i]
	}
	rustFirst := os.Getenv("EVALS_SWS_RUST_FIRST") == "true"
	replies, err := signalBurst(ctx, requests, rustFirst)
	if err != nil {
		return err
	}
	run := &commonpb.WorkflowExecution{WorkflowId: id, RunId: replies[0].RunId}
	var creator *wf.SignalWithStartWorkflowExecutionRequest
	for i, reply := range replies {
		link := reply.GetSignalLink().GetWorkflowEvent()
		if run.RunId == "" || reply.RunId != run.RunId || reply.FirstExecutionRunId != run.RunId ||
			link.GetNamespace() != ns || link.GetWorkflowId() != id || link.GetRunId() != run.RunId ||
			link.GetRequestIdRef().GetRequestId() != requests[i].RequestId ||
			link.GetRequestIdRef().GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
			return fmt.Errorf("inconsistent reply %d: %v", i, reply)
		}
		if reply.Started {
			if creator != nil {
				return fmt.Errorf("multiple creators: %v", replies)
			}
			creator = requests[i]
		}
	}
	if creator == nil {
		return fmt.Errorf("no creator: %v", replies)
	}
	if rustFirst && creator != requests[1] {
		return fmt.Errorf("expected Rust caller 1 to create the run, got %s", creator.Identity)
	}
	// Creation records signal one. The first non-duplicate existing-run
	// signal schedules a task immediately unless the namespace honors backoff.
	backoff := ns == backoffNamespace
	scheduled, prefix := 3, 6
	if backoff {
		scheduled, prefix = 5, 5
	}
	h, err := fullLocalHistory(ctx, api, ns, run)
	if err != nil || len(h.GetEvents()) != prefix {
		return fmt.Errorf("expected %d initial events: %v %v", prefix, h, err)
	}
	start := h.Events[0].GetWorkflowExecutionStartedEventAttributes()
	if !proto.Equal(start.GetInput(), creator.Input) || !proto.Equal(start.GetFirstWorkflowTaskBackoff(), creator.WorkflowStartDelay) ||
		h.Events[1].GetWorkflowExecutionSignaledEventAttributes().GetRequestId() != creator.RequestId {
		return fmt.Errorf("wrong creator %s: %v", creator.RequestId, h)
	}
	var order []string
	for i, event := range h.Events {
		if event.EventId != int64(i+1) {
			return fmt.Errorf("unexpected event ID at %d: %v", i, event)
		}
		if i == 0 || (i == scheduled && event.GetWorkflowTaskScheduledEventAttributes() != nil) {
			continue
		}
		sig := event.GetWorkflowExecutionSignaledEventAttributes()
		req := byID[sig.GetRequestId()]
		if req == nil || sig.SignalName != req.SignalName || sig.Identity != req.Identity || !proto.Equal(sig.Input, req.SignalInput) {
			return fmt.Errorf("duplicate or mismatched signal at %d: %v", i, event)
		}
		order = append(order, req.Identity)
		delete(byID, req.RequestId)
	}
	if len(byID) != 0 {
		return fmt.Errorf("missing signals: %v", byID)
	}
	conn, err := grpc.NewClient("passthrough:///"+signalRustAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	rust := wf.NewWorkflowServiceClient(conn)
	replay := func(before *historypb.History) error {
		for i, request := range requests {
			// Reverse the initial even/odd listener assignment.
			client := rust
			if i%2 == 1 {
				client = api
			}
			got, err := client.SignalWithStartWorkflowExecution(ctx, request)
			if err != nil || !proto.Equal(got, replies[i]) {
				return fmt.Errorf("opposite frontend replay %d: %v %v, want %v", i, got, err, replies[i])
			}
		}
		after, err := fullLocalHistory(ctx, rust, ns, &commonpb.WorkflowExecution{WorkflowId: id})
		if err != nil || !proto.Equal(before, after) {
			return fmt.Errorf("replay changed current history: %v -> %v %v", before, after, err)
		}
		return nil
	}
	if err := replay(h); err != nil {
		return err
	}
	if err := finishSignalTask(ctx, api, ns, "mixed", run, creator.TaskQueue, h, delay, scheduled); err != nil {
		return err
	}
	closed, err := fullLocalHistory(ctx, api, ns, run)
	if err != nil || len(closed.GetEvents()) != 9 {
		return fmt.Errorf("unexpected closed history: %v %v", closed, err)
	}
	if err := replay(closed); err != nil {
		return err
	}
	if err := mixedSignalReadback(ctx, api, ns, run, 9); err != nil {
		return err
	}
	if err := checkSignalCreateRows(ctx, api, creator, run.RunId, 9); err != nil {
		return err
	}
	fmt.Printf("Distinct mixed backoff=%t rows=1 signals=4 scheduled=%d events=9 creator=%s order=%v run=%s\n", backoff, scheduled+1, creator.Identity, order, run.RunId)
	return nil
}
