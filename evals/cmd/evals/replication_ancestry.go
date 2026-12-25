package main

import (
	"context"
	"fmt"
	"os"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Re-key the live task batches into four runs A -> B -> C -> D with
// monotonically increasing task clocks. No sender owns this workflow ID.
func delayedAncestry(ctx context.Context, peer *restoreCluster, client historyservice.HistoryServiceClient, name, ns string, template *historypb.History) error {
	const count = 4
	var runs [count]*commonpb.WorkflowExecution
	var histories [count]*historypb.History
	workflow := uuid.NewString()
	for i := range runs {
		runs[i] = &commonpb.WorkflowExecution{WorkflowId: workflow, RunId: uuid.NewString()}
	}
	for i, run := range runs {
		h := proto.Clone(template).(*historypb.History)
		histories[i] = h
		start := h.Events[0].GetWorkflowExecutionStartedEventAttributes()
		start.WorkflowId, start.FirstExecutionRunId, start.OriginalExecutionRunId = workflow, runs[0].RunId, run.RunId
		start.RetryPolicy = nil
		if i > 0 {
			start.ContinuedExecutionRunId = runs[i-1].RunId
			start.Initiator = enumspb.CONTINUE_AS_NEW_INITIATOR_WORKFLOW
		}
		if i == count-1 {
			h.Events = h.Events[:2]
		} else {
			close := h.Events[4]
			close.EventType = enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW
			close.Attributes = &historypb.HistoryEvent_WorkflowExecutionContinuedAsNewEventAttributes{WorkflowExecutionContinuedAsNewEventAttributes: &historypb.WorkflowExecutionContinuedAsNewEventAttributes{
				NewExecutionRunId: runs[i+1].RunId, WorkflowTaskCompletedEventId: 4, WorkflowType: start.WorkflowType, TaskQueue: start.TaskQueue, Input: start.Input, Initiator: enumspb.CONTINUE_AS_NEW_INITIATOR_WORKFLOW,
			}}
		}
		for j, event := range h.Events {
			event.TaskId = template.Events[0].TaskId + int64(i*10+j)
		}
	}
	blob := func(events []*historypb.HistoryEvent) (*commonpb.DataBlob, error) {
		data, err := proto.Marshal(&historypb.History{Events: events})
		return &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: data}, err
	}
	deliver := func(i, from, to, child int) error {
		events := histories[i].Events[from:to]
		if child >= 0 {
			events = append([]*historypb.HistoryEvent(nil), events...)
			last := proto.Clone(events[len(events)-1]).(*historypb.HistoryEvent)
			last.GetWorkflowExecutionContinuedAsNewEventAttributes().NewExecutionRunId = runs[child].RunId
			events[len(events)-1] = last
		}
		data, err := blob(events)
		if err != nil {
			return err
		}
		req := &historyservice.ReplicateEventsV2Request{NamespaceId: ns, WorkflowExecution: runs[i], Events: data, VersionHistoryItems: []*historyspb.VersionHistoryItem{{EventId: int64(to), Version: events[0].Version}}}
		if child >= 0 {
			req.NewRunId = runs[child].RunId
			req.NewRunEvents, err = blob(histories[child].Events[:2])
			if err != nil {
				return err
			}
		}
		_, err = client.ReplicateEventsV2(ctx, req)
		return err
	}
	current := func() error {
		state, err := client.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: workflow}})
		if err != nil {
			return err
		}
		if !proto.Equal(state.Execution, runs[count-1]) || state.FirstExecutionRunId != runs[0].RunId || state.NextEventId != 3 || state.WorkflowStatus != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return fmt.Errorf("ancestry replay moved current: %v", state)
		}
		return nil
	}
	if err := deliver(3, 0, 2, -1); err != nil {
		return fmt.Errorf("newest start: %w", err)
	}
	if err := current(); err != nil {
		return err
	}
	rust := os.Getenv("RESTORE_RUST_PEERS") == "receiver" || os.Getenv("RESTORE_RUST_PEERS") == "sender-rust"
	if rust {
		// Reusing D's event version cannot replace its original C -> D link.
		start := histories[3].Events[0].GetWorkflowExecutionStartedEventAttributes()
		start.ContinuedExecutionRunId = runs[0].RunId
		err := deliver(3, 0, 2, -1)
		start.ContinuedExecutionRunId = runs[2].RunId
		if status.Code(err) != codes.InvalidArgument {
			return fmt.Errorf("conflicting start replay accepted or unexpected error: %v", err)
		}
		if err := deliver(0, 0, 2, -1); status.Code(err) != codes.NotFound {
			return fmt.Errorf("missing bridge accepted or unexpected error: %v", err)
		}
		if err := current(); err != nil {
			return err
		}
	}
	for _, i := range []int{2, 1, 0, 1, 2, 0} {
		if rust && i == 1 {
			start := histories[1].Events[0].GetWorkflowExecutionStartedEventAttributes()
			start.ContinuedExecutionRunId = ""
			err := deliver(1, 0, 2, -1)
			start.ContinuedExecutionRunId = runs[0].RunId
			if status.Code(err) != codes.InvalidArgument {
				return fmt.Errorf("missing intermediate link accepted or unexpected error: %v", err)
			}
		}
		if err := deliver(i, 0, 2, -1); err != nil {
			return fmt.Errorf("ancestor %d start: %w", i, err)
		}
		if err := current(); err != nil {
			return err
		}
		if err := deliver(i, 2, 3, -1); err != nil {
			return fmt.Errorf("ancestor %d task: %w", i, err)
		}
		if rust && i == 0 {
			// A coherent but unrelated close must not skip the intermediate runs.
			bad := histories[3].Events[0].GetWorkflowExecutionStartedEventAttributes()
			prior := bad.ContinuedExecutionRunId
			bad.ContinuedExecutionRunId = runs[0].RunId
			err := deliver(0, 3, 5, 3)
			bad.ContinuedExecutionRunId = prior
			if status.Code(err) != codes.InvalidArgument {
				return fmt.Errorf("conflicting successor accepted or unexpected error: %v", err)
			}
			if err := current(); err != nil {
				return err
			}
		}
		if err := deliver(i, 3, 5, i+1); err != nil {
			return fmt.Errorf("ancestor %d close: %w", i, err)
		}
		if err := current(); err != nil {
			return err
		}
	}
	for i, run := range runs {
		got, err := fullLocalHistory(ctx, peer.workflow, name, run)
		if err != nil {
			return err
		}
		if !proto.Equal(got, histories[i]) {
			return fmt.Errorf("ancestor %d history mismatch: %v vs %v", i, got, histories[i])
		}
		if i < count-1 {
			state, err := client.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: run})
			if err != nil {
				return err
			}
			if state.WorkflowStatus != enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW || state.NextEventId != 6 || state.FirstExecutionRunId != runs[0].RunId {
				return fmt.Errorf("ancestor %d incorrect state %v", i, state)
			}
		}
	}
	fmt.Printf("verified four-run continuation D C B A and duplicate B C A, exact histories and current D, conflict checks=%v\n", rust)
	return nil
}
