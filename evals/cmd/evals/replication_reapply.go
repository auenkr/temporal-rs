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
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Send the same Admin RPC as a passive cluster bypassing its current run.
// The source run deliberately differs from the actual active execution.
func compareReapplication(ctx context.Context, active *restoreCluster, name string) error {
	ns, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	admin := adminservice.NewAdminServiceClient(active.conn)
	source := uuid.NewString()
	attr := &historypb.WorkflowExecutionSignaledEventAttributes{
		SignalName: "advance-sibling", Identity: "remote", RequestId: uuid.NewString(),
		Input:  &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("remote input")}}},
		Header: &commonpb.Header{Fields: map[string]*commonpb.Payload{"trace": {Data: []byte("header")}}},
	}
	signal := func(id, version int64) *historypb.HistoryEvent {
		return &historypb.HistoryEvent{
			EventId: id, Version: version, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionSignaledEventAttributes{WorkflowExecutionSignaledEventAttributes: attr},
		}
	}
	send := func(id string, events ...*historypb.HistoryEvent) error {
		data, err := proto.Marshal(&historypb.History{Events: events})
		if err != nil {
			return err
		}
		_, err = admin.ReapplyEvents(ctx, &adminservice.ReapplyEventsRequest{
			NamespaceId:       ns.NamespaceInfo.Id,
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: source},
			Events:            &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: data},
		})
		return err
	}
	if err := send(uuid.NewString(), signal(6, 2)); status.Code(err) != codes.NotFound {
		return fmt.Errorf("missing workflow: %v", err)
	}
	for _, kind := range []string{"running", "closed", "no-task"} {
		req := smokeStartRequest(name)
		if kind == "no-task" {
			req.WorkflowStartDelay = durationpb.New(time.Minute)
		}
		started, err := active.workflow.StartWorkflowExecution(ctx, req)
		if err != nil {
			return err
		}
		run := &commonpb.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
		if kind != "running" {
			if _, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Reason: "closed before reapplication"}); err != nil {
				return err
			}
		}
		before, err := fullLocalHistory(ctx, active.workflow, name, run)
		if err != nil {
			return err
		}
		if err := send(req.WorkflowId, signal(6, 1)); err != nil {
			return err
		}
		current := &commonpb.WorkflowExecution{WorkflowId: req.WorkflowId}
		if got, err := fullLocalHistory(ctx, active.workflow, name, current); err != nil || !proto.Equal(before, got) {
			return fmt.Errorf("%s local signal changed history: %v %v", kind, got, err)
		}
		if kind == "running" && (os.Getenv("RESTORE_RUST_PEERS") == "sender" || os.Getenv("RESTORE_RUST_PEERS") == "sender-rust") {
			if err := send(req.WorkflowId, signal(7, 2), &historypb.HistoryEvent{EventId: 8, Version: 2, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED}); status.Code(err) != codes.Unimplemented {
				return fmt.Errorf("mixed batch guard: %v", err)
			}
		}
		if err := send(req.WorkflowId, signal(6, 2)); err != nil {
			return fmt.Errorf("%s remote signal: %w", kind, err)
		}
		got, err := fullLocalHistory(ctx, active.workflow, name, current)
		if err != nil {
			return err
		}
		switch kind {
		case "running":
			if len(got.Events) != 3 || !proto.Equal(got.Events[2].GetWorkflowExecutionSignaledEventAttributes(), attr) || got.Events[2].Version != 1 {
				return fmt.Errorf("active signal: %v", got)
			}
			if err := send(req.WorkflowId, signal(6, 2)); err != nil {
				return err
			}
			if again, err := fullLocalHistory(ctx, active.workflow, name, current); err != nil || !proto.Equal(got, again) {
				return fmt.Errorf("duplicate changed history: %v %v", again, err)
			}
		case "closed":
			if len(got.Events) != 6 || got.Events[3].GetWorkflowTaskFailedEventAttributes().GetBaseRunId() != run.RunId || !proto.Equal(got.Events[4].GetWorkflowExecutionSignaledEventAttributes(), attr) || got.Events[5].EventType != enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED {
				return fmt.Errorf("closed reset: %v", got)
			}
			if original, err := fullLocalHistory(ctx, active.workflow, name, run); err != nil || !proto.Equal(before, original) {
				return fmt.Errorf("closed history changed: %v %v", original, err)
			}
		case "no-task":
			if !proto.Equal(before, got) {
				return fmt.Errorf("unexpected no-task reset: %v", got)
			}
		}
		fmt.Printf("verified active reapplication %s events=%d\n", kind, len(got.Events))
	}
	return nil
}
