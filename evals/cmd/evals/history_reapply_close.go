package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

// Run the same sequence on a new execution under each successive owner.
func reapplyRemoteClose(ctx context.Context, active *restoreCluster, db *workerCluster, name string, send func(string, codes.Code, ...*historypb.HistoryEvent) error) error {
	req := smokeStartRequest(name)
	resp, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	run, err := uuid.Parse(resp.RunId)
	if err != nil {
		return err
	}
	current := &commonpb.WorkflowExecution{WorkflowId: req.WorkflowId}
	cancel := &historypb.WorkflowExecutionCancelRequestedEventAttributes{
		Cause: "remote cancel", Identity: "standby-client", ExternalInitiatedEventId: 14,
		ExternalWorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "initiator", RunId: uuid.NewString()},
	}
	request := &historypb.HistoryEvent{EventId: 7, Version: 2, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionCancelRequestedEventAttributes{WorkflowExecutionCancelRequestedEventAttributes: cancel}}
	terminate := func(n int64, identity string) *historypb.HistoryEvent {
		attrs := &historypb.WorkflowExecutionTerminatedEventAttributes{
			Reason: "remote terminate", Identity: identity,
			Details: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("remote details")}}},
		}
		return &historypb.HistoryEvent{EventId: n, Version: 2, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionTerminatedEventAttributes{WorkflowExecutionTerminatedEventAttributes: attrs}}
	}
	end := terminate(10, "remote-client")
	check := func(events int, wantVersion int64) (int64, error) {
		h, err := fullLocalHistory(ctx, active.workflow, name, current)
		if err != nil || len(h.GetEvents()) != events {
			return 0, fmt.Errorf("reapply close history expected %d: %v %v", events, h, err)
		}
		for i, event := range h.Events {
			if event.EventId != int64(i+1) || event.Version != 1 {
				return 0, fmt.Errorf("unexpected event %v", event)
			}
		}
		if events >= 3 && !proto.Equal(h.Events[2].GetWorkflowExecutionCancelRequestedEventAttributes(), cancel) {
			return 0, fmt.Errorf("cancel mismatch %v", h.Events[2])
		}
		if events == 4 && !proto.Equal(h.Events[3].GetWorkflowExecutionTerminatedEventAttributes(), end.GetWorkflowExecutionTerminatedEventAttributes()) {
			return 0, fmt.Errorf("termination mismatch %v", h.Events[3])
		}
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,e.next_event_id,encode(e.data,'hex'),c.status
FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex')`, run[:]))
		if err != nil {
			return 0, err
		}
		var version, next int64
		var raw string
		var status int32
		if _, err := fmt.Sscan(strings.ReplaceAll(row, "|", " "), &version, &next, &raw, &status); err != nil {
			return 0, err
		}
		data, err := hex.DecodeString(raw)
		var info persistencepb.WorkflowExecutionInfo
		want := enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
		if events == 4 {
			want = enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
		}
		if err != nil || proto.Unmarshal(data, &info) != nil || info.CancelRequested != (events >= 3) || status != int32(want) || next != int64(events+1) || (wantVersion > 0 && version != wantVersion) {
			return 0, fmt.Errorf("closure SQL run=%s version=%d want=%d next=%d status=%d cancel=%t", run, version, wantVersion, next, status, info.CancelRequested)
		}
		fmt.Printf("closure SQL run=%s events=%d version=%d status=%s cancel=%t\n", run, events, version, want, info.CancelRequested)
		return version, nil
	}
	version, err := check(2, 0)
	if err != nil {
		return err
	}
	local := proto.Clone(request).(*historypb.HistoryEvent)
	local.Version = 1
	repeated := proto.Clone(request).(*historypb.HistoryEvent)
	repeated.EventId = 11
	for _, step := range []struct {
		count int
		batch []*historypb.HistoryEvent
	}{
		{2, []*historypb.HistoryEvent{local, terminate(8, "history-service"), terminate(9, "history-resetter")}},
		{3, []*historypb.HistoryEvent{request, request}},
		{3, []*historypb.HistoryEvent{request, repeated}},
		{4, []*historypb.HistoryEvent{end}},
		{4, []*historypb.HistoryEvent{repeated, terminate(12, "remote-client")}},
	} {
		if err := send(req.WorkflowId, codes.OK, step.batch...); err != nil {
			return err
		}
		if _, err := check(step.count, version+int64(step.count-2)); err != nil {
			return err
		}
	}
	fmt.Println("remote cancellation and termination verified")
	return nil
}
