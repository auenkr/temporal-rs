package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	update "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	server "go.temporal.io/server/common"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func reapplyRemoteUpdates(ctx context.Context, active *restoreCluster, db *workerCluster, name string, send func(string, codes.Code, ...*history.HistoryEvent) error, swap *resetSwap) error {
	request := func(id string) *update.Request {
		return &update.Request{Meta: &update.Meta{UpdateId: id, Identity: "remote"}, Input: &update.Input{Name: "set", Args: &common.Payloads{Payloads: []*common.Payload{{Data: []byte(id)}}}}}
	}
	a, b := request("admitted"), request("accepted")
	admit := &history.HistoryEvent{EventId: 7, Version: 2, EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
		Attributes: &history.HistoryEvent_WorkflowExecutionUpdateAdmittedEventAttributes{WorkflowExecutionUpdateAdmittedEventAttributes: &history.WorkflowExecutionUpdateAdmittedEventAttributes{Request: a}}}
	accept := func(n int64, id string, req *update.Request) *history.HistoryEvent {
		return &history.HistoryEvent{EventId: n, Version: 2, EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
			Attributes: &history.HistoryEvent_WorkflowExecutionUpdateAcceptedEventAttributes{WorkflowExecutionUpdateAcceptedEventAttributes: &history.WorkflowExecutionUpdateAcceptedEventAttributes{ProtocolInstanceId: id, AcceptedRequest: req}}}
	}
	start := smokeStartRequest(name)
	resp, err := active.workflow.StartWorkflowExecution(ctx, start)
	if err != nil {
		return err
	}
	check := func(run string, task, next int64, want map[int64]*update.Request) (int64, error) {
		h, err := fullLocalHistory(ctx, active.workflow, name, &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: run})
		if err != nil || int64(len(h.GetEvents())) != next-1 {
			return 0, fmt.Errorf("update history %v: %v", h, err)
		}
		id := uuid.MustParse(run)
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,e.next_event_id,encode(e.data,'hex')
FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex') AND c.status=1`, id[:]))
		if err != nil {
			return 0, err
		}
		var version, gotNext int64
		var raw string
		if _, err := fmt.Sscan(strings.ReplaceAll(row, "|", " "), &version, &gotNext, &raw); err != nil {
			return 0, err
		}
		data, err := hex.DecodeString(raw)
		var info persistence.WorkflowExecutionInfo
		if err != nil || proto.Unmarshal(data, &info) != nil || gotNext != next || info.WorkflowTaskScheduledEventId != task || len(info.UpdateInfos) != len(want) || h.Events[task-1].EventType != enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED {
			return 0, fmt.Errorf("update SQL next=%d task=%d updates=%v", gotNext, info.WorkflowTaskScheduledEventId, info.UpdateInfos)
		}
		for i, event := range h.Events {
			if event.EventId != int64(i+1) || event.Version != 1 {
				return 0, fmt.Errorf("update event %v", event)
			}
			req := want[event.EventId]
			if req == nil {
				continue
			}
			attrs := event.GetWorkflowExecutionUpdateAdmittedEventAttributes()
			origin := enums.UPDATE_ADMITTED_EVENT_ORIGIN_UNSPECIFIED
			if req == b {
				origin = enums.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY
			}
			// Go snapshots the admission pointer before assigning public event IDs.
			ptr := info.UpdateInfos[req.Meta.UpdateId].GetAdmission().GetHistoryPointer()
			if !proto.Equal(attrs.GetRequest(), req) || attrs.GetOrigin() != origin || ptr.GetEventId() != server.BufferedEventID || ptr.GetEventBatchId() != server.EmptyEventID {
				return 0, fmt.Errorf("update admission %v pointer=%v", event, ptr)
			}
		}
		fmt.Printf("update SQL run=%s version=%d task=%d next=%d updates=%v\n", run, version, task, next, info.UpdateInfos)
		return version, nil
	}
	v, err := check(resp.RunId, 2, 3, nil)
	if err != nil {
		return err
	}
	local := proto.Clone(admit).(*history.HistoryEvent)
	local.Version = 1
	if err := send(start.WorkflowId, codes.OK, local, accept(6, "absent", nil)); err != nil {
		return err
	}
	if got, err := check(resp.RunId, 2, 3, nil); err != nil || got != v {
		return fmt.Errorf("ignored updates version=%d expected=%d: %v", got, v, err)
	}
	for _, batch := range [][]*history.HistoryEvent{
		{admit, admit, accept(8, "accepted", b)},
		{accept(9, "admitted", a), accept(10, "accepted", b)},
	} {
		if err := send(start.WorkflowId, codes.OK, batch...); err != nil {
			return err
		}
		if got, err := check(resp.RunId, 2, 5, map[int64]*update.Request{3: a, 4: b}); err != nil || got != v+1 {
			return fmt.Errorf("admissions version=%d expected=%d: %v", got, v+1, err)
		}
	}
	start = smokeStartRequest(name)
	resp, err = active.workflow.StartWorkflowExecution(ctx, start)
	if err != nil {
		return err
	}
	if swap != nil {
		b.Input.Args = swap.args
	}
	base := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: resp.RunId}
	if _, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: base, Reason: "before update"}); err != nil {
		return err
	}
	before, err := fullLocalHistory(ctx, active.workflow, name, base)
	if err != nil {
		return err
	}
	if err := send(start.WorkflowId, codes.OK, accept(11, "accepted", b)); err != nil {
		return err
	}
	h, err := fullLocalHistory(ctx, active.workflow, name, &common.WorkflowExecution{WorkflowId: start.WorkflowId})
	if err != nil || len(h.GetEvents()) != 6 || h.Events[3].GetWorkflowTaskFailedEventAttributes().GetBaseRunId() != base.RunId {
		return fmt.Errorf("update reset %v: %v", h, err)
	}
	reset := h.Events[3].GetWorkflowTaskFailedEventAttributes().GetNewRunId()
	if _, err := uuid.Parse(reset); err != nil || reset == base.RunId {
		return fmt.Errorf("reset identity %q", reset)
	}
	if mode := os.Getenv("REAPPLY_RESET_ID"); mode != "" {
		if err := checkResetRequestIDs(ctx, db, base.RunId, reset, start.RequestId, mode); err != nil {
			return err
		}
	}
	version, err := check(reset, 6, 7, map[int64]*update.Request{5: b})
	if err != nil {
		return err
	}
	if swap != nil {
		if !swap.crash {
			if err := swap.replace(ctx, active, db, start, reset, version); err != nil {
				return err
			}
		}
		if err := swap.verifyResetSDK(ctx, active, db, start, reset, b, func(n int64) error {
			return send(start.WorkflowId, codes.OK, accept(n, "accepted", b))
		}); err != nil {
			return err
		}
	} else if os.Getenv("REAPPLY_RESET_DELIVERY") == "true" {
		if err := verifyResetDelivery(ctx, active, db, start, reset, b, func(n int64) error {
			return send(start.WorkflowId, codes.OK, accept(n, "accepted", b))
		}); err != nil {
			return err
		}
	}
	if after, err := fullLocalHistory(ctx, active.workflow, name, base); err != nil || !proto.Equal(before, after) {
		return fmt.Errorf("changed reset base %v: %v", after, err)
	}
	fmt.Println("remote updates verified")
	return nil
}

func checkResetRequestIDs(ctx context.Context, db *workerCluster, base, reset, original, mode string) error {
	for _, run := range []string{base, reset} {
		key := uuid.MustParse(run)
		row, err := db.sql(ctx, fmt.Sprintf("SELECT encode(state,'hex') FROM executions WHERE run_id=decode('%x','hex')", key[:]))
		if err != nil {
			return err
		}
		data, err := hex.DecodeString(row)
		var state persistence.WorkflowExecutionState
		if err != nil || proto.Unmarshal(data, &state) != nil || state.RunId != run {
			return fmt.Errorf("invalid reset execution state for %s", run)
		}
		id := state.CreateRequestId
		ptr := state.RequestIds[id]
		fresh := run == reset && mode == "default"
		if _, err := uuid.Parse(id); err != nil || (id != original) != fresh || id == run || len(state.RequestIds) != 1 || ptr.GetEventType() != enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED || ptr.GetEventId() != 1 {
			return fmt.Errorf("reset ID mode=%s run=%s original=%s create=%s requests=%v", mode, run, original, id, state.RequestIds)
		}
		fmt.Printf("reset ID mode=%s run=%s original=%s create=%s fresh=%t\n", mode, run, original, id, fresh)
	}
	return nil
}
