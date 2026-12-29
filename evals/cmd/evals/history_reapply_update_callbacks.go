package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	update "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	persistence "go.temporal.io/server/api/persistence/v1"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	workflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

type remoteAttachment = history.WorkflowExecutionOptionsUpdatedEventAttributes_WorkflowUpdateOptionsUpdate

func reapplyUpdateCallbacks(ctx context.Context, active *restoreCluster, db *workerCluster, name string, send func(string, codes.Code, ...*history.HistoryEvent) error, rust bool) error {
	if os.Getenv("REAPPLY_UPDATE_DELIVERY") == "true" {
		for _, direct := range []bool{false, true} {
			if err := warmUpdateControl(ctx, active, name, send, direct); err != nil {
				return fmt.Errorf("warm control direct=%t: %w", direct, err)
			}
		}
	}
	for _, closed := range []bool{false, true} {
		start := smokeStartRequest(name)
		resp, err := active.workflow.StartWorkflowExecution(ctx, start)
		if err != nil {
			return err
		}
		base := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: resp.RunId}
		if closed {
			if _, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: base, Reason: "before attachment"}); err != nil {
				return err
			}
		}
		before, err := fullLocalHistory(ctx, active.workflow, name, base)
		if err != nil {
			return err
		}
		id := uuid.NewString()
		req := &update.Request{Meta: &update.Meta{UpdateId: id}, Input: &update.Input{Name: "pending"}}
		admit := &history.HistoryEvent{EventId: 30, Version: 2, EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
			Attributes: &history.HistoryEvent_WorkflowExecutionUpdateAdmittedEventAttributes{WorkflowExecutionUpdateAdmittedEventAttributes: &history.WorkflowExecutionUpdateAdmittedEventAttributes{Request: req}}}
		first := &remoteAttachment{UpdateId: id, AttachedRequestId: uuid.NewString(), AttachedCompletionCallbacks: optionCallbacks(31)}
		second := &remoteAttachment{UpdateId: id, AttachedRequestId: uuid.NewString(), AttachedCompletionCallbacks: optionCallbacks(33)}
		options := func(n int64, attachments ...*remoteAttachment) *history.HistoryEvent {
			return remoteOptions(n, &history.WorkflowExecutionOptionsUpdatedEventAttributes{WorkflowUpdateOptions: attachments})
		}
		if rust && !closed {
			if err := send(start.WorkflowId, codes.Unimplemented, options(29, first)); err != nil {
				return err
			}
			if h, err := fullLocalHistory(ctx, active.workflow, name, base); err != nil || !proto.Equal(before, h) {
				return fmt.Errorf("missing update guard changed history %v: %v", h, err)
			}
		}
		if err := send(start.WorkflowId, codes.OK, admit, options(31, first)); err != nil {
			return err
		}
		var version int64
		run := resp.RunId
		for i, next := range []*history.HistoryEvent{nil, options(32, first), options(33, first, second), options(34, second)} {
			if next != nil {
				if err := send(start.WorkflowId, codes.OK, next); err != nil {
					return err
				}
			}
			h, err := fullLocalHistory(ctx, active.workflow, name, &common.WorkflowExecution{WorkflowId: start.WorkflowId})
			task, admission, size := 2, 3, 4+i/2
			if closed {
				task, admission, size = 7, 5, 7+i/2
			}
			if err != nil || len(h.GetEvents()) != size || h.Events[task-1].GetWorkflowTaskScheduledEventAttributes() == nil || !proto.Equal(h.Events[admission-1].GetWorkflowExecutionUpdateAdmittedEventAttributes().GetRequest(), req) {
				return fmt.Errorf("pending update history %v: %v", h, err)
			}
			if closed {
				failed := h.Events[3].GetWorkflowTaskFailedEventAttributes()
				if i == 0 {
					run = failed.GetNewRunId()
				}
				if _, err := uuid.Parse(run); err != nil || run == base.RunId || failed.GetBaseRunId() != base.RunId || failed.GetNewRunId() != run {
					return fmt.Errorf("invalid reset identity %v", failed)
				}
			}
			want := map[int]*remoteAttachment{admission + 1: first}
			if i >= 2 {
				want[size] = second
			}
			got, err := checkUpdateAttachments(ctx, db, uuid.MustParse(run), task, h, want)
			if i == 0 {
				version = got
			}
			if err != nil || got != version+int64(i/2) {
				return fmt.Errorf("attachments closed=%t step=%d version=%d expected=%d: %v", closed, i, got, version+int64(i/2), err)
			}
		}
		if os.Getenv("REAPPLY_UPDATE_DELIVERY") == "true" {
			attachments := []*remoteAttachment{first, second}
			if err := deliverReappliedCallbacks(ctx, active, db, start, run, closed, req, attachments, func() error {
				return send(start.WorkflowId, codes.OK, options(35, attachments...))
			}); err != nil {
				return err
			}
		}
		if closed {
			if h, err := fullLocalHistory(ctx, active.workflow, name, base); err != nil || !proto.Equal(before, h) {
				return fmt.Errorf("changed attachment base %v: %v", h, err)
			}
		}
		fmt.Printf("pending update callbacks verified closed=%t\n", closed)
	}
	return nil
}

func checkUpdateAttachments(ctx context.Context, db *workerCluster, run uuid.UUID, task int, h *history.History, want map[int]*remoteAttachment) (int64, error) {
	row, err := db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,encode(e.data,'hex'),encode(e.state,'hex')
FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex') AND e.next_event_id=%d AND c.status=1`, run[:], len(h.Events)+1))
	if err != nil {
		return 0, err
	}
	var version int64
	var data, raw string
	if _, err := fmt.Sscan(strings.ReplaceAll(row, "|", " "), &version, &data, &raw); err != nil {
		return 0, err
	}
	infoBytes, err := hex.DecodeString(data)
	var info persistence.WorkflowExecutionInfo
	if err != nil || proto.Unmarshal(infoBytes, &info) != nil || len(info.UpdateInfos) != 1 || info.WorkflowTaskScheduledEventId != int64(task) {
		return 0, fmt.Errorf("unexpected task=%d updates=%v", info.WorkflowTaskScheduledEventId, info.UpdateInfos)
	}
	stateBytes, err := hex.DecodeString(raw)
	var state persistence.WorkflowExecutionState
	if err != nil || proto.Unmarshal(stateBytes, &state) != nil || state.RunId != run.String() {
		return 0, fmt.Errorf("invalid workflow state %s", state.RunId)
	}
	nodes, err := reapplyCallbackNodes(ctx, db, run)
	if err != nil {
		return 0, err
	}
	var root workflowpb.WorkflowState
	if err := proto.Unmarshal(nodes[""], &root); err != nil {
		return 0, err
	}
	var count, size int64
	for pos, attr := range want {
		event := h.Events[pos-1]
		expected := &history.WorkflowExecutionOptionsUpdatedEventAttributes{WorkflowUpdateOptions: []*remoteAttachment{attr}}
		if event.EventId != int64(pos) || event.Version != 1 || !event.WorkerMayIgnore || !proto.Equal(event.GetWorkflowExecutionOptionsUpdatedEventAttributes(), expected) {
			return 0, fmt.Errorf("attachment history event %v expected %v", event, expected)
		}
		id, request := attr.UpdateId, attr.AttachedRequestId
		var u workflowpb.UpdateState
		if err := proto.Unmarshal(nodes["Updates#"+id], &u); err != nil || u.UpdateId != id || len(u.CallbackAttachmentEventReferences) != len(want) || info.UpdateInfos[id].GetAdmission() == nil {
			return 0, fmt.Errorf("update state %v: %v", &u, err)
		}
		ref, mirror := u.CallbackAttachmentEventReferences[request], state.RequestIds[request]
		if ref.GetEventId() != event.EventId || ref.GetEventType() != event.EventType || mirror.GetEventId() != event.EventId || mirror.GetEventType() != event.EventType || mirror.GetBufferedEventPosition() != 0 {
			return 0, fmt.Errorf("attachment event=%d reference=%v mirror=%v", pos, ref, mirror)
		}
		for i, cb := range attr.AttachedCompletionCallbacks {
			path := fmt.Sprintf("Updates$%s$Callbacks#%s-%d", id, request, i)
			var child callbackpb.CallbackState
			if err := proto.Unmarshal(nodes[path], &child); err != nil {
				return 0, err
			}
			n := child.GetCallback().GetNexus()
			if child.RequestId != request || child.Status != callbackpb.CALLBACK_STATUS_STANDBY || child.Attempt != 0 || !proto.Equal(child.RegistrationTime, event.EventTime) || n.GetUrl() != cb.GetNexus().GetUrl() || !maps.Equal(n.GetHeader(), cb.GetNexus().GetHeader()) {
				return 0, fmt.Errorf("callback %s %v", path, &child)
			}
			count++
			size += int64(proto.Size(cb))
		}
	}
	meta := root.GetCallbackMetadata()
	if int64(len(nodes)) != count+2 || meta.GetTotalCallbacksCount() != count || meta.GetTotalCallbacksSize() != size {
		return 0, fmt.Errorf("update root %v nodes=%d", meta, len(nodes))
	}
	fmt.Printf("pending callback SQL run=%s version=%d task=%d count=%d bytes=%d\n", run, version, task, count, size)
	return version, nil
}

// Compare public admission with a single bare remote event. Neither control
// attaches callbacks, sends an unsupported request or replaces History.
func warmUpdateControl(ctx context.Context, active *restoreCluster, name string, send func(string, codes.Code, ...*history.HistoryEvent) error, direct bool) error {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	c, err := client.Dial(client.Options{HostPort: active.address, Namespace: name})
	if err != nil {
		return err
	}
	defer c.Close()
	start := smokeStartRequest(name)
	opts := workflow.RegisterOptions{Name: start.WorkflowType.Name}
	w := worker.New(c, start.TaskQueue.Name, worker.Options{DisableRegistrationAliasing: true})
	w.RegisterWorkflowWithOptions(reappliedCallbackWorkflow, opts)
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: start.WorkflowId, TaskQueue: start.TaskQueue.Name, WorkflowExecutionTimeout: 2 * time.Minute}, opts.Name)
	if err != nil {
		return err
	}
	key := &common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	id := uuid.NewString()
	if direct {
		req := &update.Request{Meta: &update.Meta{UpdateId: id}, Input: &update.Input{Name: "pending"}}
		event := &history.HistoryEvent{EventId: 30, Version: 2, EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
			Attributes: &history.HistoryEvent_WorkflowExecutionUpdateAdmittedEventAttributes{WorkflowExecutionUpdateAdmittedEventAttributes: &history.WorkflowExecutionUpdateAdmittedEventAttributes{Request: req}}}
		if err := send(key.WorkflowId, codes.OK, event); err != nil {
			return err
		}
	}
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	read := func(ctx context.Context) (*history.History, error) {
		return fullLocalHistory(ctx, active.workflow, name, key)
	}
	end := 9
	if direct {
		end = 10
	} else if err := awaitRestoreFor(ctx, 15*time.Second, "initial workflow task committed", func(ctx context.Context) error {
		h, err := read(ctx)
		if err != nil || len(h.GetEvents()) != 4 || h.Events[3].GetWorkflowTaskCompletedEventAttributes() == nil {
			return fmt.Errorf("initial history %v: %v", h, err)
		}
		return nil
	}); err != nil {
		return err
	}
	submit := func() error {
		handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: key.WorkflowId, RunID: key.RunId, UpdateID: id, UpdateName: "pending", WaitForStage: client.WorkflowUpdateStageCompleted})
		if err != nil {
			return err
		}
		var result string
		if err := handle.Get(ctx, &result); err != nil || result != key.RunId+"/1" {
			return fmt.Errorf("update result %q: %v", result, err)
		}
		return nil
	}
	if !direct {
		if err := submit(); err != nil {
			return err
		}
	}
	var before *history.History
	if err := awaitRestoreFor(ctx, 15*time.Second, "control completion", func(ctx context.Context) error {
		h, err := read(ctx)
		if err != nil || len(h.GetEvents()) != end || h.Events[end-1].GetWorkflowExecutionUpdateCompletedEventAttributes().GetMeta().GetUpdateId() != id {
			return fmt.Errorf("control history %v: %v", h, err)
		}
		before = h
		return nil
	}); err != nil {
		return err
	}
	e := before.Events
	if direct {
		f := e[4].GetWorkflowTaskFailedEventAttributes()
		if e[2].GetWorkflowExecutionUpdateAdmittedEventAttributes().GetRequest().GetMeta().GetUpdateId() != id || f.GetCause() != enums.WORKFLOW_TASK_FAILED_CAUSE_BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE || !strings.Contains(f.GetFailure().GetMessage(), "state Completed") || e[5].GetWorkflowTaskScheduledEventAttributes().GetAttempt() != 2 {
			return fmt.Errorf("bare admission retry %v", before)
		}
	} else if e[4].GetWorkflowTaskScheduledEventAttributes().GetAttempt() != 1 || e[5].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 5 {
		return fmt.Errorf("SDK update task %v", before)
	}
	if e[end-3].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != int64(end-3) || e[end-2].GetWorkflowExecutionUpdateAcceptedEventAttributes().GetProtocolInstanceId() != id || e[end-1].GetWorkflowExecutionUpdateCompletedEventAttributes().GetAcceptedEventId() != int64(end-1) {
		return fmt.Errorf("completion sequence %v", before)
	}
	if err := submit(); err != nil {
		return err
	}
	if after, err := read(ctx); err != nil || !proto.Equal(before, after) {
		return fmt.Errorf("duplicate history %v: %v", after, err)
	}
	replay := worker.NewWorkflowReplayer()
	replay.RegisterWorkflowWithOptions(reappliedCallbackWorkflow, opts)
	if err := replay.ReplayWorkflowHistory(nil, before); err != nil {
		return err
	}
	fmt.Printf("warm control verified direct=%t run=%s events=%d attempt=%d\n", direct, key.RunId, end, e[end-5].GetWorkflowTaskScheduledEventAttributes().GetAttempt())
	return nil
}
