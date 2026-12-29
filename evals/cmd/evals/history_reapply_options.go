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
	wf "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func remoteOptions(id int64, attrs *history.WorkflowExecutionOptionsUpdatedEventAttributes) *history.HistoryEvent {
	return &history.HistoryEvent{EventId: id, Version: 2, EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
		Attributes: &history.HistoryEvent_WorkflowExecutionOptionsUpdatedEventAttributes{WorkflowExecutionOptionsUpdatedEventAttributes: attrs}}
}

func unsupportedReapplyOptions() *history.HistoryEvent {
	return remoteOptions(8, &history.WorkflowExecutionOptionsUpdatedEventAttributes{
		TimeSkippingConfigUpdated: true, TimeSkippingConfig: &common.TimeSkippingConfig{Enabled: true},
	})
}

func reapplyRemoteOptions(ctx context.Context, active *restoreCluster, db *workerCluster, name string, send func(string, codes.Code, ...*history.HistoryEvent) error, rust bool) error {
	callbacks := os.Getenv("REAPPLY_REMOTE_CALLBACKS") == "true"
	option := func(id int64, priority int32) *history.HistoryEvent {
		attr := &history.WorkflowExecutionOptionsUpdatedEventAttributes{
			Identity: "remote-options", AttachedRequestId: uuid.NewString(), Priority: &common.Priority{PriorityKey: priority},
		}
		if callbacks {
			attr.AttachedCompletionCallbacks = optionCallbacks(id)
		}
		return remoteOptions(id, attr)
	}
	start := smokeStartRequest(name)
	resp, err := active.workflow.StartWorkflowExecution(ctx, start)
	if err != nil {
		return err
	}
	check := func(run string, task int64, want ...*history.HistoryEvent) (int64, int32, error) {
		size, first := 2+len(want), 3
		if task == 6 {
			size, first = 6, 5
		}
		h, err := fullLocalHistory(ctx, active.workflow, name, &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: run})
		if err != nil || len(h.GetEvents()) != size || h.Events[task-1].GetWorkflowTaskScheduledEventAttributes() == nil {
			return 0, 0, fmt.Errorf("options history %v: %v", h, err)
		}
		key := uuid.MustParse(run)
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,encode(e.data,'hex'),encode(e.state,'hex')
FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex') AND e.next_event_id=%d AND c.status=1`, key[:], size+1))
		if err != nil {
			return 0, 0, err
		}
		var version int64
		var rawInfo, rawState string
		if _, err := fmt.Sscan(strings.ReplaceAll(row, "|", " "), &version, &rawInfo, &rawState); err != nil {
			return 0, 0, err
		}
		data, err := hex.DecodeString(rawInfo)
		var info persistence.WorkflowExecutionInfo
		if err != nil || proto.Unmarshal(data, &info) != nil || info.WorkflowTaskScheduledEventId != task {
			return 0, 0, fmt.Errorf("unexpected options task %d", info.WorkflowTaskScheduledEventId)
		}
		data, err = hex.DecodeString(rawState)
		var state persistence.WorkflowExecutionState
		if err != nil || proto.Unmarshal(data, &state) != nil || state.RunId != run {
			return 0, 0, fmt.Errorf("unexpected options execution %s", state.RunId)
		}
		var priority *common.Priority
		for i, source := range want {
			e := h.Events[first+i-1]
			attr := source.GetWorkflowExecutionOptionsUpdatedEventAttributes()
			ptr := state.RequestIds[attr.AttachedRequestId]
			if e.EventId != int64(first+i) || e.Version != 1 || !e.WorkerMayIgnore || !proto.Equal(e.GetWorkflowExecutionOptionsUpdatedEventAttributes(), attr) || ptr.GetEventType() != source.EventType || ptr.GetEventId() != e.EventId {
				return 0, 0, fmt.Errorf("options event=%v request=%v expected=%v", e, ptr, attr)
			}
			priority = attr.Priority
		}
		if !proto.Equal(info.Priority, priority) {
			return 0, 0, fmt.Errorf("SQL priority %v want %v", info.Priority, priority)
		}
		if callbacks && len(want) > 0 {
			if err := checkOptionCallbacks(ctx, db, key, h.Events[first-1:first-1+len(want)]); err != nil {
				return 0, 0, err
			}
		}
		fmt.Printf("options SQL run=%s version=%d task=%d stamp=%d priority=%d requests=%d\n", run, version, task, info.WorkflowTaskStamp, priority.GetPriorityKey(), len(want))
		return version, info.WorkflowTaskStamp, nil
	}
	version, stamp, err := check(resp.RunId, 2)
	if err != nil {
		return err
	}
	first, same, changed := option(7, 2), option(9, 2), option(10, 4)
	local := option(6, 1)
	local.Version = 1
	if rust {
		if err := send(start.WorkflowId, codes.Unimplemented, first, unsupportedReapplyOptions()); err != nil {
			return err
		}
	}
	for _, step := range []struct {
		batch []*history.HistoryEvent
		want  []*history.HistoryEvent
		bumps int32
	}{
		{[]*history.HistoryEvent{local}, nil, 0},
		{[]*history.HistoryEvent{first, first}, []*history.HistoryEvent{first}, 1},
		{[]*history.HistoryEvent{first}, []*history.HistoryEvent{first}, 1},
		{[]*history.HistoryEvent{same}, []*history.HistoryEvent{first, same}, 1},
		{[]*history.HistoryEvent{changed}, []*history.HistoryEvent{first, same, changed}, 2},
	} {
		if err := send(start.WorkflowId, codes.OK, step.batch...); err != nil {
			return err
		}
		got, current, err := check(resp.RunId, 2, step.want...)
		if err != nil || got != version+int64(len(step.want)) || current != stamp+step.bumps {
			return fmt.Errorf("options version=%d stamp=%d: %v", got, current, err)
		}
	}
	if callbacks {
		retry := remoteOptions(12, changed.GetWorkflowExecutionOptionsUpdatedEventAttributes())
		if err := send(start.WorkflowId, codes.OK, retry); err != nil {
			return err
		}
		if got, current, err := check(resp.RunId, 2, first, same, changed); err != nil || got != version+3 || current != stamp+2 {
			return fmt.Errorf("running callback duplicate version=%d stamp=%d: %v", got, current, err)
		}
	}
	start = smokeStartRequest(name)
	resp, err = active.workflow.StartWorkflowExecution(ctx, start)
	if err != nil {
		return err
	}
	base := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: resp.RunId}
	if _, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: base, Reason: "before options"}); err != nil {
		return err
	}
	before, err := fullLocalHistory(ctx, active.workflow, name, base)
	if err != nil {
		return err
	}
	resetOption := option(11, 3)
	if err := send(start.WorkflowId, codes.OK, resetOption); err != nil {
		return err
	}
	h, err := fullLocalHistory(ctx, active.workflow, name, &common.WorkflowExecution{WorkflowId: start.WorkflowId})
	if err != nil || len(h.GetEvents()) != 6 || h.Events[3].GetWorkflowTaskFailedEventAttributes().GetBaseRunId() != base.RunId {
		return fmt.Errorf("options reset %v: %v", h, err)
	}
	reset := h.Events[3].GetWorkflowTaskFailedEventAttributes().GetNewRunId()
	if _, err := uuid.Parse(reset); err != nil || reset == base.RunId {
		return fmt.Errorf("invalid options reset run %q", reset)
	}
	resetVersion, resetStamp, err := check(reset, 6, resetOption)
	if err != nil {
		return err
	}
	if callbacks {
		retry := remoteOptions(13, resetOption.GetWorkflowExecutionOptionsUpdatedEventAttributes())
		if err := send(start.WorkflowId, codes.OK, retry); err != nil {
			return err
		}
		if got, current, err := check(reset, 6, resetOption); err != nil || got != resetVersion || current != resetStamp {
			return fmt.Errorf("reset callback duplicate version=%d stamp=%d: %v", got, current, err)
		}
	}
	if after, err := fullLocalHistory(ctx, active.workflow, name, base); err != nil || !proto.Equal(before, after) {
		return fmt.Errorf("options reset changed base %v: %v", after, err)
	}
	fmt.Println("remote options verified")
	return nil
}
