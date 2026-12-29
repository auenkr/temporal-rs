package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func reapplyRemoteClock(ctx context.Context, active *restoreCluster, db *workerCluster, name string, send func(string, codes.Code, ...*history.HistoryEvent) error, rust bool) error {
	option := func(n int64, updated bool, cfg *common.TimeSkippingConfig) *history.HistoryEvent {
		return remoteOptions(n, &history.WorkflowExecutionOptionsUpdatedEventAttributes{
			Identity: "remote-clock", TimeSkippingConfigUpdated: updated, TimeSkippingConfig: cfg,
		})
	}
	start := smokeStartRequest(name)
	resp, err := active.workflow.StartWorkflowExecution(ctx, start)
	if err != nil {
		return err
	}
	check := func(run string, task int64, expected *persistence.TimeSkippingInfo, events ...*history.HistoryEvent) (int64, error) {
		first, size := 3, 2+len(events)
		if task == 6 {
			first, size = 5, 6
		}
		h, err := fullLocalHistory(ctx, active.workflow, name, &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: run})
		if err != nil || len(h.GetEvents()) != size || h.Events[task-1].GetWorkflowTaskScheduledEventAttributes() == nil {
			return 0, fmt.Errorf("time options history %v: %v", h, err)
		}
		for i, source := range events {
			e := h.Events[first+i-1]
			if e.EventId != int64(first+i) || e.Version != 1 || !e.WorkerMayIgnore || !proto.Equal(e.GetWorkflowExecutionOptionsUpdatedEventAttributes(), source.GetWorkflowExecutionOptionsUpdatedEventAttributes()) {
				return 0, fmt.Errorf("time options event %v expected %v", e, source)
			}
		}
		key := uuid.MustParse(run)
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,encode(e.data,'hex')
FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex') AND e.next_event_id=%d AND c.status=1`, key[:], size+1))
		if err != nil {
			return 0, err
		}
		var version int64
		var raw string
		if _, err := fmt.Sscan(strings.ReplaceAll(row, "|", " "), &version, &raw); err != nil {
			return 0, err
		}
		data, err := hex.DecodeString(raw)
		var info persistence.WorkflowExecutionInfo
		if err != nil || proto.Unmarshal(data, &info) != nil || info.WorkflowTaskScheduledEventId != task || !proto.Equal(info.TimeSkippingInfo, expected) {
			return 0, fmt.Errorf("clock task=%d SQL=%v expected=%v", info.WorkflowTaskScheduledEventId, info.TimeSkippingInfo, expected)
		}
		fmt.Printf("clock SQL run=%s version=%d events=%d task=%d present=%t limit=%d\n", run, version, size, task, info.TimeSkippingInfo != nil, info.TimeSkippingInfo.GetConfig().GetMaxSessionSkipCount())
		return version, nil
	}
	v, err := check(resp.RunId, 2, nil)
	if err != nil {
		return err
	}
	disabled := &common.TimeSkippingConfig{MaxSessionSkipCount: 17}
	clear := option(20, true, nil)
	set := option(21, true, disabled)
	ignored := option(22, false, &common.TimeSkippingConfig{MaxSessionSkipCount: 42})
	remove := option(23, true, nil)
	if rust {
		ff := &common.FastForwardConfig{Id: "unsupported", Duration: durationpb.New(time.Minute)}
		if err := send(start.WorkflowId, codes.Unimplemented, option(24, true, &common.TimeSkippingConfig{FastForwardConfig: ff})); err != nil {
			return err
		}
	}
	configured := &persistence.TimeSkippingInfo{Config: disabled}
	var events []*history.HistoryEvent
	for _, step := range []struct {
		event *history.HistoryEvent
		want  *persistence.TimeSkippingInfo
	}{
		{clear, nil},
		{set, configured},
		{set, configured},
		{ignored, configured},
		{remove, &persistence.TimeSkippingInfo{}},
	} {
		if err := send(start.WorkflowId, codes.OK, step.event); err != nil {
			return err
		}
		if len(events) == 0 || events[len(events)-1] != step.event {
			events = append(events, step.event)
		}
		if got, err := check(resp.RunId, 2, step.want, events...); err != nil || got != v+int64(len(events)) {
			return fmt.Errorf("clock version=%d want=%d: %v", got, v+int64(len(events)), err)
		}
	}
	start = smokeStartRequest(name)
	resp, err = active.workflow.StartWorkflowExecution(ctx, start)
	if err != nil {
		return err
	}
	base := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: resp.RunId}
	if _, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: base, Reason: "before clock options"}); err != nil {
		return err
	}
	before, err := fullLocalHistory(ctx, active.workflow, name, base)
	if err != nil {
		return err
	}
	if err := send(start.WorkflowId, codes.OK, set); err != nil {
		return err
	}
	h, err := fullLocalHistory(ctx, active.workflow, name, &common.WorkflowExecution{WorkflowId: start.WorkflowId})
	if err != nil || len(h.GetEvents()) != 6 || h.Events[3].GetWorkflowTaskFailedEventAttributes().GetBaseRunId() != base.RunId {
		return fmt.Errorf("clock reset %v: %v", h, err)
	}
	reset := h.Events[3].GetWorkflowTaskFailedEventAttributes().GetNewRunId()
	if _, err := uuid.Parse(reset); err != nil || reset == base.RunId {
		return fmt.Errorf("clock reset identity %q", reset)
	}
	if _, err := check(reset, 6, configured, set); err != nil {
		return err
	}
	if after, err := fullLocalHistory(ctx, active.workflow, name, base); err != nil || !proto.Equal(before, after) {
		return fmt.Errorf("changed clock base %v: %v", after, err)
	}
	fmt.Println("remote clock verified")
	return nil
}
