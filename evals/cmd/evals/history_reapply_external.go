package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

func resetExternalSignal(suite context.Context, active *restoreCluster, db *workerCluster, name, target string, exclude bool) error {
	ctx, cancel := context.WithTimeout(suite, 90*time.Second)
	defer cancel()
	c := active.workflow
	start := func(req *wf.StartWorkflowExecutionRequest, commands ...*command.Command) (*common.WorkflowExecution, error) {
		r, err := c.StartWorkflowExecution(ctx, req)
		if err != nil {
			return nil, err
		}
		run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: r.RunId}
		task, err := c.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || task.GetStartedEventId() != 3 {
			return nil, fmt.Errorf("initial task %v: %v", task, err)
		}
		_, err = c.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Identity: req.Identity, Commands: commands})
		return run, err
	}
	req := smokeStartRequest(name)
	base, err := start(req)
	if err != nil {
		return err
	}
	a := &command.SignalExternalWorkflowExecutionCommandAttributes{
		Namespace: name, Execution: base, SignalName: "across-reset",
		Input:  &common.Payloads{Payloads: []*common.Payload{{Data: []byte(base.RunId)}}},
		Header: &common.Header{Fields: map[string]*common.Payload{"origin": {Data: []byte("external")}}},
	}
	source, err := start(smokeStartRequest(name), &command.Command{CommandType: enums.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
		Attributes: &command.Command_SignalExternalWorkflowExecutionCommandAttributes{SignalExternalWorkflowExecutionCommandAttributes: a}})
	if err != nil {
		return err
	}
	b, s := uuid.MustParse(base.RunId), uuid.MustParse(source.RunId)
	if err := awaitRestoreFor(ctx, 25*time.Second, "external transfer settled", func(ctx context.Context) error {
		h, err := fullLocalHistory(ctx, c, name, source)
		if err != nil || len(h.GetEvents()) != 7 {
			return fmt.Errorf("source %v: %v", h, err)
		}
		ack := h.Events[5].GetExternalWorkflowExecutionSignaledEventAttributes()
		if h.Events[4].GetSignalExternalWorkflowExecutionInitiatedEventAttributes() == nil || ack.GetInitiatedEventId() != 5 || !proto.Equal(ack.GetWorkflowExecution(), base) || h.Events[6].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("source acknowledgement %v", h)
		}
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT (SELECT count(*) FROM signal_info_maps WHERE run_id=decode('%x','hex')),
(SELECT count(*) FROM signals_requested_sets WHERE run_id=decode('%x','hex'))`, s[:], b[:]))
		if err != nil || row != "0|0" {
			return fmt.Errorf("pending signal and request rows %s: %v", row, err)
		}
		return nil
	}); err != nil {
		return err
	}
	h, err := fullLocalHistory(ctx, c, name, base)
	if err != nil || len(h.GetEvents()) != 6 || h.Events[3].GetWorkflowTaskCompletedEventAttributes() == nil || h.Events[5].GetWorkflowTaskScheduledEventAttributes() == nil {
		return fmt.Errorf("original receiver %v: %v", h, err)
	}
	signal := h.Events[4].GetWorkflowExecutionSignaledEventAttributes()
	if !proto.Equal(signal.GetExternalWorkflowExecution(), source) || signal.GetRequestId() == "" || signal.GetSignalName() != a.SignalName || !proto.Equal(signal.GetHeader(), a.Header) || !proto.Equal(signal.GetInput(), a.Input) {
		return fmt.Errorf("original signal %v", signal)
	}
	row, err := db.sql(ctx, fmt.Sprintf("SELECT db_record_version FROM executions WHERE run_id=decode('%x','hex')", b[:]))
	version, parse := strconv.ParseInt(row, 10, 64)
	if err != nil || parse != nil {
		return fmt.Errorf("receiver version %q: %v", row, err)
	}
	swap := resetSwap{target: target, nextID: 7}
	if err := swap.replace(suite, active, db, req, base.RunId, version); err != nil {
		return err
	}
	reset := &wf.ResetWorkflowExecutionRequest{Namespace: name, WorkflowExecution: base, WorkflowTaskFinishEventId: 4, RequestId: uuid.NewString(), Reason: "external signal"}
	count := 1
	if exclude {
		reset.ResetReapplyExcludeTypes = []enums.ResetReapplyExcludeType{enums.RESET_REAPPLY_EXCLUDE_TYPE_SIGNAL}
		count = 0
	}
	r, err := c.ResetWorkflowExecution(ctx, reset)
	if err != nil || r.GetRunId() == "" || r.RunId == base.RunId {
		return fmt.Errorf("reset %v: %v", r, err)
	}
	fork := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: r.RunId}
	got, err := fullLocalHistory(ctx, c, name, fork)
	if err != nil || len(got.GetEvents()) != 5+count || got.Events[3].GetWorkflowTaskFailedEventAttributes().GetBaseRunId() != base.RunId || got.Events[3].GetWorkflowTaskFailedEventAttributes().GetNewRunId() != r.RunId || got.Events[4+count].GetWorkflowTaskScheduledEventAttributes() == nil {
		return fmt.Errorf("fork history %v: %v", got, err)
	}
	if !exclude {
		// Pinned Go's resetter copies the request ID but omits the external execution.
		want := proto.Clone(signal).(*history.WorkflowExecutionSignaledEventAttributes)
		want.ExternalWorkflowExecution = nil
		if !proto.Equal(want, got.Events[4].GetWorkflowExecutionSignaledEventAttributes()) {
			return fmt.Errorf("reapplied signal want %v got %v", want, got.Events[4])
		}
	}
	id := uuid.MustParse(r.RunId)
	row, err = db.sql(ctx, fmt.Sprintf(`SELECT encode(e.data,'hex') FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex') AND c.status=1 AND e.next_event_id=%d AND NOT EXISTS (SELECT 1 FROM signals_requested_sets WHERE run_id=e.run_id)`, id[:], 6+count))
	data, decode := hex.DecodeString(row)
	var info persistence.WorkflowExecutionInfo
	if err != nil || decode != nil || row == "" || proto.Unmarshal(data, &info) != nil || info.SignalCount != int64(count) {
		return fmt.Errorf("fork SQL signals=%d expected=%d: %v", info.SignalCount, count, err)
	}
	fmt.Printf("external reset verified target=%s exclude=%t sender=%s receiver=%s request=%s fork=%s signals=%d\n", target, exclude, source.RunId, base.RunId, signal.RequestId, r.RunId, count)
	return nil
}
