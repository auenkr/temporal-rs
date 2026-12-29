package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	protocol "go.temporal.io/api/protocol/v1"
	update "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// A reset admission is delivered through history, without a second request message.
func verifyResetDelivery(ctx context.Context, active *restoreCluster, db *workerCluster, start *wf.StartWorkflowExecutionRequest, reset string, req *update.Request, duplicate func(int64) error) error {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	run := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: reset}
	id := req.Meta.UpdateId
	if err := duplicate(12); err != nil {
		return err
	}
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: start.Namespace, TaskQueue: start.TaskQueue, Identity: start.Identity})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || task.GetStartedEventId() != 7 || len(task.GetMessages()) != 0 || len(task.GetHistory().GetEvents()) != 7 || len(task.NextPageToken) != 0 {
		return fmt.Errorf("reset delivery task %v: %v", task, err)
	}
	event := task.History.Events[4]
	admission := event.GetWorkflowExecutionUpdateAdmittedEventAttributes()
	if event.EventId != 5 || admission.GetOrigin() != enums.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY || !proto.Equal(admission.GetRequest(), req) {
		return fmt.Errorf("worker admission %v", event)
	}
	outcome := &update.Outcome{Value: &update.Outcome_Success{Success: &common.Payloads{Payloads: []*common.Payload{{Data: []byte("reset-result")}}}}}
	response := &wf.RespondWorkflowTaskCompletedRequest{Namespace: start.Namespace, TaskToken: task.TaskToken, Identity: start.Identity}
	for i, body := range []proto.Message{
		&update.Acceptance{AcceptedRequestMessageId: id + "/request", AcceptedRequestSequencingEventId: event.EventId, AcceptedRequest: admission.Request},
		&update.Response{Meta: admission.Request.Meta, Outcome: outcome},
	} {
		data, err := anypb.New(body)
		if err != nil {
			return err
		}
		key := fmt.Sprintf("reply-%d", i)
		response.Messages = append(response.Messages, &protocol.Message{Id: key, ProtocolInstanceId: id, Body: data})
		response.Commands = append(response.Commands, &command.Command{CommandType: enums.COMMAND_TYPE_PROTOCOL_MESSAGE,
			Attributes: &command.Command_ProtocolMessageCommandAttributes{ProtocolMessageCommandAttributes: &command.ProtocolMessageCommandAttributes{MessageId: key}}})
	}
	if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, response); err != nil {
		return fmt.Errorf("complete reset task: %w", err)
	}
	return checkResetOutcome(ctx, active, db, start, run, req, outcome, duplicate, false)
}

func checkResetOutcome(ctx context.Context, active *restoreCluster, db *workerCluster, start *wf.StartWorkflowExecutionRequest, run *common.WorkflowExecution, req *update.Request, outcome *update.Outcome, duplicate func(int64) error, crash bool) error {
	event, batch := int64(10), int64(8)
	if crash {
		event, batch = 14, 13
	}
	id, reset := req.Meta.UpdateId, run.RunId
	check := func() (*history.History, int64, error) {
		h, err := fullLocalHistory(ctx, active.workflow, start.Namespace, run)
		if err != nil || int64(len(h.GetEvents())) != event || h.Events[7].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 7 {
			return nil, 0, fmt.Errorf("worker completion history %v: %v", h, err)
		}
		for i, e := range h.Events {
			if e.EventId != int64(i+1) || e.Version != 1 {
				return nil, 0, fmt.Errorf("reset event %v", e)
			}
		}
		a := h.Events[8].GetWorkflowExecutionUpdateAcceptedEventAttributes()
		if crash {
			signal := h.Events[9].GetWorkflowExecutionSignaledEventAttributes()
			if signal.GetSignalName() != "release" || !proto.Equal(signal.GetInput(), req.Input.Args) || h.Events[10].GetWorkflowTaskScheduledEventAttributes() == nil || h.Events[11].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 11 || h.Events[12].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 12 {
				return nil, 0, fmt.Errorf("invalid release history %v", h.Events[9:])
			}
		}
		c := h.Events[event-1].GetWorkflowExecutionUpdateCompletedEventAttributes()
		if a.GetProtocolInstanceId() != id || a.GetAcceptedRequest() != nil || a.GetAcceptedRequestMessageId() != id+"/request" || a.GetAcceptedRequestSequencingEventId() != 5 || c.GetAcceptedEventId() != 9 || c.GetMeta().GetUpdateId() != id || !proto.Equal(c.GetOutcome(), outcome) {
			return nil, 0, fmt.Errorf("reset update acceptance=%v completion=%v", a, c)
		}
		key := uuid.MustParse(reset)
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,encode(e.data,'hex')
FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex') AND e.next_event_id=%d AND c.status=1`, key[:], event+1))
		if err != nil {
			return nil, 0, err
		}
		var version int64
		var raw string
		if _, err := fmt.Sscan(strings.ReplaceAll(row, "|", " "), &version, &raw); err != nil {
			return nil, 0, err
		}
		data, err := hex.DecodeString(raw)
		var info persistence.WorkflowExecutionInfo
		if err != nil || proto.Unmarshal(data, &info) != nil {
			return nil, 0, fmt.Errorf("invalid reset execution data")
		}
		ptr := info.UpdateInfos[id].GetCompletion()
		if len(info.UpdateInfos) != 1 || info.UpdateCount != 1 || ptr.GetEventId() != event || ptr.GetEventBatchId() != batch || info.WorkflowTaskScheduledEventId != 0 {
			return nil, 0, fmt.Errorf("reset SQL updates=%v count=%d pending=%d", info.UpdateInfos, info.UpdateCount, info.WorkflowTaskScheduledEventId)
		}
		fmt.Printf("reset completion SQL run=%s version=%d event=%d batch=%d\n", reset, version, event, batch)
		return h, version, nil
	}
	before, version, err := check()
	if err != nil {
		return err
	}
	if err := duplicate(13); err != nil {
		return err
	}
	result, err := active.workflow.UpdateWorkflowExecution(ctx, &wf.UpdateWorkflowExecutionRequest{
		Namespace: start.Namespace, WorkflowExecution: run, Request: req,
		WaitPolicy: &update.WaitPolicy{LifecycleStage: enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED},
	})
	if err != nil || result.GetStage() != enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED || !proto.Equal(result.GetOutcome(), outcome) || !proto.Equal(result.GetUpdateRef().GetWorkflowExecution(), run) || result.GetUpdateRef().GetUpdateId() != id {
		return fmt.Errorf("duplicate client result %v: %v", result, err)
	}
	after, got, err := check()
	if err != nil || got != version || !proto.Equal(before, after) {
		return fmt.Errorf("reset duplicate changed history or SQL version %d -> %d: %v", version, got, err)
	}
	fmt.Println("reset worker delivery verified")
	return nil
}
