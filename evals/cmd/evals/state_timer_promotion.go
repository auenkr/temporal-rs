package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	versions "go.temporal.io/server/api/history/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/tasktoken"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func timerPromotion(ctx context.Context, active, standby *restoreCluster, clients []hs.HistoryServiceClient, name, ns string, overdue bool) error {
	source, target := clients[0], clients[1]
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(ns, "timer-promotion-")
	req.WorkflowTaskTimeout = durationpb.New(60 * time.Second)
	start, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: start.RunId}
	prefix, oldStart, fireID := int64(6), int64(7), int64(9)
	delay := 20 * time.Second
	if overdue {
		prefix, oldStart, fireID = 5, 8, 6
		delay = 5 * time.Second
	}
	closeID := fireID + 4
	stream := &adminRound{ctx: ctx, workflow: req.WorkflowId, forward: run.RunId, version: 2, timerClose: closeID, ready: make(chan struct{}), done: make(chan error, 1)}
	stream.tip.Store(prefix)
	select {
	case standby.adminRounds <- stream:
	case <-time.After(30 * time.Second):
		return fmt.Errorf("missing reverse timer reader")
	}
	select {
	case <-stream.ready:
	case err := <-stream.done:
		return fmt.Errorf("early timer stream end: %v", err)
	case <-time.After(30 * time.Second):
		return fmt.Errorf("timer stream not ready")
	}
	poll := &wf.PollWorkflowTaskQueueRequest{Namespace: name, Identity: req.Identity, TaskQueue: req.TaskQueue}
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, poll)
	if err != nil || task.GetStartedEventId() != 3 || !proto.Equal(task.GetWorkflowExecution(), run) {
		return fmt.Errorf("initial timer task: %v %v", task, err)
	}
	timer := &command.StartTimerCommandAttributes{TimerId: uuid.NewString(), StartToFireTimeout: durationpb.New(delay)}
	begin := &command.Command{CommandType: enums.COMMAND_TYPE_START_TIMER, Attributes: &command.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: timer}}
	_, err = active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: name, Identity: req.Identity, TaskToken: task.TaskToken, Commands: []*command.Command{begin}, ForceCreateNewWorkflowTask: !overdue,
	})
	if err != nil {
		return fmt.Errorf("start timer: %w", err)
	}
	old, err := active.workflow.PollWorkflowTaskQueue(ctx, poll)
	if err != nil || old.GetStartedEventId() != oldStart || !proto.Equal(old.GetWorkflowExecution(), run) {
		return fmt.Errorf("withheld timer task: %v %v", old, err)
	}
	h, err := fullLocalHistory(ctx, active.workflow, name, run)
	if err != nil || int64(len(h.GetEvents())) != oldStart || h.Events[4].GetTimerStartedEventAttributes().GetTimerId() != timer.TimerId || h.Events[oldStart-1].Version != 1 {
		return fmt.Errorf("timer prefix: %v %v", h, err)
	}
	due := h.Events[4].EventTime.AsTime().Add(timer.StartToFireTimeout.AsDuration())
	if overdue {
		fire := h.Events[5].GetTimerFiredEventAttributes()
		if time.Now().Before(due) || fire.GetTimerId() != timer.TimerId || fire.GetStartedEventId() != 5 || h.Events[5].Version != 1 || h.Events[6].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("missing old timer fire: %v", h)
		}
	}
	for _, batch := range [][]*history.HistoryEvent{h.Events[:2], h.Events[2:3], h.Events[3:prefix]} {
		if err := deliverOwnerBatch(ctx, target, ns, run, batch, nil); err != nil {
			return fmt.Errorf("timer prefix at %d: %w", batch[0].EventId, err)
		}
	}
	check := func(call context.Context, client hs.HistoryServiceClient, next int64, pending bool) error {
		resp, err := client.DescribeMutableState(call, &hs.DescribeMutableStateRequest{NamespaceId: ns, Execution: run})
		state := resp.GetDatabaseMutableState()
		rows := state.GetTimerInfos()
		row := rows[timer.TimerId]
		if err != nil || state.GetNextEventId() != next || (!pending && len(rows) != 0) ||
			(pending && (len(rows) != 1 || row.GetStartedEventId() != 5 || !row.GetExpiryTime().AsTime().Equal(due))) {
			return fmt.Errorf("timer next=%d want=%d rows=%v: %v", state.GetNextEventId(), next, rows, err)
		}
		return nil
	}
	if err := check(ctx, target, prefix+1, true); err != nil {
		return err
	}
	if err := promoteValidity(ctx, active, standby, clients, name, ns, req.WorkflowId); err != nil {
		return err
	}
	stale := &hs.RespondWorkflowTaskCompletedRequest{NamespaceId: ns, CompleteRequest: &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: req.Identity, TaskToken: old.TaskToken}}
	if _, err := source.RespondWorkflowTaskCompleted(ctx, stale); status.Code(err) != codes.FailedPrecondition {
		return fmt.Errorf("former timer owner: %v", err)
	}
	complete := func(scheduled int64, commands ...*command.Command) error {
		task, err := target.RecordWorkflowTaskStarted(ctx, &hs.RecordWorkflowTaskStartedRequest{
			NamespaceId: ns, WorkflowExecution: run, ScheduledEventId: scheduled, RequestId: uuid.NewString(), PollRequest: poll,
		})
		if err != nil || task.GetStartedEventId() != scheduled+1 || task.Version != 2 {
			return fmt.Errorf("promoted timer task %d: %v %v", scheduled, task, err)
		}
		token, err := tasktoken.NewSerializer().Serialize(tasktoken.NewWorkflowTaskToken(ns, run.WorkflowId, run.RunId, task.ScheduledEventId, task.StartedEventId, task.StartedTime, task.Attempt, task.Clock, task.Version))
		if err != nil {
			return err
		}
		reply := &hs.RespondWorkflowTaskCompletedRequest{NamespaceId: ns, CompleteRequest: &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: name, Identity: req.Identity, TaskToken: token, Commands: commands,
		}}
		if _, err := target.RespondWorkflowTaskCompleted(ctx, reply); err != nil {
			return fmt.Errorf("complete promoted task %d: %w", scheduled, err)
		}
		if _, err := target.RespondWorkflowTaskCompleted(ctx, reply); status.Code(err) != codes.NotFound {
			return fmt.Errorf("duplicate promoted task %d: %v", scheduled, err)
		}
		return nil
	}
	if !overdue {
		if err := complete(6); err != nil {
			return err
		}
		if err := check(ctx, target, 9, true); err != nil {
			return err
		}
	}
	if err := awaitRestoreFor(ctx, 45*time.Second, "promoted timer fired once", func(call context.Context) error {
		return check(call, target, fireID+2, false)
	}); err != nil {
		return err
	}
	finish := &command.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}}
	if err := complete(fireID+1, finish); err != nil {
		return err
	}
	winner, err := fullLocalHistory(ctx, standby.workflow, name, run)
	if err != nil || int64(len(winner.GetEvents())) != closeID || !proto.Equal(&history.History{Events: winner.Events[:prefix]}, &history.History{Events: h.Events[:prefix]}) {
		return fmt.Errorf("timer winner: %v %v", winner, err)
	}
	fire := winner.Events[fireID-1].GetTimerFiredEventAttributes()
	if fire.GetTimerId() != timer.TimerId || fire.GetStartedEventId() != 5 || winner.Events[fireID-1].EventTime.AsTime().Before(due) || winner.Events[fireID].GetWorkflowTaskScheduledEventAttributes() == nil || winner.Events[closeID-1].GetWorkflowExecutionCompletedEventAttributes() == nil {
		return fmt.Errorf("unexpected timer outcome: %v", winner)
	}
	for i, event := range winner.Events[prefix:] {
		if event.EventId != int64(i)+prefix+1 || event.Version != 2 || (event.EventId != fireID && event.GetTimerFiredEventAttributes() != nil) {
			return fmt.Errorf("unexpected promoted event: %v", event)
		}
	}
	if err := check(ctx, target, closeID+1, false); err != nil {
		return err
	}
	if err := awaitRestoreFor(ctx, 35*time.Second, "verified one timer fire and automatic convergence", func(call context.Context) error {
		got, err := fullLocalHistory(call, active.workflow, name, run)
		if err != nil || !proto.Equal(got, winner) || stream.tip.Load() != closeID || stream.last.Load() <= 0 || stream.ack.Load() <= stream.last.Load() {
			return fmt.Errorf("timer stream tip=%d task=%d ack=%d stored=%d: %v", stream.tip.Load(), stream.last.Load(), stream.ack.Load(), len(got.GetEvents()), err)
		}
		return check(call, source, closeID+1, false)
	}); err != nil || !overdue {
		return err
	}
	for _, batch := range [][]*history.HistoryEvent{winner.Events[5:7], winner.Events[7:8], winner.Events[8:]} {
		data, err := proto.Marshal(&history.History{Events: batch})
		if err != nil {
			return err
		}
		_, err = source.ReplicateEventsV2(ctx, &hs.ReplicateEventsV2Request{NamespaceId: ns, WorkflowExecution: run,
			VersionHistoryItems: []*versions.VersionHistoryItem{{EventId: 5, Version: 1}, {EventId: batch[len(batch)-1].EventId, Version: 2}},
			Events:              &common.DataBlob{EncodingType: enums.ENCODING_TYPE_PROTO3, Data: data}})
		if err != nil {
			return fmt.Errorf("duplicate timer batch %d: %w", batch[0].EventId, err)
		}
	}
	got, err := fullLocalHistory(ctx, active.workflow, name, run)
	if err != nil || !proto.Equal(got, winner) {
		return fmt.Errorf("timer replay changed history: %v %v", got, err)
	}
	return check(ctx, source, closeID+1, false)
}
