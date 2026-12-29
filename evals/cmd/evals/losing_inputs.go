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
	protocol "go.temporal.io/api/protocol/v1"
	update "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func acceptLosingUpdate(ctx context.Context, peer *restoreCluster, name, ns string, run *common.WorkflowExecution, start *wf.StartWorkflowExecutionRequest) (*history.History, error) {
	conn, err := grpc.NewClient("127.0.0.1:8234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	id := uuid.NewString()
	input := &update.Request{Meta: &update.Meta{UpdateId: id, Identity: "former"}, Input: &update.Input{Name: "preserve", Args: &common.Payloads{Payloads: []*common.Payload{{Data: []byte("original")}}}}}
	_, err = historyservice.NewHistoryServiceClient(conn).UpdateWorkflowExecution(ctx, &historyservice.UpdateWorkflowExecutionRequest{
		NamespaceId: ns, Request: &wf.UpdateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Request: input,
			WaitPolicy: &update.WaitPolicy{LifecycleStage: enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED}},
	})
	if err != nil {
		return nil, fmt.Errorf("admit former update: %w", err)
	}
	poll, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	task, err := peer.workflow.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: start.TaskQueue, Identity: start.Identity})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || task.GetStartedEventId() != 5 || len(task.GetMessages()) != 1 {
		return nil, fmt.Errorf("unexpected former task %v: %v", task, err)
	}
	msg := task.Messages[0]
	var received update.Request
	if msg.ProtocolInstanceId != id || msg.Body.UnmarshalTo(&received) != nil || !proto.Equal(input, &received) {
		return nil, fmt.Errorf("wrong former update %v", msg)
	}
	body, err := anypb.New(&update.Acceptance{AcceptedRequestMessageId: msg.Id, AcceptedRequestSequencingEventId: msg.GetEventId(), AcceptedRequest: input})
	if err != nil {
		return nil, err
	}
	_, err = peer.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: name, TaskToken: task.TaskToken, Identity: start.Identity,
		Messages: []*protocol.Message{{Id: "accepted", ProtocolInstanceId: id, Body: body}},
		Commands: []*command.Command{{CommandType: enums.COMMAND_TYPE_PROTOCOL_MESSAGE,
			Attributes: &command.Command_ProtocolMessageCommandAttributes{ProtocolMessageCommandAttributes: &command.ProtocolMessageCommandAttributes{MessageId: "accepted"}}}},
	})
	if err != nil {
		return nil, err
	}
	h, err := fullLocalHistory(ctx, peer.workflow, name, run)
	if err != nil || len(h.GetEvents()) != 7 || !proto.Equal(h.Events[6].GetWorkflowExecutionUpdateAcceptedEventAttributes().GetAcceptedRequest(), input) {
		return nil, fmt.Errorf("wrong losing history %v: %v", h, err)
	}
	fmt.Printf("losing run=%s signals=3,4 accepted=7 update=%s\n", run.RunId, id)
	return h, nil
}

func checkLosingInputs(ctx context.Context, peer *restoreCluster, name string, run *common.WorkflowExecution, prefix, losing *history.History) (*history.History, error) {
	h, err := fullLocalHistory(ctx, peer.workflow, name, &common.WorkflowExecution{WorkflowId: run.WorkflowId})
	if err != nil || len(h.GetEvents()) != 6 || !proto.Equal(prefix, &history.History{Events: h.Events[:3]}) {
		return nil, fmt.Errorf("unexpected current history %v: %v", h, err)
	}
	for i, event := range h.Events[3:] {
		if event.EventId != int64(i+4) || event.Version != 11 {
			return nil, fmt.Errorf("bad reapplied identity %v", event)
		}
		if i < 2 {
			old := losing.Events[2+i].GetWorkflowExecutionSignaledEventAttributes()
			if old == nil || !proto.Equal(old, event.GetWorkflowExecutionSignaledEventAttributes()) {
				return nil, fmt.Errorf("signal mismatch %v vs %v", old, event)
			}
		}
	}
	admitted := h.Events[5].GetWorkflowExecutionUpdateAdmittedEventAttributes()
	if admitted.GetOrigin() != enums.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY || !proto.Equal(admitted.GetRequest(), losing.Events[6].GetWorkflowExecutionUpdateAcceptedEventAttributes().GetAcceptedRequest()) {
		return nil, fmt.Errorf("wrong readmission %v", admitted)
	}
	state, err := adminservice.NewAdminServiceClient(peer.conn).DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{Namespace: name, Execution: run})
	info := state.GetDatabaseMutableState().GetExecutionInfo()
	vh := info.GetVersionHistories()
	if err != nil || len(vh.GetHistories()) != 2 || vh.CurrentVersionHistoryIndex < 0 || vh.CurrentVersionHistoryIndex > 1 || info.GetUpdateInfos()[admitted.Request.Meta.UpdateId].GetAdmission() == nil {
		return nil, fmt.Errorf("missing fork or admission %v: %v", vh, err)
	}
	win, lose := vh.Histories[vh.CurrentVersionHistoryIndex].Items, vh.Histories[1-vh.CurrentVersionHistoryIndex].Items
	if len(win) != 2 || win[0].EventId != 2 || win[0].Version != 2 || win[1].EventId != 6 || win[1].Version != 11 || len(lose) != 1 || lose[0].EventId != 7 || lose[0].Version != 2 {
		return nil, fmt.Errorf("wrong branches %v", vh)
	}
	fmt.Printf("winner run=%s 2@2,6@11 retained=7@2 signals=2 admitted=1 id=%s\n", run.RunId, admitted.Request.Meta.UpdateId)
	return h, nil
}
