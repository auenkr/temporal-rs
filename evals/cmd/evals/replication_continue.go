package main

import (
	"context"
	"fmt"
	"time"

	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

// Wait for real stream delivery before redelivering the close through History.
// The replay RPC must never be what installs a missing successor.
func continueReplica(ctx context.Context, owner, peer *restoreCluster, req *wf.StartWorkflowExecutionRequest, old *commonpb.WorkflowExecution, version int64) (*commonpb.WorkflowExecution, error) {
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	poll, cancel := context.WithTimeout(local, 45*time.Second)
	defer cancel()
	task, err := owner.workflow.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: req.Namespace, TaskQueue: req.TaskQueue, Identity: req.Identity})
	if err != nil {
		return nil, err
	}
	if !proto.Equal(task.WorkflowExecution, old) || len(task.TaskToken) == 0 {
		return nil, fmt.Errorf("unexpected continuation task %v", task.WorkflowExecution)
	}
	input := &commonpb.Payloads{Payloads: []*commonpb.Payload{{Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte("42")}}}
	cmd := &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION, Attributes: &commandpb.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
		ContinueAsNewWorkflowExecutionCommandAttributes: &commandpb.ContinueAsNewWorkflowExecutionCommandAttributes{WorkflowType: req.WorkflowType, TaskQueue: req.TaskQueue, Input: input, WorkflowTaskTimeout: req.WorkflowTaskTimeout},
	}}
	epoch := time.Now()
	if _, err := owner.workflow.RespondWorkflowTaskCompleted(local, &wf.RespondWorkflowTaskCompletedRequest{Namespace: req.Namespace, TaskToken: task.TaskToken, Identity: req.Identity, Commands: []*commandpb.Command{cmd}}); err != nil {
		return nil, err
	}
	closed, err := fullLocalHistory(local, owner.workflow, req.Namespace, old)
	if err != nil {
		return nil, err
	}
	if len(closed.Events) != 5 || closed.Events[3].EventType != enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
		return nil, fmt.Errorf("unexpected continuation history %v", closed)
	}
	id := closed.Events[4].GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId()
	if id == "" || id == old.RunId {
		return nil, fmt.Errorf("missing successor %v", closed.Events[4])
	}
	next := &commonpb.WorkflowExecution{WorkflowId: old.WorkflowId, RunId: id}
	// A fast continuation can trigger Go's minimum interval. The first
	// batch then contains just the start and a timer schedules the task.
	var opened *historypb.History
	if err := awaitRestore(local, "successor task scheduled", func(ctx context.Context) error {
		h, err := fullLocalHistory(ctx, owner.workflow, req.Namespace, next)
		if err != nil {
			return err
		}
		if len(h.Events) != 2 || h.Events[1].EventType != enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED {
			return fmt.Errorf("unexpected successor %v", h)
		}
		opened = h
		return nil
	}); err != nil {
		return nil, err
	}
	start := opened.Events[0].GetWorkflowExecutionStartedEventAttributes()
	if start.GetContinuedExecutionRunId() != old.RunId || start.GetOriginalExecutionRunId() != id || start.GetFirstExecutionRunId() != old.RunId || !proto.Equal(start.GetInput(), input) {
		return nil, fmt.Errorf("invalid successor links %v", start)
	}
	ns, err := owner.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: req.Namespace})
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", peer.httpPort-9), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	client := historyservice.NewHistoryServiceClient(conn)
	check := func(ctx context.Context) error {
		for i, run := range []*commonpb.WorkflowExecution{old, next} {
			want := []*historypb.History{closed, opened}[i]
			got, err := fullLocalHistory(ctx, peer.workflow, req.Namespace, run)
			if err != nil {
				return err
			}
			if !proto.Equal(got, want) {
				return fmt.Errorf("replica differs for %s: %v vs %v", run.RunId, got, want)
			}
			lookup := run
			if i == 1 {
				lookup = &commonpb.WorkflowExecution{WorkflowId: run.WorkflowId}
			}
			state, err := client.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns.NamespaceInfo.Id, Execution: lookup})
			if err != nil {
				return err
			}
			status := []enumspb.WorkflowExecutionStatus{enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}[i]
			if !proto.Equal(state.Execution, run) || state.NextEventId != int64(len(want.Events)+1) || state.WorkflowStatus != status || state.FirstExecutionRunId != old.RunId {
				return fmt.Errorf("unexpected replicated chain state %v", state)
			}
			for j, event := range got.Events {
				if event.EventId != int64(j+1) || event.Version != version {
					return fmt.Errorf("unexpected event %v", event)
				}
			}
		}
		return nil
	}
	if err := awaitRestore(local, "linked predecessor and current successor on standby", check); err != nil {
		return nil, err
	}
	if err := waitForReplicationAcks(ctx, peer.name, time.Time{}, epoch); err != nil {
		return nil, err
	}
	batch, err := proto.Marshal(&historypb.History{Events: closed.Events[3:]})
	if err != nil {
		return nil, err
	}
	initial := opened
	if start.GetFirstWorkflowTaskBackoff().AsDuration() > 0 {
		initial = &historypb.History{Events: opened.Events[:1]}
	}
	first, err := proto.Marshal(initial)
	if err != nil {
		return nil, err
	}
	replay := &historyservice.ReplicateEventsV2Request{NamespaceId: ns.NamespaceInfo.Id, WorkflowExecution: old, VersionHistoryItems: []*historyspb.VersionHistoryItem{{EventId: 5, Version: version}}, Events: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: batch}, NewRunEvents: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: first}, NewRunId: id}
	for i := 0; i < 2; i++ {
		if _, err := client.ReplicateEventsV2(local, replay); err != nil {
			return nil, fmt.Errorf("replay %d: %w", i, err)
		}
		if err := check(local); err != nil {
			return nil, fmt.Errorf("changed after replay %d: %w", i, err)
		}
	}
	fmt.Printf("verified linked runs %s -> %s at version %d after two duplicate deliveries\n", old.RunId, id, version)
	return next, nil
}
