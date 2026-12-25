package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	workflowspb "go.temporal.io/server/api/workflow/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

// First require stream delivery, including the shared prefix, without any repair RPC.
func resetReplica(ctx context.Context, owner, peer *restoreCluster, req *wf.StartWorkflowExecutionRequest, old *commonpb.WorkflowExecution, version int64, kind string) (*commonpb.WorkflowExecution, error) {
	running := kind == "reset-running"
	fork := int64(4)
	if kind == "reset-scheduled" {
		fork = 3
	}
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	poll, cancel := context.WithTimeout(local, 45*time.Second)
	defer cancel()
	task, err := owner.workflow.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: req.Namespace, TaskQueue: req.TaskQueue, Identity: req.Identity})
	if err != nil {
		return nil, err
	}
	if !proto.Equal(task.WorkflowExecution, old) || len(task.TaskToken) == 0 {
		return nil, fmt.Errorf("unexpected reset task %v", task.WorkflowExecution)
	}
	complete := &wf.RespondWorkflowTaskCompletedRequest{Namespace: req.Namespace, TaskToken: task.TaskToken, Identity: req.Identity}
	if !running {
		complete.Commands = []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{}}}}
	}
	if _, err := owner.workflow.RespondWorkflowTaskCompleted(local, complete); err != nil {
		return nil, err
	}
	if running {
		if _, err := owner.workflow.SignalWorkflowExecution(local, &wf.SignalWorkflowExecutionRequest{Namespace: req.Namespace, WorkflowExecution: old, SignalName: "retained", RequestId: uuid.NewString()}); err != nil {
			return nil, err
		}
	}
	epoch := time.Now()
	resp, err := owner.workflow.ResetWorkflowExecution(local, &wf.ResetWorkflowExecutionRequest{Namespace: req.Namespace, WorkflowExecution: old, WorkflowTaskFinishEventId: fork, RequestId: uuid.NewString(), Reason: "replication reset"})
	if err != nil {
		return nil, fmt.Errorf("source reset: %w", err)
	}
	next := &commonpb.WorkflowExecution{WorkflowId: old.WorkflowId, RunId: resp.RunId}
	closed, err := fullLocalHistory(local, owner.workflow, req.Namespace, old)
	if err != nil {
		return nil, err
	}
	opened, err := fullLocalHistory(local, owner.workflow, req.Namespace, next)
	if err != nil {
		return nil, err
	}
	n := 5
	status := enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	if running {
		n++
		status = enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
	}
	if len(opened.Events) != n || len(closed.Events) < 5 || closed.Events[3].GetWorkflowTaskCompletedEventAttributes() == nil || opened.Events[n-1].GetWorkflowTaskScheduledEventAttributes() == nil {
		return nil, fmt.Errorf("unexpected source reset histories %v %v", closed, opened)
	}
	for i := 0; i < int(fork)-1; i++ {
		if !proto.Equal(closed.Events[i], opened.Events[i]) {
			return nil, fmt.Errorf("reset prefix differs at %d", i+1)
		}
	}
	failed := opened.Events[3].GetWorkflowTaskFailedEventAttributes()
	if failed.GetCause() != enumspb.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW || failed.GetBaseRunId() != old.RunId || failed.GetNewRunId() != next.RunId || failed.GetForkEventVersion() != version {
		return nil, fmt.Errorf("wrong reset links %v", failed)
	}
	if running && opened.Events[4].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "retained" {
		return nil, fmt.Errorf("missing reapplied signal")
	}
	ns, err := owner.workflow.DescribeNamespace(local, &wf.DescribeNamespaceRequest{Namespace: req.Namespace})
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", peer.httpPort-9), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	client := historyservice.NewHistoryServiceClient(conn)
	if kind == "reset-closed" && peer.conflict == nil {
		if err := delayedReset(local, peer, client, req.Namespace, ns.NamespaceInfo.Id, closed, opened); err != nil {
			return nil, fmt.Errorf("delayed reset: %w", err)
		}
	}
	var installed string
	check := func(ctx context.Context) error {
		var base persistencepb.HistoryBranch
		for i, run := range []*commonpb.WorkflowExecution{old, next} {
			if kind == "reset-gap" && i == 0 {
				continue
			}
			want := []*historypb.History{closed, opened}[i]
			got, err := fullLocalHistory(ctx, peer.workflow, req.Namespace, run)
			if err != nil {
				return err
			}
			if !proto.Equal(want, got) {
				return fmt.Errorf("reset replica differs for %s: %v vs %v", run.RunId, got, want)
			}
			for j, e := range got.Events {
				if e.EventId != int64(j+1) || e.Version != version {
					return fmt.Errorf("bad replicated event %v", e)
				}
			}
			lookup := run
			if i == 1 {
				lookup = &commonpb.WorkflowExecution{WorkflowId: run.WorkflowId}
			}
			state, err := client.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns.NamespaceInfo.Id, Execution: lookup})
			if err != nil {
				return err
			}
			if !proto.Equal(state.Execution, run) || state.NextEventId != int64(len(want.Events)+1) || state.WorkflowStatus != []enumspb.WorkflowExecutionStatus{status, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}[i] {
				return fmt.Errorf("wrong reset state %v", state)
			}
			var branch persistencepb.HistoryBranch
			if err := proto.Unmarshal(state.CurrentBranchToken, &branch); err != nil {
				return err
			}
			if i == 0 {
				base.TreeId = branch.TreeId
				base.BranchId = branch.BranchId
				continue
			}
			if branch.TreeId == "" || branch.BranchId == "" || (kind != "reset-gap" && (branch.TreeId != base.TreeId || branch.BranchId == base.BranchId || len(branch.Ancestors) != 1 || branch.Ancestors[0].BranchId != base.BranchId || branch.Ancestors[0].EndNodeId != fork)) {
				return fmt.Errorf("wrong fork %v from %v", &branch, &base)
			}
			if installed != "" && installed != branch.BranchId {
				return fmt.Errorf("duplicate reset created another branch")
			}
			installed = branch.BranchId
		}
		return nil
	}
	if err := awaitRestore(local, "standby has both reset branches", check); err != nil {
		return nil, err
	}
	if err := waitForReplicationAcks(ctx, peer.name, time.Time{}, epoch); err != nil {
		return nil, err
	}
	data, err := proto.Marshal(&historypb.History{Events: opened.Events[fork-1:]})
	if err != nil {
		return nil, err
	}
	replay := &historyservice.ReplicateEventsV2Request{NamespaceId: ns.NamespaceInfo.Id, WorkflowExecution: next, BaseExecutionInfo: &workflowspb.BaseExecutionInfo{RunId: old.RunId, LowestCommonAncestorEventId: fork - 1, LowestCommonAncestorEventVersion: version}, VersionHistoryItems: []*historyspb.VersionHistoryItem{{EventId: int64(n), Version: version}}, Events: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: data}}
	// A later task still carries the base metadata. It must extend the
	// installed fork, and replay of the original suffix must not truncate it.
	epoch = time.Now()
	if _, err := owner.workflow.SignalWorkflowExecution(local, &wf.SignalWorkflowExecutionRequest{
		Namespace: req.Namespace, WorkflowExecution: next, SignalName: "after-reset", RequestId: uuid.NewString(),
	}); err != nil {
		return nil, err
	}
	opened, err = fullLocalHistory(local, owner.workflow, req.Namespace, next)
	if err != nil {
		return nil, err
	}
	if len(opened.Events) != n+1 || opened.Events[n].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "after-reset" {
		return nil, fmt.Errorf("unexpected history after reset signal %v", opened)
	}
	if err := awaitRestore(local, "signal appended to the installed fork", check); err != nil {
		return nil, err
	}
	if err := waitForReplicationAcks(ctx, peer.name, time.Time{}, epoch); err != nil {
		return nil, err
	}
	for i := 0; i < 2; i++ {
		if _, err := client.ReplicateEventsV2(local, replay); err != nil {
			return nil, fmt.Errorf("reset replay %d: %w", i, err)
		}
		if err := check(local); err != nil {
			return nil, err
		}
	}
	if peer.conflict != nil {
		if err := peer.conflict.seed(local, client, replay, opened); err != nil {
			return nil, fmt.Errorf("seed suppressed reset: %w", err)
		}
	}
	fmt.Printf("verified reset kind=%s %s -> %s branch %s after two duplicate deliveries\n", kind, old.RunId, next.RunId, installed)
	return next, nil
}
