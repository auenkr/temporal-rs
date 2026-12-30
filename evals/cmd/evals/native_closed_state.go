package main

import (
	"context"
	"fmt"
	"time"

	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

func tieredClosedState(ctx context.Context, active, standby *restoreCluster, name, ns string) error {
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(ns, "native-closed-")
	started, err := active.workflow.StartWorkflowExecution(local, req)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	if _, err := active.workflow.TerminateWorkflowExecution(local, &wf.TerminateWorkflowExecutionRequest{
		Namespace: name, WorkflowExecution: run, Reason: "forced LOW snapshot",
	}); err != nil {
		return err
	}
	want, err := fullLocalHistory(local, active.workflow, name, run)
	if err != nil || len(want.GetEvents()) != 3 || want.Events[2].GetWorkflowExecutionTerminatedEventAttributes() == nil {
		return fmt.Errorf("unexpected source history: %v %v", want, err)
	}
	checkHistory := func(call context.Context) error {
		got, err := fullLocalHistory(call, standby.workflow, name, run)
		if err != nil || !proto.Equal(want, got) {
			return fmt.Errorf("standby closed history differs: %v", err)
		}
		return nil
	}
	if err := awaitRestore(local, "standby applied termination", checkHistory); err != nil {
		return err
	}
	if err := standby.close(); err != nil {
		return err
	}
	*standby = restoreCluster{name: "standby"}
	epoch, scopes, err := replicationReaderScopes(ctx)
	if err != nil {
		return err
	}
	before, err := tieredPositions(scopes)
	if err != nil {
		return err
	}
	generated, err := admin.NewAdminServiceClient(active.conn).GenerateLastHistoryReplicationTasks(ctx, &admin.GenerateLastHistoryReplicationTasksRequest{
		Namespace: name, Execution: run, TargetClusters: []string{standby.name},
	})
	if err != nil || generated.GetHistoryLength() != 3 {
		return fmt.Errorf("generate closed migration task: %v %v", generated, err)
	}
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:7234", grpc.WithDisableRetry(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	call, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	call = metadata.AppendToOutgoingContext(call, "temporal-client-cluster-id", "2", "temporal-client-shard-id", "1", "temporal-server-cluster-id", "1", "temporal-server-shard-id", "1")
	stream, err := history.NewHistoryServiceClient(conn).StreamWorkflowReplicationMessages(call)
	if err != nil {
		return err
	}
	var id, high int64
	for id == 0 || high <= id {
		frame, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("read LOW snapshot: %w", err)
		}
		batch := frame.GetMessages()
		switch batch.GetPriority() {
		case enums.TASK_PRIORITY_HIGH:
			high = batch.ExclusiveHighWatermark
			for _, task := range batch.ReplicationTasks {
				if task.GetHistoryTaskAttributes().GetRunId() != run.RunId || task.Priority != batch.Priority {
					return fmt.Errorf("unexpected HIGH task %d", task.SourceTaskId)
				}
			}
		case enums.TASK_PRIORITY_LOW:
			for _, task := range batch.ReplicationTasks {
				raw := task.RawTaskInfo
				sync := task.GetSyncWorkflowStateTaskAttributes()
				state := sync.GetWorkflowState()
				info, execution := state.GetExecutionInfo(), state.GetExecutionState()
				if id != 0 || task.Priority != batch.Priority || task.TaskType != enums.REPLICATION_TASK_TYPE_SYNC_WORKFLOW_STATE_TASK ||
					task.SourceTaskId < before[2] || task.SourceTaskId >= batch.ExclusiveHighWatermark ||
					raw == nil || raw.TaskType != enums.TASK_TYPE_REPLICATION_SYNC_WORKFLOW_STATE || raw.TaskId != task.SourceTaskId ||
					raw.Priority != batch.Priority || !raw.IsForceReplication || !sync.GetIsForceReplication() ||
					raw.NamespaceId != ns || raw.WorkflowId != run.WorkflowId || raw.RunId != run.RunId || raw.Version != 1 ||
					len(raw.TargetClusters) != 1 || raw.TargetClusters[0] != standby.name || !proto.Equal(raw.VisibilityTime, task.VisibilityTime) ||
					info.GetNamespaceId() != ns || info.GetWorkflowId() != run.WorkflowId || execution.GetRunId() != run.RunId ||
					execution.GetState() != enums.WORKFLOW_EXECUTION_STATE_COMPLETED || execution.GetStatus() != api.WORKFLOW_EXECUTION_STATUS_TERMINATED ||
					state.GetNextEventId() != 4 || info.GetCloseTransferTaskId() != 0 || info.GetLastFirstEventTxnId() != 0 {
					return fmt.Errorf("invalid LOW workflow state task %v", task)
				}
				id = task.SourceTaskId
				fmt.Printf("LOW snapshot id=%d force=true closeTransferAck=%t next=4\n", id, sync.IsCloseTransferTaskAcked)
			}
		default:
			return fmt.Errorf("unlabelled tiered frame")
		}
	}
	cancel()
	if err := checkTieredAck(ctx, before); err != nil {
		return err
	}
	if err := standby.start(ctx, 1000); err != nil {
		return err
	}
	return awaitRestore(local, "LOW closed state delivered", func(call context.Context) error {
		owner, scopes, err := replicationReaderScopes(call)
		if err != nil {
			return err
		}
		after, err := tieredPositions(scopes)
		if err != nil || owner != epoch || after[0] <= id {
			return fmt.Errorf("epoch %d->%d positions %v behind LOW %d: %v", epoch, owner, after, id, err)
		}
		if err := checkHistory(call); err != nil {
			return err
		}
		fmt.Printf("LOW native ACK epoch=%d before=%v after=%v events=3\n", owner, before, after)
		return nil
	})
}
