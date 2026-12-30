package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	events "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func tieredClosedState(ctx context.Context, active, standby *restoreCluster, name, ns string) error {
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	source, target, count := int64(1), int64(1), int64(4)
	switch os.Getenv("TIERED_STANDBY_SHARDS") {
	case "2":
		source, count = 3, 2
	case "8":
		target, count = 5, 8
	}
	for cell, expected := range map[*restoreCluster]int64{active: 4, standby: count} {
		cluster, err := admin.NewAdminServiceClient(cell.conn).DescribeCluster(ctx, &admin.DescribeClusterRequest{})
		if err != nil || int64(cluster.GetHistoryShardCount()) != expected {
			return fmt.Errorf("%s expected %d shards, got %d: %v", cell.name, expected, cluster.GetHistoryShardCount(), err)
		}
	}
	req := smokeStartRequest(name)
	for {
		req.WorkflowId = "native-closed-" + req.WorkflowId
		hash := int64(farm.Fingerprint32([]byte(ns + "_" + req.WorkflowId)))
		if hash%4+1 == source && hash%count+1 == target {
			break
		}
		req = smokeStartRequest(name)
	}
	fmt.Printf("LOW route source=%d/4 target=%d/%d\n", source, target, count)
	backfill := os.Getenv("TIERED_SNAPSHOT_BACKFILL") == "true"
	stop := func() error {
		if err := standby.close(); err != nil {
			return err
		}
		*standby = restoreCluster{name: "standby"}
		return nil
	}
	if backfill {
		if err := awaitRestore(ctx, "mapped snapshot reader ready", func(call context.Context) error {
			_, scopes, err := mappedReaderScopes(call, source, target)
			if err != nil {
				return err
			}
			positions, err := tieredPositions(scopes)
			if err != nil || positions[0] <= 0 {
				return fmt.Errorf("missing mapped reader %d->%d: %v %v", source, target, positions, err)
			}
			return nil
		}); err != nil {
			return err
		}
		if err := stop(); err != nil {
			return err
		}
	}
	var run *common.WorkflowExecution
	var want *events.History
	var err error
	expectedStatus := api.WORKFLOW_EXECUTION_STATUS_TERMINATED
	switch outcome := os.Getenv("TIERED_ROOT_OUTCOME"); outcome {
	case "completed", "failed":
		if count != 4 || backfill || os.Getenv("TIERED_EXISTING_SNAPSHOT") != "true" {
			return fmt.Errorf("closed root reuse requires existing equal-shard snapshot mode")
		}
		expectedStatus = api.WORKFLOW_EXECUTION_STATUS_COMPLETED
		if outcome == "failed" {
			expectedStatus = api.WORKFLOW_EXECUTION_STATUS_FAILED
		}
		run, want, err = closedSnapshotRoot(local, active, name, ns, 1, outcome == "failed", false, nil)
		if err != nil {
			return err
		}
	case "canceled", "timed_out":
		if count != 4 || backfill || os.Getenv("TIERED_EXISTING_SNAPSHOT") != "true" {
			return fmt.Errorf("closed root reuse requires existing equal-shard snapshot mode")
		}
		expectedStatus = api.WORKFLOW_EXECUTION_STATUS_CANCELED
		if outcome == "timed_out" {
			expectedStatus = api.WORKFLOW_EXECUTION_STATUS_TIMED_OUT
			req.WorkflowExecutionTimeout = durationpb.New(5 * time.Second)
			req.WorkflowTaskTimeout = durationpb.New(2 * time.Second)
		}
		run, want, err = cancelOrTimeoutRoot(local, active.workflow, req, expectedStatus)
		if err != nil {
			return err
		}
	case "", "terminated":
		started, err := active.workflow.StartWorkflowExecution(local, req)
		if err != nil {
			return err
		}
		run = &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
		if _, err := active.workflow.TerminateWorkflowExecution(local, &wf.TerminateWorkflowExecutionRequest{
			Namespace: name, WorkflowExecution: run, Reason: "forced LOW snapshot",
		}); err != nil {
			return err
		}
		want, err = fullLocalHistory(local, active.workflow, name, run)
		if err != nil || len(want.GetEvents()) != 3 || want.Events[2].GetWorkflowExecutionTerminatedEventAttributes() == nil {
			return fmt.Errorf("unexpected source history: %v %v", want, err)
		}
	default:
		return fmt.Errorf("unsupported root outcome %q", outcome)
	}
	lastEvent := int64(len(want.Events))
	checkHistory := func(call context.Context) error {
		got, err := fullLocalHistory(call, standby.workflow, name, run)
		if err != nil || !proto.Equal(want, got) {
			return fmt.Errorf("standby closed history differs: %v", err)
		}
		return nil
	}
	if !backfill {
		if err := awaitRestore(local, "standby applied close", checkHistory); err != nil {
			return err
		}
		if err := stop(); err != nil {
			return err
		}
	}
	epoch, scopes, err := mappedReaderScopes(ctx, source, target)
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
	if err != nil || generated.GetHistoryLength() != lastEvent {
		return fmt.Errorf("generate closed migration task: %v %v", generated, err)
	}
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:7234", grpc.WithDisableRetry(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	call, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	call = tieredShardContext(call, source, target)
	stream, err := history.NewHistoryServiceClient(conn).StreamWorkflowReplicationMessages(call)
	if err != nil {
		return err
	}
	var id, high int64
	var captured *history.ReplicateWorkflowStateRequest
	var historyIDs []int64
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
				historyIDs = append(historyIDs, task.SourceTaskId)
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
					execution.GetState() != enums.WORKFLOW_EXECUTION_STATE_COMPLETED || execution.GetStatus() != expectedStatus ||
					state.GetNextEventId() != lastEvent+1 || info.GetCloseTransferTaskId() != 0 || info.GetLastFirstEventTxnId() != 0 {
					return fmt.Errorf("invalid LOW workflow state task %v", task)
				}
				id = task.SourceTaskId
				captured = &history.ReplicateWorkflowStateRequest{
					NamespaceId: ns, WorkflowState: state, RemoteCluster: active.name,
					IsForceReplication: sync.IsForceReplication, IsCloseTransferTaskAcked: sync.IsCloseTransferTaskAcked,
				}
				fmt.Printf("LOW snapshot id=%d force=true closeTransferAck=%t next=%d status=%s\n", id, sync.IsCloseTransferTaskAcked, lastEvent+1, expectedStatus)
			}
		default:
			return fmt.Errorf("unlabelled tiered frame")
		}
	}
	if backfill {
		if len(historyIDs) != 2 || historyIDs[0] >= historyIDs[1] || historyIDs[1] >= id {
			return fmt.Errorf("expected start and termination before LOW %d, got %v", id, historyIDs)
		}
		before = [3]int64{id, high, id}
		if err := stream.Send(tieredAck(before, enums.REPLICATION_FLOW_CONTROL_COMMAND_RESUME)); err != nil {
			return err
		}
		if err := checkMappedTieredAck(call, source, target, before); err != nil {
			return err
		}
		runID := uuid.MustParse(run.RunId)
		row, err := (&workerCluster{restoreCluster: standby}).sql(ctx, fmt.Sprintf("SELECT count(*) FROM executions WHERE run_id=decode('%x','hex')", runID[:]))
		if err != nil || row != "0" {
			return fmt.Errorf("expected missing standby run, got %q: %v", row, err)
		}
		fmt.Printf("LOW missing standby run; withheld HIGH tasks=%v durable=%v\n", historyIDs, before)
	}
	cancel()
	if count == 8 {
		if err := checkEmptySibling(ctx, conn, source, id); err != nil {
			return err
		}
	}
	owner, scopes, err := mappedReaderScopes(ctx, source, target)
	if err != nil {
		return err
	}
	held, err := tieredPositions(scopes)
	if err != nil || owner != epoch || held != before {
		return fmt.Errorf("unacknowledged LOW checkpoint changed %v to %v: %v", before, held, err)
	}
	if err := standby.start(ctx, 1000); err != nil {
		return err
	}
	if err := awaitRestore(local, "LOW closed state delivered", func(call context.Context) error {
		owner, scopes, err := mappedReaderScopes(call, source, target)
		if err != nil {
			return err
		}
		after, err := tieredPositions(scopes)
		if err != nil || owner != epoch || after[0] <= id {
			return fmt.Errorf("epoch %d->%d positions %v behind LOW %d: %v", epoch, owner, after, id, err)
		}
		if count == 8 {
			otherEpoch, otherScopes, err := mappedReaderScopes(call, source, 1)
			if err != nil {
				return err
			}
			other, err := tieredPositions(otherScopes)
			if err != nil || otherEpoch != epoch || other[0] <= id {
				return fmt.Errorf("sibling positions %v behind LOW %d: %v", other, id, err)
			}
			fmt.Printf("LOW sibling ACK positions=%v\n", other)
		}
		if err := checkHistory(call); err != nil {
			return err
		}
		if backfill {
			runID := uuid.MustParse(run.RunId)
			row, err := (&workerCluster{restoreCluster: standby}).sql(call, fmt.Sprintf("SELECT shard_id,next_event_id FROM executions WHERE run_id=decode('%x','hex')", runID[:]))
			if err != nil || row != fmt.Sprintf("%d|4", target) {
				return fmt.Errorf("expected one restored run on shard %d, got %q: %v", target, row, err)
			}
			fmt.Printf("LOW restored only on shard=%d next=4\n", target)
		}
		fmt.Printf("LOW native ACK epoch=%d before=%v after=%v events=%d\n", owner, before, after, lastEvent)
		return nil
	}); err != nil {
		return err
	}
	if os.Getenv("TIERED_EXISTING_SNAPSHOT") == "true" {
		return existingSnapshot(local, active, standby, name, run, captured, checkHistory)
	}
	return nil
}

func cancelOrTimeoutRoot(ctx context.Context, client wf.WorkflowServiceClient, req *wf.StartWorkflowExecutionRequest, outcome api.WorkflowExecutionStatus) (*common.WorkflowExecution, *events.History, error) {
	started, err := client.StartWorkflowExecution(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	details := &common.Payloads{Payloads: []*common.Payload{{Data: []byte(run.RunId)}}}
	if outcome == api.WORKFLOW_EXECUTION_STATUS_CANCELED {
		if _, err := client.RequestCancelWorkflowExecution(ctx, &wf.RequestCancelWorkflowExecutionRequest{
			Namespace: req.Namespace, WorkflowExecution: run, Identity: req.Identity, RequestId: uuid.NewString(),
		}); err != nil {
			return nil, nil, err
		}
		task, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{
			Namespace: req.Namespace, TaskQueue: req.TaskQueue, Identity: req.Identity,
		})
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || len(task.GetTaskToken()) == 0 {
			return nil, nil, fmt.Errorf("poll canceled root: %v %v", task, err)
		}
		cancel := &command.Command{
			CommandType: api.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
			Attributes: &command.Command_CancelWorkflowExecutionCommandAttributes{
				CancelWorkflowExecutionCommandAttributes: &command.CancelWorkflowExecutionCommandAttributes{Details: details},
			},
		}
		if _, err := client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: req.Namespace, TaskToken: task.TaskToken, Identity: req.Identity, Commands: []*command.Command{cancel},
		}); err != nil {
			return nil, nil, err
		}
	}
	var closed *events.History
	err = awaitRestore(ctx, "source closed "+outcome.String(), func(call context.Context) error {
		got, err := fullLocalHistory(call, client, req.Namespace, run)
		if err != nil {
			return err
		}
		if outcome == api.WORKFLOW_EXECUTION_STATUS_CANCELED {
			if len(got.Events) != 6 || got.Events[2].GetWorkflowExecutionCancelRequestedEventAttributes() == nil ||
				!proto.Equal(got.Events[5].GetWorkflowExecutionCanceledEventAttributes().GetDetails(), details) {
				return fmt.Errorf("unexpected cancellation history: %v", got)
			}
		} else if len(got.Events) != 3 || got.Events[2].GetWorkflowExecutionTimedOutEventAttributes() == nil ||
			got.Events[2].GetWorkflowExecutionTimedOutEventAttributes().GetNewExecutionRunId() != "" {
			return fmt.Errorf("expected timeout without successor: %v", got)
		}
		closed = got
		return nil
	})
	return run, closed, err
}

func tieredShardContext(ctx context.Context, source, target int64) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "temporal-client-cluster-id", "2", "temporal-client-shard-id", fmt.Sprint(target), "temporal-server-cluster-id", "1", "temporal-server-shard-id", fmt.Sprint(source))
}

func checkEmptySibling(ctx context.Context, conn *grpc.ClientConn, source, id int64) error {
	_, scopes, err := mappedReaderScopes(ctx, source, 1)
	if err != nil {
		return err
	}
	before, err := tieredPositions(scopes)
	if err != nil || before[2] > id {
		return fmt.Errorf("sibling did not start before LOW %d: %v %v", id, before, err)
	}
	call, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	stream, err := history.NewHistoryServiceClient(conn).StreamWorkflowReplicationMessages(tieredShardContext(call, source, 1))
	if err != nil {
		return err
	}
	var high, low int64
	for high <= id || low <= id {
		frame, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("sibling scan: %w", err)
		}
		batch := frame.GetMessages()
		if len(batch.GetReplicationTasks()) != 0 {
			return fmt.Errorf("payload leaked to sibling reader: %d", batch.ReplicationTasks[0].SourceTaskId)
		}
		switch batch.GetPriority() {
		case enums.TASK_PRIORITY_HIGH:
			high = batch.ExclusiveHighWatermark
		case enums.TASK_PRIORITY_LOW:
			low = batch.ExclusiveHighWatermark
		default:
			return fmt.Errorf("unlabelled sibling frame")
		}
	}
	fmt.Printf("LOW sibling target=1 scanned past %d without payload high=%d low=%d\n", id, high, low)
	return nil
}
