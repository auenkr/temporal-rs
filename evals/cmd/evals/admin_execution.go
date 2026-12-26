package main

import (
	"context"
	"fmt"
	"time"

	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	replication "go.temporal.io/api/replication/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	serverenums "go.temporal.io/server/api/enums/v1"
	history "go.temporal.io/server/api/history/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	partition "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func adminExecutionPositives(ctx context.Context, local, peer *restoreCluster, name, ns string, phase int) error {
	client := admin.NewAdminServiceClient(local.conn)
	if err := compareReapplication(ctx, local, name); err != nil {
		return fmt.Errorf("reapply: %w", err)
	}
	req := smokeStartRequest(name)
	req.WorkflowId = shardOneWorkflow(ns)
	start, err := local.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: start.RunId}
	if _, err := client.RefreshWorkflowTasks(ctx, &admin.RefreshWorkflowTasksRequest{NamespaceId: ns, Execution: run}); err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	part, err := client.DescribeTaskQueuePartition(ctx, &admin.DescribeTaskQueuePartitionRequest{
		Namespace: name, TaskQueuePartition: &partition.TaskQueuePartition{TaskQueue: req.TaskQueue.Name, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW},
		BuildIds: &tq.TaskQueueVersionSelection{Unversioned: true},
	})
	if err != nil || part.GetVersionsInfoInternal()[""].GetPhysicalTaskQueueInfo() == nil {
		return fmt.Errorf("unversioned partition: %v %v", part, err)
	}
	if _, err := local.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Reason: "admin rebuild"}); err != nil {
		return err
	}
	before, err := fullLocalHistory(ctx, local.workflow, name, run)
	if err != nil || len(before.GetEvents()) != 3 {
		return fmt.Errorf("closed history: %v %v", before, err)
	}
	gen, err := client.GenerateLastHistoryReplicationTasks(ctx, &admin.GenerateLastHistoryReplicationTasksRequest{Namespace: name, Execution: run, TargetClusters: []string{peer.name}})
	if err != nil || gen.GetHistoryLength() != int64(len(before.Events)) || gen.GetStateTransitionCount() <= 0 {
		return fmt.Errorf("generate: %v %v", gen, err)
	}
	if _, err := client.RebuildMutableState(ctx, &admin.RebuildMutableStateRequest{Namespace: name, Execution: run}); err != nil {
		return fmt.Errorf("rebuild: %w", err)
	}
	if after, err := fullLocalHistory(ctx, local.workflow, name, run); err != nil || !proto.Equal(before, after) {
		return fmt.Errorf("rebuilt history: %v %v", after, err)
	}
	if err := adminTimer(ctx, client, ns, run, phase); err != nil {
		return err
	}
	// Only this namespace records transitions. The stream probe needs HistoryV2.
	const syncName = "admin-transition"
	if phase == 0 {
		_, err := local.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
			Namespace: syncName, IsGlobalNamespace: true, ActiveClusterName: local.name,
			Clusters:                         []*replication.ClusterReplicationConfig{{ClusterName: local.name}, {ClusterName: peer.name}},
			WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
		})
		if err != nil {
			return err
		}
		if err := peer.waitState(ctx, syncName, enums.NAMESPACE_STATE_REGISTERED, ""); err != nil {
			return err
		}
	}
	info, err := local.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: syncName})
	if err != nil {
		return err
	}
	syncReq := smokeStartRequest(syncName)
	var started *wf.StartWorkflowExecutionResponse
	if err := awaitRestore(ctx, "transition workflow", func(ctx context.Context) error {
		started, err = local.workflow.StartWorkflowExecution(ctx, syncReq)
		return err
	}); err != nil {
		return err
	}
	snapshot, err := client.SyncWorkflowState(ctx, &admin.SyncWorkflowStateRequest{
		NamespaceId: info.NamespaceInfo.Id, TargetClusterId: 2,
		Execution: &common.WorkflowExecution{WorkflowId: syncReq.WorkflowId, RunId: started.RunId},
	})
	state := snapshot.GetVersionedTransitionArtifact().GetSyncWorkflowStateSnapshotAttributes().GetState()
	if err != nil || state.GetExecutionState().GetRunId() != started.RunId || state.GetExecutionInfo().GetWorkflowId() != syncReq.WorkflowId || len(state.GetExecutionInfo().GetTransitionHistory()) == 0 {
		return fmt.Errorf("sync snapshot missing execution or transitions: %v", err)
	}
	fmt.Printf("Admin verified partition, refresh, generate, rebuild, timer insertion/removal and sync transitions=%d\n", len(state.ExecutionInfo.TransitionHistory))
	return nil
}

func adminTimer(ctx context.Context, client admin.AdminServiceClient, ns string, run *common.WorkflowExecution, phase int) error {
	fire := time.Date(2090, 1, phase+1, 0, 0, 0, 0, time.UTC)
	timer := &persistence.TimerTaskInfo{NamespaceId: ns, WorkflowId: run.WorkflowId, RunId: run.RunId, Version: 1,
		TaskType: serverenums.TASK_TYPE_WORKFLOW_RUN_TIMEOUT, VisibilityTime: timestamppb.New(fire)}
	data, err := proto.Marshal(timer)
	if err != nil {
		return err
	}
	blob := &common.DataBlob{EncodingType: enums.ENCODING_TYPE_PROTO3, Data: data}
	if _, err := client.AddTasks(ctx, &admin.AddTasksRequest{ShardId: 1, Tasks: []*admin.AddTasksRequest_Task{{CategoryId: 2, Blob: blob}}}); err != nil {
		return fmt.Errorf("add timer: %w", err)
	}
	list := &admin.ListHistoryTasksRequest{ShardId: 1, Category: 2, BatchSize: 10, TaskRange: &history.TaskRange{
		InclusiveMinTaskKey: &history.TaskKey{FireTime: timestamppb.New(fire.Add(-time.Second))},
		ExclusiveMaxTaskKey: &history.TaskKey{FireTime: timestamppb.New(fire.Add(time.Second))},
	}}
	got, err := client.ListHistoryTasks(ctx, list)
	if err != nil || len(got.GetTasks()) != 1 || len(got.NextPageToken) != 0 {
		return fmt.Errorf("list inserted timer: %v %v", got, err)
	}
	t := got.Tasks[0]
	// Go shard key allocation advances even a millisecond-aligned timer by one tick.
	if t.NamespaceId != ns || t.WorkflowId != run.WorkflowId || t.RunId != run.RunId || t.TaskId <= 0 || t.TaskType != timer.TaskType || t.Version != timer.Version || !t.FireTime.AsTime().Equal(fire.Add(time.Millisecond)) {
		return fmt.Errorf("unexpected timer: %v", t)
	}
	if _, err := client.RemoveTask(ctx, &admin.RemoveTaskRequest{ShardId: 1, Category: 2, TaskId: t.TaskId, VisibilityTime: t.FireTime}); err != nil {
		return fmt.Errorf("remove timer: %w", err)
	}
	if got, err := client.ListHistoryTasks(ctx, list); err != nil || len(got.Tasks) != 0 || len(got.NextPageToken) != 0 {
		return fmt.Errorf("timer still present: %v %v", got, err)
	}
	return nil
}
