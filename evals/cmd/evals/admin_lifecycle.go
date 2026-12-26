package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	op "go.temporal.io/api/operatorservice/v1"
	schedule "go.temporal.io/api/schedule/v1"
	queue "go.temporal.io/api/taskqueue/v1"
	workflow "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

type adminEffects struct {
	name   string
	target *admin.DescribeMutableStateRequest
	clock  int64
}

func (effects *adminEffects) terminal(ctx context.Context, service wf.WorkflowServiceClient) error {
	describe := func(namespace, id string) (*workflow.WorkflowExecutionInfo, error) {
		response, err := service.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: namespace, Execution: &common.WorkflowExecution{WorkflowId: id}})
		if err != nil {
			return nil, err
		}
		info := response.GetWorkflowExecutionInfo()
		if info.GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
			return nil, fmt.Errorf("%s status %v", id, info.GetStatus())
		}
		return info, nil
	}
	job, err := describe("temporal-system", effects.name+":job")
	if err != nil {
		return err
	}
	var stats struct{ NumSuccess, NumFailure int }
	if err := converter.GetDefaultDataConverter().FromPayload(job.GetMemo().GetFields()["batch_operation_stats"], &stats); err != nil {
		return fmt.Errorf("batch stats: %w", err)
	}
	if stats.NumSuccess != 1 || stats.NumFailure != 0 {
		return fmt.Errorf("batch stats: %+v", stats)
	}
	if _, err := describe(effects.name, "temporal-sys-scheduler:paused"); err != nil {
		return err
	}
	result, err := service.DescribeSchedule(ctx, &wf.DescribeScheduleRequest{Namespace: effects.name, ScheduleId: "paused"})
	if err != nil {
		return fmt.Errorf("migrated schedule: %w", err)
	}
	stored := result.GetSchedule()
	action := stored.GetAction().GetStartWorkflow()
	intervals := stored.GetSpec().GetInterval()
	if !stored.GetState().GetPaused() || stored.GetState().GetNotes() != effects.name || action.GetWorkflowId() != "scheduled" || action.GetWorkflowType().GetName() != "AdminProof" || action.GetTaskQueue().GetName() != "admin-proof" || len(intervals) != 1 || intervals[0].GetInterval().AsDuration() != time.Hour {
		return fmt.Errorf("migration lost schedule state: %v", stored)
	}
	return nil
}

func (effects *adminEffects) verify(ctx context.Context, service wf.WorkflowServiceClient, client admin.AdminServiceClient) error {
	if err := effects.terminal(ctx, service); err != nil {
		return err
	}
	state, err := client.DescribeMutableState(ctx, effects.target)
	if err != nil {
		return err
	}
	if got := state.GetDatabaseMutableState().GetExecutionInfo().GetTaskGenerationShardClockTimestamp(); got != effects.clock {
		return fmt.Errorf("persisted generation clock %d, want %d", got, effects.clock)
	}
	return nil
}

func adminLifecyclePositives(ctx context.Context, local *restoreCluster, client admin.AdminServiceClient, phase string, effects *adminEffects) error {
	name := "admin-lifecycle-" + phase
	_, err := local.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)})
	if err != nil {
		return fmt.Errorf("register: %w", err)
	}
	get := &admin.GetNamespaceRequest{Attributes: &admin.GetNamespaceRequest_Namespace{Namespace: name}}
	if _, err := local.operator.SoftDeleteNamespace(ctx, &op.SoftDeleteNamespaceRequest{Namespace: name}); err != nil {
		return fmt.Errorf("soft delete: %w", err)
	}
	if _, err := local.operator.RestoreNamespace(ctx, &op.RestoreNamespaceRequest{Namespace: name}); err != nil {
		return fmt.Errorf("restore: %w", err)
	}
	before, err := client.GetNamespace(ctx, get)
	restore := before.GetRestoreInfo()
	if err != nil || restore.GetRestoreId() == "" || restore.GetState() != enums.NAMESPACE_RESTORE_STATE_RUNNING {
		return fmt.Errorf("running restore: %v %v", restore, err)
	}
	closeRequest := &admin.CloseNamespaceRestoreRequest{NamespaceId: before.Info.Id, RestoreId: restore.RestoreId, State: enums.NAMESPACE_RESTORE_STATE_COMPLETED}
	if _, err := client.CloseNamespaceRestore(ctx, closeRequest); err != nil {
		return fmt.Errorf("close restore: %w", err)
	}
	after, err := client.GetNamespace(ctx, get)
	closed := after.GetRestoreInfo()
	if err != nil || closed.GetRestoreId() != restore.RestoreId || closed.GetState() != closeRequest.State || closed.GetCloseTime() == nil || after.ConfigVersion <= before.ConfigVersion {
		return fmt.Errorf("closed restore: %v %v", after, err)
	}
	const alias = "AdminLifecycleKeyword"
	_, err = client.AddSearchAttributes(ctx, &admin.AddSearchAttributesRequest{Namespace: name, SearchAttributes: map[string]enums.IndexedValueType{alias: enums.INDEXED_VALUE_TYPE_KEYWORD}})
	if err != nil {
		return fmt.Errorf("add alias: %w", err)
	}
	stored, err := client.GetNamespace(ctx, get)
	if err != nil {
		return err
	}
	found := false
	for _, value := range stored.GetConfig().GetCustomSearchAttributeAliases() {
		found = found || value == alias
	}
	if !found {
		return fmt.Errorf("missing persisted alias: %v", stored.Config)
	}
	const sid, identity = "paused", "admin-proof"
	taskQueue := &queue.TaskQueue{Name: "admin-proof"}
	kind := &common.WorkflowType{Name: "AdminProof"}
	_, err = local.workflow.CreateSchedule(ctx, &wf.CreateScheduleRequest{Namespace: name, ScheduleId: sid, RequestId: uuid.NewString(), Schedule: &schedule.Schedule{
		Spec:  &schedule.ScheduleSpec{Interval: []*schedule.IntervalSpec{{Interval: durationpb.New(time.Hour)}}},
		State: &schedule.ScheduleState{Paused: true, Notes: name},
		Action: &schedule.ScheduleAction{Action: &schedule.ScheduleAction_StartWorkflow{StartWorkflow: &workflow.NewWorkflowExecutionInfo{
			WorkflowId: "scheduled", WorkflowType: kind, TaskQueue: taskQueue,
		}}},
	}})
	if err != nil {
		return fmt.Errorf("create schedule: %w", err)
	}
	_, err = client.MigrateSchedule(ctx, &admin.MigrateScheduleRequest{Namespace: name, ScheduleId: sid, Target: admin.MigrateScheduleRequest_SCHEDULER_TARGET_CHASM, Identity: identity, RequestId: uuid.NewString()})
	if err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	if err := awaitRestore(ctx, "scheduler migration signal persisted", func(ctx context.Context) error {
		page, err := local.workflow.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: name, Execution: &common.WorkflowExecution{WorkflowId: "temporal-sys-scheduler:" + sid}})
		if err != nil {
			return err
		}
		for _, event := range page.GetHistory().GetEvents() {
			signal := event.GetWorkflowExecutionSignaledEventAttributes()
			if signal.GetSignalName() == "migrate-to-chasm" && signal.GetIdentity() == identity {
				return nil
			}
		}
		return fmt.Errorf("migration signal missing")
	}); err != nil {
		return err
	}
	start, err := local.workflow.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{Namespace: name, WorkflowId: "refresh", WorkflowType: kind, TaskQueue: taskQueue, RequestId: uuid.NewString()})
	if err != nil {
		return fmt.Errorf("refresh target: %w", err)
	}
	effects.name = name
	effects.target = &admin.DescribeMutableStateRequest{Namespace: name, Execution: &common.WorkflowExecution{WorkflowId: "refresh", RunId: start.RunId}, Archetype: "workflow.workflow"}
	initial, err := client.DescribeMutableState(ctx, effects.target)
	if err != nil || initial.GetDatabaseMutableState().GetExecutionInfo() == nil {
		return fmt.Errorf("initial refresh target: %v", err)
	}
	clock := initial.GetDatabaseMutableState().GetExecutionInfo().GetTaskGenerationShardClockTimestamp()
	batch, err := client.StartAdminBatchOperation(ctx, &admin.StartAdminBatchOperationRequest{Namespace: name, JobId: "job", Reason: "admin-proof", Identity: identity,
		Executions: []*common.WorkflowExecution{effects.target.Execution},
		Operation:  &admin.StartAdminBatchOperationRequest_RefreshTasksOperation{RefreshTasksOperation: &admin.BatchOperationRefreshTasks{}},
	})
	if err != nil || batch.GetWorkflowId() != name+":job" {
		return fmt.Errorf("start batch: %v %v", batch, err)
	}
	job, err := local.workflow.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: "temporal-system", Execution: &common.WorkflowExecution{WorkflowId: batch.WorkflowId}})
	if err != nil || job.GetWorkflowExecutionInfo().GetType().GetName() != "temporal-sys-batch-workflow-protobuf" {
		return fmt.Errorf("system batch: %v %v", job, err)
	}
	if err := awaitRestore(ctx, phase+" scheduler and batch completed", func(ctx context.Context) error {
		return effects.terminal(ctx, local.workflow)
	}); err != nil {
		return err
	}
	refreshed, err := client.DescribeMutableState(ctx, effects.target)
	effects.clock = refreshed.GetDatabaseMutableState().GetExecutionInfo().GetTaskGenerationShardClockTimestamp()
	if err != nil || effects.clock <= clock {
		return fmt.Errorf("refresh generation clock %d -> %d: %v", clock, effects.clock, err)
	}
	fmt.Printf("%s Admin lifecycle: V1 completed, paused schedule preserved, batch success=1 failure=0, database clock %d -> %d\n", phase, clock, effects.clock)
	return nil
}
