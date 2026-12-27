package scenarios

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	enums "go.temporal.io/server/api/enums/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"google.golang.org/protobuf/proto"
)

func legacySync(ctx context.Context, service history.HistoryServiceClient, ns string, execution *common.WorkflowExecution) error {
	request := &history.GetDLQReplicationMessagesRequest{}
	for index, kind := range []enums.TaskType{enums.TASK_TYPE_REPLICATION_SYNC_WORKFLOW_STATE, enums.TASK_TYPE_REPLICATION_SYNC_HSM} {
		request.TaskInfos = append(request.TaskInfos, &replication.ReplicationTaskInfo{NamespaceId: ns, WorkflowId: execution.WorkflowId, RunId: execution.RunId, TaskType: kind, TaskId: int64(21 + index)})
	}
	response, err := service.GetDLQReplicationMessages(ctx, request)
	if err != nil || len(response.GetReplicationTasks()) != 2 {
		return fmt.Errorf("legacy sync tasks: %v %v", response, err)
	}
	stateTask, hsmTask := response.ReplicationTasks[0], response.ReplicationTasks[1]
	state := stateTask.GetSyncWorkflowStateTaskAttributes().GetWorkflowState()
	info := state.GetExecutionInfo()
	if stateTask.GetSourceTaskId() != 21 || state.GetNextEventId() != 6 || info.GetWorkflowId() != execution.WorkflowId || state.GetExecutionState().GetRunId() != execution.RunId || info.GetCloseTransferTaskId() != 0 || info.GetLastFirstEventTxnId() != 0 || info.GetExecutionStats().GetStorageUsage() != nil {
		return fmt.Errorf("legacy sync snapshot: %v", stateTask)
	}
	hsm := hsmTask.GetSyncHsmAttributes()
	root := hsm.GetStateMachineNode()
	versions := info.GetVersionHistories()
	if hsmTask.GetSourceTaskId() != 22 || hsm.GetNamespaceId() != ns || hsm.GetWorkflowId() != execution.WorkflowId || hsm.GetRunId() != execution.RunId || root.GetTransitionCount() != 1 || root.GetInitialVersionedTransition() == nil || root.GetLastUpdateVersionedTransition() == nil || len(versions.GetHistories()) != 1 || !proto.Equal(hsm.GetVersionHistory(), versions.Histories[0]) {
		return fmt.Errorf("legacy sync HSM: %v", hsmTask)
	}
	fmt.Println("legacy sync completed snapshot and HSM verified")
	return nil
}

func legacyActivity(ctx context.Context, service history.HistoryServiceClient, env *Env, ns string) error {
	queue := "sync-" + uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "pause")
	if err != nil {
		return err
	}
	workflow := pausedWorkflow{resetWorkflow: resetWorkflow{env: env, namespaceID: ns, id: run.GetID(), queue: queue}, runID: run.GetRunID()}
	if err := workflow.scheduleRetry(ctx); err != nil {
		return err
	}
	desc, err := service.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: ns, Execution: workflow.execution(run.GetRunID())})
	activities := desc.GetDatabaseMutableState().GetActivityInfos()
	if err != nil || len(activities) != 1 {
		return fmt.Errorf("legacy sync activity state: %v %v", activities, err)
	}
	for id, activity := range activities {
		info := &replication.ReplicationTaskInfo{NamespaceId: ns, WorkflowId: run.GetID(), RunId: run.GetRunID(), TaskType: enums.TASK_TYPE_REPLICATION_SYNC_ACTIVITY, TaskId: 23, ScheduledEventId: id, Version: activity.Version}
		stale := proto.Clone(info).(*replication.ReplicationTaskInfo)
		stale.Version++
		response, err := service.GetDLQReplicationMessages(ctx, &history.GetDLQReplicationMessagesRequest{TaskInfos: []*replication.ReplicationTaskInfo{info, stale}})
		if err != nil || len(response.GetReplicationTasks()) != 2 || !proto.Equal(response.ReplicationTasks[1], &replication.ReplicationTask{}) {
			return fmt.Errorf("legacy sync stale activity: %v %v", response, err)
		}
		task := response.ReplicationTasks[0]
		attrs := task.GetSyncActivityTaskAttributes()
		if task.GetSourceTaskId() != 23 || attrs.GetScheduledEventId() != id || attrs.GetAttempt() != 2 || attrs.GetStartedTime() != nil || attrs.GetLastFailure() == nil || !proto.Equal(attrs.GetLastFailure(), activity.RetryLastFailure) || !proto.Equal(attrs.GetScheduledTime(), activity.ScheduledTime) || !proto.Equal(attrs.GetRetryInitialInterval(), activity.RetryInitialInterval) || attrs.GetRetryMaximumAttempts() != 5 {
			return fmt.Errorf("legacy sync retry: %v", task)
		}
	}
	fmt.Println("legacy sync activity retry and stale version verified")
	return env.Client.TerminateWorkflow(ctx, run.GetID(), run.GetRunID(), "sync verified")
}
