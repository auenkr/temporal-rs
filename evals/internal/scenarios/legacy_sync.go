package scenarios

import (
	"context"
	"fmt"

	common "go.temporal.io/api/common/v1"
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
