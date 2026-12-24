package tests

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
)

// Go owns both ends of this check. Only the middle transaction uses Rust.
func TestRustHistoryMutableStateRoundTrip(t *testing.T) {
	env := selectedDatabase(t).start(t, allRust)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	serializer := serialization.NewSerializer()
	stores := env.factory.goFactory
	manager := newGoExecutionManager(open(t, stores.NewExecutionStore), serializer, env.logger)
	shards := p.NewShardManager(open(t, stores.NewShardStore), serializer)
	const shardID = 1
	shard, err := shards.GetOrCreateShard(ctx, &p.GetOrCreateShardRequest{
		ShardID: shardID, InitialShardInfo: RandomShardInfo(shardID, 1),
	})
	require.NoError(t, err)
	rangeID := shard.ShardInfo.RangeId
	namespaceID, workflowID, runID := uuid.NewString(), uuid.NewString(), uuid.NewString()
	token := RandomBranchToken(namespaceID, workflowID, runID, manager.GetHistoryBranchUtil())
	snapshot, events := RandomSnapshot(t, namespaceID, workflowID, runID, 1, 0,
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, 1, token)
	// Use a local running workflow with a single version history. RandomSnapshot
	// otherwise populates unsupported state machines and unrelated pending tasks.
	snapshot.ExecutionInfo = withUnknownFields(&persistencespb.WorkflowExecutionInfo{
		NamespaceId: namespaceID, WorkflowId: workflowID, FirstExecutionRunId: runID,
		TaskQueue: "original", VersionHistories: RandomVersionHistory(1, 0, token),
		ExecutionStats: &persistencespb.ExecutionStats{},
	})
	snapshot.ExecutionState = withUnknownFields(&persistencespb.WorkflowExecutionState{
		RunId: runID, FirstExecutionRunId: runID, CreateRequestId: uuid.NewString(),
		State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	})
	snapshot.ActivityInfos, snapshot.TimerInfos, snapshot.ChasmNodes = nil, nil, nil
	snapshot.ChildExecutionInfos, snapshot.RequestCancelInfos, snapshot.SignalInfos = nil, nil, nil
	snapshot.SignalRequestedIDs = map[string]struct{}{"go-request": {}}
	_, err = manager.CreateWorkflowExecution(ctx, &p.CreateWorkflowExecutionRequest{
		ShardID: shardID, RangeID: rangeID, Mode: p.CreateWorkflowModeBrandNew,
		ArchetypeID: chasm.WorkflowArchetypeID, NewWorkflowSnapshot: *snapshot, NewWorkflowEvents: events,
	})
	require.NoError(t, err)
	read := func() *p.GetWorkflowExecutionResponse {
		response, err := manager.GetWorkflowExecution(ctx, &p.GetWorkflowExecutionRequest{
			ShardID: shardID, NamespaceID: namespaceID, WorkflowID: workflowID, RunID: runID, ArchetypeID: chasm.WorkflowArchetypeID,
		})
		require.NoError(t, err)
		return response
	}
	before := read()
	require.NoError(t, env.factory.call(ctx, "ReadModifyWrite.HistoryMutableState", map[string]any{
		"ShardID": shardID, "RangeID": rangeID, "NamespaceID": namespaceID, "WorkflowID": workflowID,
		"RunID": runID, "ArchetypeID": chasm.WorkflowArchetypeID,
	}, nil))
	after := read()
	require.Equal(t, before.DBRecordVersion+1, after.DBRecordVersion)
	require.Equal(t, before.State.NextEventId, after.State.NextEventId)
	require.Equal(t, "rust-sticky", after.State.ExecutionInfo.StickyTaskQueue)
	require.Greater(t, after.State.ExecutionInfo.LastRunningClock, before.State.ExecutionInfo.LastRunningClock)
	require.Equal(t, "original", after.State.ExecutionInfo.TaskQueue)
	require.ElementsMatch(t, []string{"go-request", "rust-request"}, after.State.SignalRequestedIds)
	requireSameMessage(t, before.State.ExecutionInfo.VersionHistories, after.State.ExecutionInfo.VersionHistories)
	for _, pair := range [][2][]byte{
		{before.State.ExecutionInfo.ProtoReflect().GetUnknown(), after.State.ExecutionInfo.ProtoReflect().GetUnknown()},
		{before.State.ExecutionState.ProtoReflect().GetUnknown(), after.State.ExecutionState.ProtoReflect().GetUnknown()},
		{before.State.ExecutionInfo.ExecutionStats.ProtoReflect().GetUnknown(), after.State.ExecutionInfo.ExecutionStats.ProtoReflect().GetUnknown()},
		{before.State.ExecutionInfo.VersionHistories.Histories[0].Items[0].ProtoReflect().GetUnknown(), after.State.ExecutionInfo.VersionHistories.Histories[0].Items[0].ProtoReflect().GetUnknown()},
	} {
		require.NotEmpty(t, pair[0])
		require.Equal(t, pair[0], pair[1])
	}
}
