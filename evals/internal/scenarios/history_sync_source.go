package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	h "go.temporal.io/server/api/historyservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence/serialization"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Compare against independent database and DescribeMutableState reads before repair.
func checkSyncSource(ctx context.Context, svc h.HistoryServiceClient, ns string, run client.WorkflowRun, row repairRow, closed bool) error {
	ex := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	for _, test := range []struct{ ns, rid, message string }{{"", ex.RunId, "Namespace not set on request."}, {ns, "bad", "RunId is not valid UUID."}} {
		_, err := svc.SyncWorkflowState(ctx, &h.SyncWorkflowStateRequest{NamespaceId: test.ns, Execution: &commonpb.WorkflowExecution{WorkflowId: ex.WorkflowId, RunId: test.rid}})
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != test.message {
			return fmt.Errorf("sync invalid argument: %v", err)
		}
	}
	desc, err := svc.DescribeMutableState(ctx, &h.DescribeMutableStateRequest{NamespaceId: ns, Execution: ex})
	if err != nil {
		return err
	}
	want := desc.GetDatabaseMutableState()
	info := want.GetExecutionInfo()
	if len(info.GetTransitionHistory()) == 0 || info.LastFirstEventTxnId == 0 || want.NextEventId != row.next || !proto.Equal(info.VersionHistories, row.info.VersionHistories) {
		return fmt.Errorf("sync precondition missing persisted transition or transaction")
	}
	info.WorkflowExecutionTimerTaskStatus = 0
	info.LastFirstEventTxnId = 0
	info.CloseVisibilityTaskId = 0
	info.CloseTransferTaskId = 0
	info.ParentClock = nil
	info.StateMachineTimers = nil
	info.TaskGenerationShardClockTimestamp = 0
	info.PersistenceMetadata = nil
	if info.ExecutionStats != nil {
		info.ExecutionStats.StorageUsage = nil
	}
	req := &h.SyncWorkflowStateRequest{NamespaceId: ns, Execution: ex, TargetClusterId: 2}
	for range 2 {
		resp, err := svc.SyncWorkflowState(ctx, req)
		if err != nil {
			return err
		}
		art := resp.GetVersionedTransitionArtifact()
		snap := art.GetSyncWorkflowStateSnapshotAttributes().GetState()
		if !proto.Equal(snap, want) || len(art.EventBatches) != 0 || art.NewRunInfo != nil || art.IsFirstSync || art.IsForceReplication || art.IsCloseTransferTaskAcked {
			return fmt.Errorf("sync snapshot mismatch info=%t state=%t root=%t next=%d", proto.Equal(snap.GetExecutionInfo(), info), proto.Equal(snap.GetExecutionState(), want.ExecutionState), proto.Equal(snap.GetChasmNodes()[""], want.ChasmNodes[""]), snap.GetNextEventId())
		}
	}
	last := info.TransitionHistory[len(info.TransitionHistory)-1]
	req.VersionedTransition = last
	req.VersionHistories = info.VersionHistories
	resp, err := svc.SyncWorkflowState(ctx, req)
	if err != nil {
		return err
	}
	art := resp.GetVersionedTransitionArtifact()
	attrs := art.GetSyncWorkflowStateMutationAttributes()
	delta := attrs.GetStateMutation()
	if !proto.Equal(attrs.GetExclusiveStartVersionedTransition(), last) || delta == nil || len(art.EventBatches) != 0 || len(delta.UpdatedChasmNodes)+len(delta.UpdatedSubStateMachines)+len(delta.SubStateMachineTombstoneBatches)+len(delta.UpdatedActivityInfos)+len(delta.UpdatedTimerInfos)+len(delta.UpdatedUpdateInfos) != 0 || delta.ExecutionInfo.LastFirstEventTxnId != 0 || !proto.Equal(delta.ExecutionState, want.ExecutionState) {
		return fmt.Errorf("sync current transition did not produce empty delta")
	}
	if closed {
		// The completed run consists of batches [1,2], [3], [4,5]. Request only the last one.
		histories := proto.CloneOf(info.VersionHistories)
		branch := histories.Histories[histories.CurrentVersionHistoryIndex]
		branch.Items[len(branch.Items)-1].EventId = info.LastFirstEventId - 1
		req.VersionHistories = histories
		req.VersionedTransition = proto.CloneOf(last)
		req.VersionedTransition.TransitionCount--
		resp, err = svc.SyncWorkflowState(ctx, req)
		if err != nil {
			return err
		}
		art = resp.GetVersionedTransitionArtifact()
		attrs = art.GetSyncWorkflowStateMutationAttributes()
		if len(art.GetEventBatches()) != 1 || !proto.Equal(attrs.GetExclusiveStartVersionedTransition(), req.VersionedTransition) || !proto.Equal(attrs.GetStateMutation().GetExecutionState(), want.ExecutionState) {
			return fmt.Errorf("sync missing terminal delta or batch count=%d", len(art.GetEventBatches()))
		}
		blob := art.EventBatches[0]
		events, err := serialization.NewSerializer().DeserializeEvents(blob)
		if err != nil {
			return err
		}
		if len(events) == 0 || events[0].EventId != info.LastFirstEventId || events[len(events)-1].EventId != row.next-1 {
			return fmt.Errorf("unexpected sync event range")
		}
		var token p.HistoryBranch
		if err := proto.Unmarshal(branch.BranchToken, &token); err != nil {
			return err
		}
		tree, err := uuid.Parse(token.TreeId)
		if err != nil {
			return err
		}
		bid, err := uuid.Parse(token.BranchId)
		if err != nil {
			return err
		}
		raw, err := repairRows(ctx, ns, run, fmt.Sprintf(`SELECT encode(data,'hex') FROM history_node WHERE shard_id=%d AND tree_id=uuid_send('%s'::uuid) AND branch_id=uuid_send('%s'::uuid) AND node_id=%d;`, row.shard, tree, bid, info.LastFirstEventId))
		if err != nil {
			return err
		}
		if raw != hex.EncodeToString(blob.Data) {
			return fmt.Errorf("sync terminal batch differs from persisted node")
		}
		fmt.Printf("sync terminal batch %d..%d persisted bytes=%d\n", events[0].EventId, events[len(events)-1].EventId, len(blob.Data))
	}
	req.VersionedTransition = proto.CloneOf(last)
	req.VersionedTransition.NamespaceFailoverVersion++
	req.VersionHistories = info.VersionHistories
	resp, err = svc.SyncWorkflowState(ctx, req)
	if err != nil {
		return err
	}
	if !proto.Equal(resp.GetVersionedTransitionArtifact().GetSyncWorkflowStateSnapshotAttributes().GetState(), want) {
		return fmt.Errorf("ahead transition did not fall back to snapshot")
	}
	after, err := readRepair(ctx, ns, run)
	if err != nil {
		return err
	}
	if after.version != row.version || after.next != row.next || !proto.Equal(after.info, row.info) {
		return fmt.Errorf("sync changed persisted execution")
	}
	fmt.Printf("sync closed=%t snapshots=2 current delta empty ahead snapshot db=%d next=%d\n", closed, row.version, row.next)
	return nil
}
