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
	"go.temporal.io/server/chasm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type limiterRecord struct {
	run           string
	version, next int64
	root          *p.ChasmNode
	transition    *p.VersionedTransition
	raw           string
}

func readLimiter(ctx context.Context, ns string, run client.WorkflowRun, kind uint32) (limiterRecord, error) {
	var r limiterRecord
	raw, err := repairRows(ctx, ns, run, fmt.Sprintf(`SELECT encode(e.run_id,'hex'),e.db_record_version,e.next_event_id,encode(e.data,'hex'),encode(n.metadata,'hex'),encode(n.data,'hex'),encode(e.state,'hex'),encode(c.data,'hex')
 FROM current_chasm_executions c JOIN executions e ON (e.shard_id,e.namespace_id,e.workflow_id,e.run_id)=(c.shard_id,c.namespace_id,c.business_id,c.run_id)
 JOIN chasm_node_maps n ON (n.shard_id,n.namespace_id,n.run_id)=(e.shard_id,e.namespace_id,e.run_id)
 WHERE c.namespace_id=uuid_send(:'ns'::uuid) AND c.business_id=:'wid' AND c.archetype_id=%d AND n.workflow_id=c.business_id AND octet_length(n.chasm_path)=0;`, kind))
	if err != nil {
		return r, err
	}
	r.raw = raw
	var id, info, meta, data string
	if _, err := fmt.Sscan(raw, &id, &r.version, &r.next, &info, &meta, &data); err != nil {
		return r, fmt.Errorf("limiter row: %w", err)
	}
	rid, err := uuid.Parse(id)
	if err != nil {
		return r, err
	}
	r.run = rid.String()
	var i p.WorkflowExecutionInfo
	var m p.ChasmNodeMetadata
	for _, v := range []struct {
		raw string
		msg proto.Message
	}{{info, &i}, {meta, &m}} {
		b, err := hex.DecodeString(v.raw)
		if err != nil {
			return r, err
		}
		if err := proto.Unmarshal(b, v.msg); err != nil {
			return r, err
		}
	}
	b, err := hex.DecodeString(data)
	if err != nil {
		return r, err
	}
	if len(i.TransitionHistory) == 0 || m.GetComponentAttributes().GetTypeId() != kind || r.run == run.GetRunID() || r.next != 1 {
		return r, fmt.Errorf("invalid limiter identity, next=%d transitions=%d", r.next, len(i.TransitionHistory))
	}
	r.transition = i.TransitionHistory[len(i.TransitionHistory)-1]
	r.root = &p.ChasmNode{Metadata: &m, Data: &commonpb.DataBlob{Data: b}}
	return r, nil
}

// A colliding business ID must resolve through current_chasm_executions.
func syncLimiter(ctx context.Context, svc h.HistoryServiceClient, ns string, run client.WorkflowRun) error {
	kind := chasm.GenerateTypeID("flowcontrol.concurrency_limiter")
	slot := uuid.NewString()
	wf, err := readRepair(ctx, ns, run)
	if err != nil {
		return err
	}
	if err := ReserveAndCommitSlot(ctx, ns, run.GetID(), slot, nil); err != nil {
		return err
	}
	before, err := readLimiter(ctx, ns, run, kind)
	if err != nil {
		return err
	}
	req := &h.SyncWorkflowStateRequest{NamespaceId: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: "bad"}, ArchetypeId: kind, TargetClusterId: 2}
	if _, err := svc.SyncWorkflowState(ctx, req); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "RunId is not valid UUID." {
		return fmt.Errorf("invalid limiter run: %v", err)
	}
	checkRoot := func(root *p.ChasmNode, row limiterRecord) bool {
		return proto.Equal(root.GetMetadata(), row.root.Metadata) && string(root.GetData().GetData()) == string(row.root.Data.Data)
	}
	var snap *p.WorkflowMutableState
	for _, rid := range []string{before.run, ""} {
		req.Execution.RunId = rid
		resp, err := svc.SyncWorkflowState(ctx, req)
		if err != nil {
			return fmt.Errorf("snapshot explicit=%t: %w", rid != "", err)
		}
		art := resp.GetVersionedTransitionArtifact()
		s := art.GetSyncWorkflowStateSnapshotAttributes().GetState()
		if s.GetExecutionState().GetRunId() != before.run || s.GetNextEventId() != before.next || len(art.EventBatches) != 0 || art.NewRunInfo != nil || !checkRoot(s.ChasmNodes[""], before) || s.ExecutionInfo.LastFirstEventTxnId != 0 || s.ExecutionInfo.GetExecutionStats().GetStorageUsage() != nil || snap != nil && !proto.Equal(snap, s) {
			return fmt.Errorf("limiter snapshot mismatch next=%d nodes=%d", s.GetNextEventId(), len(s.GetChasmNodes()))
		}
		snap = s
	}
	current, err := readLimiter(ctx, ns, run, kind)
	if err != nil || current.raw != before.raw {
		return fmt.Errorf("snapshot changed limiter: %v", err)
	}
	if _, err := applySlots(ctx, &slotBatch{NamespaceId: ns, Key: run.GetID(), ReleaseSlots: []string{slot}}); err != nil {
		return err
	}
	after, err := readLimiter(ctx, ns, run, kind)
	if err != nil {
		return err
	}
	if after.version != before.version+1 || after.run != before.run || after.transition.TransitionCount <= before.transition.TransitionCount || checkRoot(before.root, after) {
		return fmt.Errorf("release did not persist a new limiter transition")
	}
	for _, min := range []*p.VersionedTransition{before.transition, before.transition, after.transition} {
		req.VersionedTransition = min
		resp, err := svc.SyncWorkflowState(ctx, req)
		if err != nil {
			return err
		}
		art := resp.GetVersionedTransitionArtifact()
		a := art.GetSyncWorkflowStateMutationAttributes()
		d := a.GetStateMutation()
		if !proto.Equal(a.GetExclusiveStartVersionedTransition(), min) || d.GetExecutionState().GetRunId() != after.run || len(art.EventBatches) != 0 || art.NewRunInfo != nil {
			return fmt.Errorf("limiter mutation missing for %v", min)
		}
		if min == after.transition {
			if len(d.UpdatedChasmNodes) != 0 {
				return fmt.Errorf("current limiter repeated nodes")
			}
		} else if !checkRoot(d.UpdatedChasmNodes[""], after) {
			return fmt.Errorf("changed limiter root differs from SQL")
		}
	}
	final, err := readLimiter(ctx, ns, run, kind)
	if err != nil || final.raw != after.raw {
		return fmt.Errorf("delta changed limiter: %v", err)
	}
	check, err := readRepair(ctx, ns, run)
	if err != nil || check.version != wf.version || check.next != wf.next || !proto.Equal(check.info, wf.info) {
		return fmt.Errorf("colliding workflow changed: %v", err)
	}
	fmt.Printf("standalone limiter snapshots=2 changed=2 empty=1 db=%d->%d transition=%d->%d workflowDB=%d next=%d\n", before.version, after.version, before.transition.TransitionCount, after.transition.TransitionCount, wf.version, wf.next)
	return CheckSlotAvailable(ctx, ns, run.GetID(), true)
}
