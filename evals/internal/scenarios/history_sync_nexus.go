package scenarios

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	commonnexus "go.temporal.io/server/common/nexus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type nexusSyncKey struct{ ns, id, run string }
type nexusSyncProbe struct {
	key, peer nexusSyncKey
	before    nexusSyncRow
	sibling   string
}
type nexusSyncRow struct {
	Version, Next int64
	Info, State   string
	Nodes         map[string]struct{ Meta, Data string }
	raw           string
	transition    *p.VersionedTransition
}

func (k nexusSyncKey) read(ctx context.Context) (nexusSyncRow, error) {
	var row nexusSyncRow
	raw, err := executionRows(ctx, k.ns, k.id, k.run, fmt.Sprintf(`SELECT json_build_object('Version',e.db_record_version,'Next',e.next_event_id,'Info',encode(e.data,'hex'),'State',encode(e.state,'hex'),'Pointer',to_jsonb(c),'Nodes',
 (SELECT json_object_agg(convert_from(n.chasm_path,'UTF8'),json_build_object('Meta',encode(n.metadata,'hex'),'Data',encode(n.data,'hex')) ORDER BY n.chasm_path) FROM chasm_node_maps n WHERE (n.shard_id,n.namespace_id,n.workflow_id,n.run_id)=(e.shard_id,e.namespace_id,e.workflow_id,e.run_id)))
 FROM current_chasm_executions c JOIN executions e ON (e.shard_id,e.namespace_id,e.workflow_id,e.run_id)=(c.shard_id,c.namespace_id,c.business_id,c.run_id)
 WHERE c.namespace_id=uuid_send(:'ns'::uuid) AND c.business_id=:'wid' AND c.run_id=uuid_send(:'rid'::uuid) AND c.archetype_id=%d;`, chasm.GenerateTypeID("nexusoperation.operation")))
	if err != nil {
		return row, err
	}
	if err := json.Unmarshal([]byte(raw), &row); err != nil {
		return row, fmt.Errorf("read Nexus SQL record: %w", err)
	}
	row.raw = raw
	data, err := hex.DecodeString(row.Info)
	if err != nil {
		return row, err
	}
	var info p.WorkflowExecutionInfo
	if err := proto.Unmarshal(data, &info); err != nil {
		return row, err
	}
	if len(info.TransitionHistory) == 0 || row.Next != 1 || len(row.Nodes) == 0 || info.WorkflowId != k.id {
		return row, fmt.Errorf("Nexus record next=%d nodes=%d transitions=%d", row.Next, len(row.Nodes), len(info.TransitionHistory))
	}
	row.transition = info.TransitionHistory[len(info.TransitionHistory)-1]
	return row, nil
}

func (r nexusSyncRow) check(nodes map[string]*p.ChasmNode, min *p.VersionedTransition) error {
	count := 0
	for path, stored := range r.Nodes {
		var m p.ChasmNodeMetadata
		b, err := hex.DecodeString(stored.Meta)
		if err != nil {
			return err
		}
		if err := proto.Unmarshal(b, &m); err != nil {
			return err
		}
		if min != nil && m.GetLastUpdateVersionedTransition().GetTransitionCount() <= min.TransitionCount {
			continue
		}
		count++
		data, err := hex.DecodeString(stored.Data)
		if err != nil {
			return err
		}
		node := nodes[path]
		if !proto.Equal(node.GetMetadata(), &m) || !bytes.Equal(node.GetData().GetData(), data) {
			return fmt.Errorf("Nexus node %q differs from SQL metadata=%t data=%t", path, proto.Equal(node.GetMetadata(), &m), bytes.Equal(node.GetData().GetData(), data))
		}
	}
	if count != len(nodes) {
		return fmt.Errorf("expected %d nodes got %d", count, len(nodes))
	}
	return nil
}

func (k nexusSyncKey) request(run string) *h.SyncWorkflowStateRequest {
	return &h.SyncWorkflowStateRequest{NamespaceId: k.ns, Execution: &commonpb.WorkflowExecution{WorkflowId: k.id, RunId: run}, ArchetypeId: chasm.GenerateTypeID("nexusoperation.operation"), TargetClusterId: 2}
}
func (k nexusSyncKey) snapshots(ctx context.Context, svc h.HistoryServiceClient, r nexusSyncRow) error {
	var first *p.WorkflowMutableState
	for _, rid := range []string{k.run, ""} {
		resp, err := svc.SyncWorkflowState(ctx, k.request(rid))
		if err != nil {
			return fmt.Errorf("snapshot explicit=%t: %w", rid != "", err)
		}
		a := resp.GetVersionedTransitionArtifact()
		s := a.GetSyncWorkflowStateSnapshotAttributes().GetState()
		if s.GetExecutionState().GetRunId() != k.run || s.GetNextEventId() != r.Next || a.NewRunInfo != nil || len(a.EventBatches) != 0 || s.ExecutionInfo.LastFirstEventTxnId != 0 || s.ExecutionInfo.GetExecutionStats().GetStorageUsage() != nil || first != nil && !proto.Equal(first, s) {
			return fmt.Errorf("invalid standalone Nexus snapshot")
		}
		if err := r.check(s.ChasmNodes, nil); err != nil {
			return err
		}
		first = s
	}
	return nil
}
func beginNexusSync(ctx context.Context, svc h.HistoryServiceClient, req *h.CompleteNexusOperationChasmRequest, cases map[enums.NexusOperationExecutionStatus]*h.CompleteNexusOperationChasmRequest) (*nexusSyncProbe, error) {
	q := new(nexusSyncProbe)
	var err error
	q.key.ns, q.key.id, q.key.run, err = commonnexus.CompletionTarget(req.Completion)
	if err != nil {
		return nil, err
	}
	for _, other := range cases {
		if other != req {
			q.peer.ns, q.peer.id, q.peer.run, err = commonnexus.CompletionTarget(other.Completion)
			if err != nil {
				return nil, err
			}
			break
		}
	}
	peer, err := q.peer.read(ctx)
	if err != nil {
		return nil, err
	}
	q.sibling = peer.raw
	q.before, err = q.key.read(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := svc.SyncWorkflowState(ctx, q.key.request("bad")); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "RunId is not valid UUID." {
		return nil, fmt.Errorf("invalid Nexus ID: %v", err)
	}
	if err := q.key.snapshots(ctx, svc, q.before); err != nil {
		return nil, err
	}
	current, err := q.key.read(ctx)
	if err != nil || current.raw != q.before.raw {
		return nil, fmt.Errorf("snapshot changed Nexus execution: %v", err)
	}
	return q, nil
}
func (q *nexusSyncProbe) finish(ctx context.Context, svc h.HistoryServiceClient) error {
	return q.finishDelivery(ctx, svc, 0)
}
func (q *nexusSyncProbe) finishDelivery(ctx context.Context, svc h.HistoryServiceClient, attempts int32) error {
	after, err := q.key.read(ctx)
	if err != nil {
		return err
	}
	// Completion, each delivery result, and one backoff expiry per retry.
	writes := int64(1 + attempts + max(attempts-1, 0))
	if after.Version != q.before.Version+writes || after.transition.TransitionCount <= q.before.transition.TransitionCount {
		return fmt.Errorf("completion versions %d -> %d", q.before.Version, after.Version)
	}
	if attempts > 0 {
		count := 0
		for path, node := range after.Nodes {
			if strings.HasPrefix(path, "Callbacks#") {
				count++
				cb, err := decodeCallback(node.Data)
				if err != nil {
					return err
				}
				if err := verifySuccess(cb, attempts); err != nil {
					return err
				}
			}
		}
		if count != 1 {
			return fmt.Errorf("expected one persisted callback, got %d", count)
		}
		fmt.Printf("Nexus delivery persisted attempts=%d callbacks=%d\n", attempts, count)
	}
	if err := q.key.snapshots(ctx, svc, after); err != nil {
		return err
	}
	var first *p.WorkflowMutableStateMutation
	for _, min := range []*p.VersionedTransition{q.before.transition, q.before.transition, after.transition} {
		req := q.key.request(q.key.run)
		req.VersionedTransition = min
		resp, err := svc.SyncWorkflowState(ctx, req)
		if err != nil {
			return err
		}
		a := resp.GetVersionedTransitionArtifact()
		attrs := a.GetSyncWorkflowStateMutationAttributes()
		d := attrs.GetStateMutation()
		if !proto.Equal(attrs.GetExclusiveStartVersionedTransition(), min) || d.GetExecutionState().GetRunId() != q.key.run || a.NewRunInfo != nil || len(a.EventBatches) != 0 {
			return fmt.Errorf("invalid Nexus mutation")
		}
		if err := after.check(d.UpdatedChasmNodes, min); err != nil {
			return err
		}
		if min == q.before.transition {
			if len(d.UpdatedChasmNodes) == 0 || first != nil && !proto.Equal(first, d) {
				return fmt.Errorf("missing or inconsistent Nexus delta")
			}
			first = d
		} else if len(d.UpdatedChasmNodes) != 0 {
			return fmt.Errorf("current transition repeated changes")
		}
	}
	final, err := q.key.read(ctx)
	if err != nil || final.raw != after.raw {
		return fmt.Errorf("sync changed terminal record: %v", err)
	}
	peer, err := q.peer.read(ctx)
	if err != nil || peer.raw != q.sibling {
		return fmt.Errorf("unrelated Nexus execution changed: %v", err)
	}
	fmt.Printf("Nexus sync db=%d->%d transition=%d->%d nodes=%d->%d changed=%d snapshots=4 retries=1 current=empty sibling=unchanged\n", q.before.Version, after.Version, q.before.transition.TransitionCount, after.transition.TransitionCount, len(q.before.Nodes), len(after.Nodes), len(first.UpdatedChasmNodes))
	return nil
}
