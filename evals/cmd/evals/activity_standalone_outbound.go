package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	rep "go.temporal.io/server/api/replication/v1"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"google.golang.org/protobuf/proto"
)

// Observe the unmodified standby-to-active Admin stream, including fallback artifacts.
type outboundActivityTrace struct {
	reconnectTrace
	mu    sync.Mutex
	tasks []*rep.ReplicationTask
}

func (r *outboundActivityTrace) observe(task *rep.ReplicationTask) {
	a := task.GetSyncVersionedTransitionTaskAttributes()
	if !strings.HasPrefix(a.GetWorkflowId(), "outbound-") {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tasks = append(r.tasks, proto.Clone(task).(*rep.ReplicationTask))
}

// Wait for source-side acknowledgement before producing the next update. This
// makes each exclusive base observable without changing the reader interval.
func (r *outboundActivityTrace) acked(ctx context.Context, t *wf.PollActivityTaskQueueResponse, step int) error {
	if err := waitForReplicationAcks(ctx, "active", time.Time{}, time.Time{}); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.tasks) != step {
		return fmt.Errorf("outbound step %d saw %d tasks", step, len(r.tasks))
	}
	task := r.tasks[step-1]
	a := task.GetSyncVersionedTransitionTaskAttributes()
	artifact := a.GetVersionedTransitionArtifact()
	if a.GetRunId() != t.ActivityRunId || a.GetWorkflowId() != t.ActivityId || task.GetVersionedTransition().GetTransitionCount() != int64(step) || task.GetVersionedTransition().GetNamespaceFailoverVersion() != 2 {
		return fmt.Errorf("outbound key or transition mismatch %v", task.GetVersionedTransition())
	}
	delta := artifact.GetSyncWorkflowStateMutationAttributes()
	base := delta.GetExclusiveStartVersionedTransition()
	nodes := delta.GetStateMutation().GetUpdatedChasmNodes()
	if step == 1 {
		if snap := artifact.GetSyncWorkflowStateSnapshotAttributes(); snap != nil {
			nodes = snap.GetState().GetChasmNodes()
		} else if base == nil || base.GetTransitionCount() != 0 {
			return fmt.Errorf("invalid initial artifact")
		}
		if nodes[""] == nil || nodes["LastAttempt"] == nil {
			return fmt.Errorf("missing initial nodes")
		}
	} else {
		if artifact.GetIsFirstSync() || base.GetTransitionCount() != int64(step-1) || base.GetNamespaceFailoverVersion() != 2 || nodes["RequestData"] != nil || task.SourceTaskId <= r.tasks[step-2].SourceTaskId {
			return fmt.Errorf("outbound step %d expected mutation from %d got base=%v nodes=%d", step, step-1, base, len(nodes))
		}
	}
	fmt.Printf("outbound run=%s task=%d step=%d snapshot=%t base=%d nodes=%d\n", a.RunId, task.SourceTaskId, step, artifact.GetSyncWorkflowStateSnapshotAttributes() != nil, base.GetTransitionCount(), len(nodes))
	if step == 1 {
		return nil
	}
	path := "LastHeartbeat"
	var decoded proto.Message = &activitypb.ActivityHeartbeatState{}
	if step == 4 {
		path = "Outcome"
		decoded = &activitypb.ActivityOutcome{}
	}
	node := nodes[path]
	if node == nil || !proto.Equal(node.GetMetadata().GetLastUpdateVersionedTransition(), task.GetVersionedTransition()) {
		return fmt.Errorf("wrong %s transition at %d", path, step)
	}
	if err := proto.Unmarshal(node.GetData().GetData(), decoded); err != nil {
		return err
	}
	expected := fmt.Sprintf("checkpoint-%s-%d", a.RunId, step-1)
	var actual *common.Payloads
	switch v := decoded.(type) {
	case *activitypb.ActivityHeartbeatState:
		if v.TotalHeartbeatCount != int64(step-1) || v.RecordedTime == nil {
			return fmt.Errorf("invalid wire heartbeat %v", v)
		}
		actual = v.Details
	case *activitypb.ActivityOutcome:
		expected = "terminal-" + a.RunId
		actual = v.GetSuccessful().GetOutput()
	}
	if !proto.Equal(actual, &common.Payloads{Payloads: []*common.Payload{{Data: []byte(expected)}}}) {
		return fmt.Errorf("unexpected %s payload %v", path, actual)
	}
	for _, db := range []string{"global_active", "global_standby"} {
		rows, err := standaloneRows(ctx, db, uuid.MustParse(a.RunId))
		if err != nil {
			return err
		}
		if err := checkOutboundRow(rows, path, node); err != nil {
			return fmt.Errorf("%s step=%d: %w", db, step, err)
		}
	}
	return nil
}

func checkOutboundRow(rows, path string, node *pb.ChasmNode) error {
	for _, row := range strings.Split(rows, "\n") {
		parts := strings.Split(row, "|")
		if len(parts) != 3 || parts[0] != hex.EncodeToString([]byte(path)) {
			continue
		}
		if parts[2] != hex.EncodeToString(node.GetData().GetData()) {
			return fmt.Errorf("%s data differs from wire", path)
		}
		b, err := hex.DecodeString(parts[1])
		if err != nil {
			return err
		}
		var meta pb.ChasmNodeMetadata
		if err := proto.Unmarshal(b, &meta); err != nil {
			return err
		}
		if !proto.Equal(meta.GetLastUpdateVersionedTransition(), node.GetMetadata().GetLastUpdateVersionedTransition()) {
			return fmt.Errorf("%s version differs from wire", path)
		}
		return nil
	}
	return fmt.Errorf("missing persisted %s", path)
}
