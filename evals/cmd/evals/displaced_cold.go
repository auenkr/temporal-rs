package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	serverenums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	rep "go.temporal.io/server/api/replication/v1"
	"google.golang.org/protobuf/proto"
)

type displacedSlots struct {
	stream, first, last int64
	run                 string
}

type coldDisplaced struct {
	sourceDown   chan struct{}
	coldBase     atomic.Int64
	beat         atomic.Pointer[pb.ChasmNode]
	outcome      atomic.Pointer[pb.ChasmNode]
	original     atomic.Pointer[displacedSlots]
	disconnected chan struct{}
	secondDown   chan struct{}
	blocked      atomic.Int64
	syncs        atomic.Int64
	replay       atomic.Int64
	heartbeats   atomic.Int64
	terminal     atomic.Int64
	covered      atomic.Int64
}

// A new Rust stream has no conversion cache. Each unacknowledged slot
// carries the persisted terminal snapshot, including the last heartbeat.
func (c *coldDisplaced) regenerated(stream int64, task *rep.ReplicationTask) (bool, error) {
	slots := c.original.Load()
	a := task.GetSyncVersionedTransitionTaskAttributes()
	if slots == nil || stream == slots.stream || a.GetRunId() != slots.run {
		return false, nil
	}
	vt := task.GetVersionedTransition()
	state := a.GetVersionedTransitionArtifact().GetSyncWorkflowStateSnapshotAttributes().GetState()
	exec := state.GetExecutionState()
	nodes := state.GetChasmNodes()
	if vt.GetNamespaceFailoverVersion() != 2 || vt.GetTransitionCount() != 4 || exec.GetRunId() != slots.run || exec.GetState() != serverenums.WORKFLOW_EXECUTION_STATE_COMPLETED || exec.GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_TERMINATED || !proto.Equal(nodes["LastHeartbeat"], c.beat.Load()) || !proto.Equal(nodes["Outcome"], c.outcome.Load()) {
		return true, fmt.Errorf("invalid regenerated displaced snapshot task=%d transition=%v", task.SourceTaskId, vt)
	}
	fmt.Printf("displaced snapshot replay stream=%d task=%d run=%s transition=%v\n", stream, task.SourceTaskId, slots.run, vt)
	switch task.SourceTaskId {
	case slots.first:
		c.replay.Store(stream)
	case slots.last:
		if c.replay.Load() != stream {
			return true, fmt.Errorf("missing first displaced replay slot")
		}
		c.heartbeats.Store(stream)
	case c.terminal.Load():
		if c.heartbeats.Load() != stream {
			return true, fmt.Errorf("missing displaced heartbeat replay")
		}
	default:
		if task.SourceTaskId >= slots.first {
			return true, fmt.Errorf("unexpected displaced slot %d", task.SourceTaskId)
		}
	}
	return true, nil
}

func (c *coldDisplaced) replayed(stream int64, task *rep.ReplicationTask) bool {
	slots := c.original.Load()
	if slots != nil && stream == slots.stream && task.GetSyncVersionedTransitionTaskAttributes().GetRunId() == slots.run && task.GetVersionedTransition().GetTransitionCount() == 4 {
		c.terminal.Store(task.SourceTaskId)
	}
	if slots == nil || stream == slots.stream || task.GetVerifyVersionedTransitionTaskAttributes().GetRunId() != slots.run {
		return false
	}
	vt := task.GetVersionedTransition()
	fmt.Printf("cold displaced verification stream=%d task=%d run=%s transition=%v\n", stream, task.SourceTaskId, slots.run, vt)
	if vt.GetNamespaceFailoverVersion() != 2 {
		return false
	}
	if task.SourceTaskId == slots.first && vt.GetTransitionCount() == 2 {
		if c.secondDown != nil {
			c.blocked.CompareAndSwap(0, stream)
		}
		c.replay.Store(stream)
	}
	if task.SourceTaskId == slots.last && vt.GetTransitionCount() == 3 && c.replay.Load() == stream {
		c.heartbeats.Store(stream)
	}
	return task.SourceTaskId == c.terminal.Load() && vt.GetTransitionCount() == 4 && c.heartbeats.Load() == stream
}

func (c *coldDisplaced) restart(ctx context.Context, receiver *restoreCluster, run uuid.UUID, rows string, checkDown func() error, second bool) error {
	slots := c.original.Load()
	cell := "active"
	if c.sourceDown != nil {
		cell = "standby"
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || len(receiver.peers) != 2 || receiver.name != cell || slots == nil || slots.run != run.String() || c.syncs.Load() != 1 || rows == "" {
		return fmt.Errorf("invalid displaced repair boundary slots=%v syncs=%d", slots, c.syncs.Load())
	}
	impl := "go"
	if os.Getenv("RESTORE_RUST_PEERS") == "receiver-reverse" || (c.sourceDown != nil && os.Getenv("RESTORE_RUST_PEERS") == "receiver") {
		impl = "rust"
	}
	disconnected, label := c.disconnected, "history-displaced-cold"
	if second {
		disconnected, label = c.secondDown, "history-displaced-return"
		if impl == "go" {
			impl = "rust"
		} else {
			impl = "go"
		}
	}
	old := receiver.peers[0]
	if _, err := verifiedExecutable(old.Process.Pid, impl); err != nil {
		return err
	}
	if err := old.Process.Kill(); err != nil {
		return err
	}
	receiver.peers[0] = nil
	if err := old.Wait(); err == nil || old.ProcessState == nil || old.ProcessState.Success() {
		return fmt.Errorf("displaced receiver did not crash")
	}
	if c.sourceDown != nil {
		close(c.sourceDown)
		label = "history-source-restarted"
	}
	select {
	case <-disconnected:
	case <-time.After(10 * time.Second):
		return fmt.Errorf("blocked replication stream remained open")
	}
	if got, err := standaloneRows(ctx, "global_active", run); err != nil || got != rows {
		return fmt.Errorf("repair changed while receiver down: %v", err)
	}
	if err := checkDown(); err != nil {
		return err
	}
	replacement, binary := impl, old.Path
	if os.Getenv("DISPLACED_SWAP") == "true" {
		replacement, binary = "rust", os.Getenv("RUST_SERVER")
		if impl == "rust" {
			replacement, binary = "go", os.Getenv("GO_SERVER")
		}
	}
	next, err := receiver.launch(ctx, binary, label, "history")
	if err != nil {
		return err
	}
	receiver.peers[0] = next
	if _, err := verifiedExecutable(next.Process.Pid, replacement); err != nil || next.Process.Pid == old.Process.Pid {
		return fmt.Errorf("invalid receiver replacement: %v", err)
	}
	fmt.Printf("displaced repair durable while down run=%s impl=%s->%s pid=%d->%d cell=%s\n", run, impl, replacement, old.Process.Pid, next.Process.Pid, cell)
	return nil
}

func (r *gapRelay) repeatedDisplaced(task *rep.ReplicationTask) bool {
	run := task.GetSyncVersionedTransitionTaskAttributes().GetRunId()
	if run == "" {
		run = task.GetVerifyVersionedTransitionTaskAttributes().GetRunId()
	}
	if run == "" || task.VersionedTransition == nil {
		return false
	}
	vt := task.VersionedTransition
	key := fmt.Sprintf("%s/%d/%d", run, task.SourceTaskId, vt.NamespaceFailoverVersion)
	prior, seen := r.seenDisplaced.LoadOrStore(key, vt.TransitionCount)
	if seen && prior == vt.TransitionCount {
		fmt.Printf("forwarding repeated outbound slot %s/%d\n", key, vt.TransitionCount)
		return true
	}
	// A cold sender can regenerate the first round's old slots from its
	// latest snapshot. Require the original termination before classifying
	// that snapshot as replay. The relay still forwards it to the peer.
	a := task.GetSyncVersionedTransitionTaskAttributes()
	if vt.NamespaceFailoverVersion != 1 || vt.TransitionCount != 4 || !strings.HasPrefix(a.GetWorkflowId(), "split-runs-1-") {
		return false
	}
	art := a.GetVersionedTransitionArtifact()
	snap := art.GetSyncWorkflowStateSnapshotAttributes()
	nodes := art.GetSyncWorkflowStateMutationAttributes().GetStateMutation().GetUpdatedChasmNodes()
	if snap != nil {
		nodes = snap.GetState().GetChasmNodes()
	}
	outcome := nodes["Outcome"]
	if outcome.GetData() == nil || !proto.Equal(outcome.GetMetadata().GetLastUpdateVersionedTransition(), vt) {
		return false
	}
	if !seen {
		r.seenDisplaced.Store(run, proto.Clone(outcome))
		return false
	}
	original, ok := r.seenDisplaced.Load(run)
	if !ok || snap == nil || !proto.Equal(original.(*pb.ChasmNode).GetData(), outcome.Data) {
		return false
	}
	fmt.Printf("forwarding regenerated outbound slot %s/%d at verified termination 4\n", key, prior)
	return true
}

// A restarted source must establish its own base before any verification.
func (c *coldDisplaced) sourceReplay(stream int64, task *rep.ReplicationTask) (bool, error) {
	slots := c.original.Load()
	if slots == nil || stream == slots.stream {
		return false, nil
	}
	a := task.GetSyncVersionedTransitionTaskAttributes()
	verify := task.GetVerifyVersionedTransitionTaskAttributes()
	if a.GetRunId() != slots.run && verify.GetRunId() != slots.run {
		return false, nil
	}
	// Check the wire format of the replacement, even when the persisted
	// queue was written by the other implementation.
	startedRust := os.Getenv("RESTORE_RUST_PEERS") == "receiver"
	if startedRust != (os.Getenv("DISPLACED_SWAP") == "true") {
		ok, err := c.regenerated(stream, task)
		if ok && err == nil {
			c.coldBase.Store(stream)
		}
		return ok, err
	}
	id := task.SourceTaskId
	vt := task.GetVersionedTransition()
	if verify != nil {
		if c.coldBase.Load() != stream || (id != slots.first && id != slots.last && id != c.terminal.Load()) {
			return true, fmt.Errorf("verification without cold base or unknown slot %d", id)
		}
		if !c.replayed(stream, task) && id == c.terminal.Load() {
			return true, fmt.Errorf("incomplete source replay at %d", id)
		}
		return true, nil
	}
	art := a.GetVersionedTransitionArtifact()
	mutation := art.GetSyncWorkflowStateMutationAttributes()
	base := mutation.GetExclusiveStartVersionedTransition()
	nodes := art.GetSyncWorkflowStateSnapshotAttributes().GetState().GetChasmNodes()
	if mutation != nil {
		if base == nil || base.NamespaceFailoverVersion != 2 || base.TransitionCount != 0 || id >= slots.first {
			return true, fmt.Errorf("stale source base %v task=%d", base, id)
		}
		nodes = mutation.GetStateMutation().GetUpdatedChasmNodes()
	}
	if id > slots.first || vt.GetNamespaceFailoverVersion() != 2 || !proto.Equal(nodes["LastHeartbeat"], c.beat.Load()) || !proto.Equal(nodes["Outcome"], c.outcome.Load()) {
		return true, fmt.Errorf("invalid cold Go artifact task=%d transition=%v", id, vt)
	}
	fmt.Printf("displaced cold Go base stream=%d task=%d transition=%v base=%v\n", stream, id, vt, base)
	c.coldBase.Store(stream)
	if id == slots.first {
		c.replay.Store(stream)
	}
	return true, nil
}
