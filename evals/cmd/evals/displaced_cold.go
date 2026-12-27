package main

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	rep "go.temporal.io/server/api/replication/v1"
)

type displacedSlots struct {
	stream, first, last int64
	run                 string
}

type coldDisplaced struct {
	original     atomic.Pointer[displacedSlots]
	disconnected chan struct{}
	syncs        atomic.Int64
	replay       atomic.Int64
	heartbeats   atomic.Int64
	terminal     atomic.Int64
	covered      atomic.Int64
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
		c.replay.Store(stream)
	}
	if task.SourceTaskId == slots.last && vt.GetTransitionCount() == 3 && c.replay.Load() == stream {
		c.heartbeats.Store(stream)
	}
	return task.SourceTaskId == c.terminal.Load() && vt.GetTransitionCount() == 4 && c.heartbeats.Load() == stream
}

func (c *coldDisplaced) restart(ctx context.Context, receiver *restoreCluster, run uuid.UUID, rows string, checkDown func() error) error {
	slots := c.original.Load()
	if os.Getenv("GITHUB_ACTIONS") != "true" || len(receiver.peers) != 2 || receiver.name != "active" || slots == nil || slots.run != run.String() || c.syncs.Load() != 1 || rows == "" {
		return fmt.Errorf("invalid displaced repair boundary slots=%v syncs=%d", slots, c.syncs.Load())
	}
	impl := "go"
	if os.Getenv("RESTORE_RUST_PEERS") == "receiver-reverse" {
		impl = "rust"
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
	select {
	case <-c.disconnected:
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
	next, err := receiver.launch(ctx, binary, "history-displaced-cold", "history")
	if err != nil {
		return err
	}
	receiver.peers[0] = next
	if _, err := verifiedExecutable(next.Process.Pid, replacement); err != nil || next.Process.Pid == old.Process.Pid {
		return fmt.Errorf("invalid receiver replacement: %v", err)
	}
	fmt.Printf("displaced repair durable while down run=%s impl=%s->%s pid=%d->%d\n", run, impl, replacement, old.Process.Pid, next.Process.Pid)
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
	key := fmt.Sprintf("%s/%d/%d/%d", run, task.SourceTaskId, task.VersionedTransition.NamespaceFailoverVersion, task.VersionedTransition.TransitionCount)
	_, seen := r.seenDisplaced.LoadOrStore(key, struct{}{})
	if seen {
		fmt.Printf("forwarding repeated outbound slot %s\n", key)
	}
	return seen
}
