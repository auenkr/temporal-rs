package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

var errMissingQueue = errors.New("missing persisted replication queue")
var errMissingReader = errors.New("missing persisted reverse reader")

func reverseReaderNext(ctx context.Context) (int64, error) {
	raw, err := standbyHeartbeatSQL(ctx, "SELECT encode(data,'hex') FROM shards WHERE shard_id=1")
	if err != nil {
		return 0, err
	}
	data, err := hex.DecodeString(raw)
	var shard pb.ShardInfo
	if err != nil || proto.Unmarshal(data, &shard) != nil {
		return 0, fmt.Errorf("invalid persisted reverse shard")
	}
	queue := shard.QueueStates[3]
	if queue == nil {
		return 0, errMissingQueue
	}
	reader := queue.GetReaderStates()[1<<32|1]
	if reader == nil {
		return 0, errMissingReader
	}
	return durableNext(reader)
}

func (f *continuityFixture) reverseTask(ctx context.Context, first int64) (int64, error) {
	run := f.runs[0]
	end := first + 1
	if f.inflight != nil && first == 6 {
		run, end = f.inflight.execution, 9
	}
	return f.reverseHistoryTask(ctx, run, first, end)
}

func (f *continuityFixture) reverseHistoryTask(ctx context.Context, run *common.WorkflowExecution, first, end int64) (int64, error) {
	id, err := uuid.Parse(run.RunId)
	if err != nil {
		return 0, err
	}
	rows, err := standbyHeartbeatSQL(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM replication_tasks WHERE shard_id=1 AND position(convert_to('%s','UTF8') IN data)>0", id))
	if err != nil {
		return 0, err
	}
	var found int64
	for _, raw := range strings.Fields(rows) {
		data, err := hex.DecodeString(raw)
		var task pb.ReplicationTaskInfo
		if err != nil || proto.Unmarshal(data, &task) != nil {
			return 0, fmt.Errorf("invalid reverse task")
		}
		if task.FirstEventId == first {
			if found != 0 || task.Version != 2 || task.NextEventId != end || task.NamespaceId != f.ns || task.WorkflowId != run.WorkflowId || task.RunId != run.RunId {
				return 0, fmt.Errorf("unexpected reverse task event=%d", first)
			}
			found = task.TaskId
		}
	}
	if found <= 0 {
		return 0, fmt.Errorf("missing reverse task for event %d", first)
	}
	return found, nil
}

func (f *continuityFixture) restartReverse(ctx context.Context, old, owner *restoreCluster) error {
	if len(old.peers) != 2 || len(owner.peers) != 2 {
		return fmt.Errorf("expected isolated History peers")
	}
	first, err := f.reverseTask(ctx, 7)
	if err != nil {
		return err
	}
	if f.loss != nil && f.inflight == nil {
		if err := f.loss.interrupt(ctx, old, first); err != nil {
			return err
		}
	}
	var baseline int64
	if err := awaitRestore(ctx, "durable reverse baseline", func(call context.Context) error {
		next, err := reverseReaderNext(call)
		if err != nil || next <= first {
			return fmt.Errorf("reverse next=%d first=%d: %v", next, first, err)
		}
		baseline = next
		return nil
	}); err != nil {
		return err
	}
	if f.loss != nil && f.inflight == nil {
		if err := f.loss.verify(ctx, old, baseline); err != nil {
			return err
		}
	}
	id, err := uuid.Parse(f.runs[0].RunId)
	if err != nil {
		return err
	}
	db := &workerCluster{restoreCluster: old}
	nodes := func() (string, error) {
		return db.sql(ctx, fmt.Sprintf("SELECT string_agg(node_id::text || ':' || xmin::text,',' ORDER BY node_id) FROM history_node WHERE tree_id=decode('%x','hex')", id[:]))
	}
	prefix, err := nodes()
	if err != nil || len(strings.Split(prefix, ",")) != 6 {
		return fmt.Errorf("reverse prefix %q: %v", prefix, err)
	}
	receiver, sender := old.peers[0], owner.peers[0]
	if err := killUpdateReceiver(receiver); err != nil {
		return err
	}
	old.peers[0] = nil
	if err := f.writeSignals(ctx, owner, 6, 7); err != nil {
		return err
	}
	middle, err := f.reverseTask(ctx, 8)
	if err != nil {
		return err
	}
	last, err := f.reverseTask(ctx, 9)
	if err != nil || middle < baseline || last <= middle {
		return fmt.Errorf("reverse task order baseline=%d pending=%d,%d: %v", baseline, middle, last, err)
	}
	if err := killUpdateReceiver(sender); err != nil {
		return err
	}
	owner.peers[0] = nil
	for _, cell := range []*restoreCluster{owner, old} {
		prior := sender
		if cell == old {
			prior = receiver
		}
		fresh, err := cell.launch(ctx, prior.Path, "reverse-restart", "history")
		if err != nil {
			return err
		}
		cell.peers[0] = fresh
		if fresh.Process.Pid == prior.Process.Pid {
			return fmt.Errorf("unchanged %s History PID", cell.name)
		}
		fmt.Printf("reverse restart %s pid=%d->%d\n", cell.name, prior.Process.Pid, fresh.Process.Pid)
		if cell == owner {
			if err := awaitRestore(ctx, "reverse sender restart", func(call context.Context) error {
				h, err := fullLocalHistory(call, owner.workflow, f.name, f.runs[0])
				if err != nil || len(h.GetEvents()) != 9 {
					return fmt.Errorf("reverse source events=%d: %v", len(h.GetEvents()), err)
				}
				return nil
			}); err != nil {
				return err
			}
			next, err := reverseReaderNext(ctx)
			if err != nil || next < baseline || next > middle {
				return fmt.Errorf("offline reverse next=%d baseline=%d middle=%d: %v", next, baseline, middle, err)
			}
		}
	}
	if err := awaitRestore(ctx, "durable reverse recovery", func(call context.Context) error {
		next, err := reverseReaderNext(call)
		if err != nil || next <= last {
			return fmt.Errorf("reverse next=%d last=%d: %v", next, last, err)
		}
		fmt.Printf("reverse checkpoint recovered first=%d baseline=%d pending=%d,%d next=%d\n", first, baseline, middle, last, next)
		return nil
	}); err != nil {
		return err
	}
	got, err := nodes()
	if err != nil || !strings.HasPrefix(got, prefix+",8:") || len(strings.Split(got, ",")) != 8 || !strings.Contains(got, ",9:") {
		return fmt.Errorf("reverse nodes %q -> %q: %v", prefix, got, err)
	}
	// A durable checkpoint can precede Frontend reconnecting to restarted History.
	if err := awaitRestore(ctx, "former owner History readable", func(call context.Context) error {
		_, err := fullLocalHistory(call, old.workflow, f.name, f.runs[0])
		return err
	}); err != nil {
		return err
	}
	return f.rejectFormerOwner(ctx, old, owner, f.runs[0])
}
