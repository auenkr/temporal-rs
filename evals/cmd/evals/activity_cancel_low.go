package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	enums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"google.golang.org/protobuf/proto"
)

func mappedLow() bool {
	return os.Getenv("CANCEL_TIERED") != "" && os.Getenv("CANCEL_MAPPING") != ""
}

type cancelLow struct {
	task      atomic.Int64
	held      atomic.Bool
	restarted atomic.Bool
	resumed   atomic.Bool
	invalid   atomic.Bool
}

func (low *cancelLow) prepare(ctx context.Context, task int64) error {
	raw, err := standbyHeartbeatSQL(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM replication_tasks WHERE shard_id=1 AND task_id=%d", task))
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(raw)
	var info pb.ReplicationTaskInfo
	if err != nil || proto.Unmarshal(data, &info) != nil || info.TaskId != task || info.FirstEventId != 11 || info.NextEventId != 14 {
		return fmt.Errorf("unexpected cancellation task %d", task)
	}
	info.Priority = enums.TASK_PRIORITY_LOW
	data, err = proto.Marshal(&info)
	if err != nil {
		return err
	}
	row, err := standbyHeartbeatSQL(ctx, fmt.Sprintf("UPDATE replication_tasks SET data=decode('%x','hex') WHERE shard_id=1 AND task_id=%d AND data=decode('%s','hex') RETURNING task_id", data, task, raw))
	if err != nil || row != fmt.Sprint(task) {
		return fmt.Errorf("cannot select low priority for stored task %d: %q %v", task, row, err)
	}
	low.task.Store(task)
	return nil
}

func (low *cancelLow) withhold(batch *replication.WorkflowReplicationMessages) bool {
	id := low.task.Load()
	if id == 0 {
		return false
	}
	for _, task := range batch.GetReplicationTasks() {
		if task.SourceTaskId != id {
			continue
		}
		if batch.Priority != enums.TASK_PRIORITY_LOW || task.Priority != enums.TASK_PRIORITY_LOW || task.GetRawTaskInfo().GetPriority() != enums.TASK_PRIORITY_LOW || task.GetHistoryTaskAttributes() == nil {
			low.invalid.Store(true)
		}
		if low.restarted.Load() {
			low.resumed.Store(true)
		} else {
			low.held.Store(true)
		}
	}
	return !low.restarted.Load() && batch.GetPriority() == enums.TASK_PRIORITY_LOW && batch.GetExclusiveHighWatermark() > id
}

func reverseLanes(ctx context.Context) (int64, [3]int64, error) {
	raw, err := standbyHeartbeatSQL(ctx, "SELECT encode(data,'hex') FROM shards WHERE shard_id=1")
	if err != nil {
		return 0, [3]int64{}, err
	}
	data, err := hex.DecodeString(raw)
	var shard pb.ShardInfo
	if err != nil || proto.Unmarshal(data, &shard) != nil {
		return 0, [3]int64{}, fmt.Errorf("invalid reverse shard")
	}
	ids, err := tieredPositions(shard.QueueStates[3].GetReaderStates()[1<<32|1].GetScopes())
	return shard.RangeId, ids, err
}

func (low *cancelLow) restart(ctx context.Context, owner, passive *restoreCluster, fixture *continuityFixture) error {
	id := low.task.Load()
	var split [3]int64
	var epoch int64
	if err := awaitRestoreFor(ctx, 45*time.Second, "high advanced while low payload withheld", func(call context.Context) error {
		var err error
		epoch, split, err = reverseLanes(call)
		if err != nil || !low.held.Load() || low.invalid.Load() || split[1] <= id || split[2] > id {
			return fmt.Errorf("waiting for split %v task=%d held=%t invalid=%t: %v", split, id, low.held.Load(), low.invalid.Load(), err)
		}
		h, err := fullLocalHistory(call, passive.workflow, fixture.name, fixture.inflight.execution)
		if err != nil || len(h.GetEvents()) != 10 {
			return fmt.Errorf("passive advanced despite held payload: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	index, prior := owner.standaloneHistory()
	if prior == nil {
		return fmt.Errorf("missing isolated low sender")
	}
	if err := killUpdateReceiver(prior); err != nil {
		return err
	}
	owner.peers[index] = nil
	low.restarted.Store(true)
	peer, err := owner.launch(ctx, prior.Path, "low-resume", "history")
	if err != nil {
		return err
	}
	owner.peers[index] = peer
	return awaitRestoreFor(ctx, 30*time.Second, "low payload resumed from durable split", func(call context.Context) error {
		current, ids, err := reverseLanes(call)
		if err != nil || current <= epoch || ids != split || !low.resumed.Load() || low.invalid.Load() {
			return fmt.Errorf("resume %d:%v expected after %d:%v resumed=%t invalid=%t: %v", current, ids, epoch, split, low.resumed.Load(), low.invalid.Load(), err)
		}
		fmt.Printf("low task=%d restart=%d->%d positions=%v\n", id, epoch, current, ids)
		return fixture.checkCanceledHistory(call, owner)
	})
}
