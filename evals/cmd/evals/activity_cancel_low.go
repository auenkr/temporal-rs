package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

	admin "go.temporal.io/server/api/adminservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"google.golang.org/protobuf/proto"
)

func mappedLow() bool {
	return os.Getenv("CANCEL_TIERED") != "" && os.Getenv("CANCEL_MAPPING") != ""
}

type cancelLow struct {
	high      atomic.Int64
	hsm       atomic.Int64
	hsmCount  atomic.Int32
	started   atomic.Bool
	task      atomic.Int64
	held      atomic.Bool
	restarted atomic.Bool
	resumed   atomic.Bool
	invalid   atomic.Bool
}

func (low *cancelLow) generate(ctx context.Context, owner, passive *restoreCluster, fixture *continuityFixture) error {
	if err := awaitRestore(ctx, "ordinary HIGH cancellation applied", func(call context.Context) error {
		return fixture.checkCanceledHistory(call, passive)
	}); err != nil {
		return err
	}
	run := fixture.inflight.execution
	low.started.Store(true)
	resp, err := admin.NewAdminServiceClient(owner.conn).GenerateLastHistoryReplicationTasks(ctx, &admin.GenerateLastHistoryReplicationTasksRequest{
		Namespace: fixture.name, Execution: run, TargetClusters: []string{passive.name},
	})
	if err != nil || resp.GetHistoryLength() != 13 {
		return fmt.Errorf("generate running migration: %v %v", resp, err)
	}
	rows, err := standbyHeartbeatSQL(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM replication_tasks WHERE shard_id=1 AND task_id >= %d AND position(convert_to('%s','UTF8') IN data)>0 ORDER BY task_id", low.high.Load(), run.RunId))
	if err != nil {
		return err
	}
	for _, raw := range strings.Fields(rows) {
		data, err := hex.DecodeString(raw)
		var info pb.ReplicationTaskInfo
		if err != nil || proto.Unmarshal(data, &info) != nil || info.RunId != run.RunId || info.WorkflowId != run.WorkflowId || info.NamespaceId != fixture.ns {
			return fmt.Errorf("invalid migration source identity")
		}
		fmt.Printf("natural source task=%d type=%v priority=%v targets=%v events=%d..%d\n", info.TaskId, info.TaskType, info.Priority, info.TargetClusters, info.FirstEventId, info.NextEventId)
		if info.TaskId == low.high.Load() {
			if info.Priority != enums.TASK_PRIORITY_UNSPECIFIED && info.Priority != enums.TASK_PRIORITY_HIGH {
				return fmt.Errorf("unexpected ordinary priority %v", info.Priority)
			}
			continue
		}
		if info.Priority != enums.TASK_PRIORITY_LOW || len(info.TargetClusters) != 1 || info.TargetClusters[0] != passive.name {
			return fmt.Errorf("unexpected migration priority or target: %v", &info)
		}
		switch info.TaskType {
		case enums.TASK_TYPE_REPLICATION_HISTORY:
			if info.FirstEventId != 11 || info.NextEventId != 14 || !low.task.CompareAndSwap(0, info.TaskId) {
				return fmt.Errorf("unexpected migration history: %v", &info)
			}
		case enums.TASK_TYPE_REPLICATION_SYNC_HSM:
			if !low.hsm.CompareAndSwap(0, info.TaskId) {
				return fmt.Errorf("duplicate HSM task")
			}
		default:
			return fmt.Errorf("unexpected migration type %v", info.TaskType)
		}
	}
	if low.task.Load() <= low.high.Load() || low.hsm.Load() <= low.task.Load() {
		return fmt.Errorf("missing ordered history and HSM migration tasks")
	}
	return nil
}

func (low *cancelLow) withhold(batch *replication.WorkflowReplicationMessages) bool {
	if low.high.Load() == 0 {
		return false
	}
	for _, task := range batch.GetReplicationTasks() {
		if task.SourceTaskId == low.high.Load() {
			if batch.Priority != enums.TASK_PRIORITY_HIGH || task.Priority != enums.TASK_PRIORITY_HIGH || low.restarted.Load() {
				low.invalid.Store(true)
			}
			continue
		}
		if task.SourceTaskId < low.high.Load() {
			continue
		}
		if batch.Priority != enums.TASK_PRIORITY_LOW || task.Priority != enums.TASK_PRIORITY_LOW || task.GetRawTaskInfo().GetPriority() != enums.TASK_PRIORITY_LOW {
			low.invalid.Store(true)
		}
		if task.GetSyncHsmAttributes() != nil {
			if low.restarted.Load() && task.SourceTaskId == low.hsm.Load() {
				low.hsmCount.Add(1)
			}
			continue
		}
		if task.GetHistoryTaskAttributes() == nil {
			low.invalid.Store(true)
		}
		if low.restarted.Load() {
			low.resumed.Store(true)
		} else {
			low.held.Store(true)
		}
	}
	return low.started.Load() && !low.restarted.Load() && batch.GetPriority() == enums.TASK_PRIORITY_LOW && batch.GetExclusiveHighWatermark() > low.high.Load()+1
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
	if err := low.generate(ctx, owner, passive, fixture); err != nil {
		return err
	}
	id := low.task.Load()
	var split [3]int64
	var epoch int64
	if err := awaitRestoreFor(ctx, 45*time.Second, "high advanced while low payload withheld", func(call context.Context) error {
		var err error
		epoch, split, err = reverseLanes(call)
		if err != nil || !low.held.Load() || low.invalid.Load() || split[1] <= low.hsm.Load() || split[2] > id {
			return fmt.Errorf("waiting for split %v task=%d held=%t invalid=%t: %v", split, id, low.held.Load(), low.invalid.Load(), err)
		}
		h, err := fullLocalHistory(call, passive.workflow, fixture.name, fixture.inflight.execution)
		if err != nil || len(h.GetEvents()) != 13 {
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
		if err != nil || current <= epoch || ids[1] < split[1] || ids[2] < split[2] || !low.resumed.Load() || low.invalid.Load() {
			return fmt.Errorf("resume %d:%v expected after %d:%v resumed=%t invalid=%t: %v", current, ids, epoch, split, low.resumed.Load(), low.invalid.Load(), err)
		}
		fmt.Printf("low task=%d restart=%d->%d positions=%v\n", id, epoch, current, ids)
		return fixture.checkCanceledHistory(call, owner)
	})
}
