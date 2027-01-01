package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	admin "go.temporal.io/server/api/adminservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"google.golang.org/protobuf/proto"
)

func mappedLow() bool {
	return os.Getenv("CANCEL_TIERED") != "" && os.Getenv("CANCEL_MAPPING") != ""
}

func swapLow() bool {
	return mappedLow() && os.Getenv("CANCEL_SWAP") == "true"
}

func unackedHSM() bool {
	return swapLow() && os.Getenv("CANCEL_UNACKED") == "true"
}

func unackedHigh() bool {
	return swapLow() && os.Getenv("CANCEL_HIGH_UNACKED") == "true"
}

func (fixture *continuityFixture) callbackTree(ctx context.Context, cell *restoreCluster) (*pb.StateMachineNode, error) {
	id := uuid.MustParse(fixture.inflight.execution.RunId)
	db := &workerCluster{restoreCluster: cell}
	raw, err := db.sql(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM executions WHERE run_id=decode('%x','hex')", id[:]))
	data, decode := hex.DecodeString(raw)
	var info pb.WorkflowExecutionInfo
	if err != nil || decode != nil || proto.Unmarshal(data, &info) != nil || len(info.SubStateMachinesByType) != 1 {
		return nil, fmt.Errorf("%s missing callback HSM: %v", cell.name, err)
	}
	group := info.SubStateMachinesByType["callbacks.Callback"]
	node := group.GetMachinesById()["1-1-0"]
	var callback pb.CallbackInfo
	if len(group.GetMachinesById()) != 1 || proto.Unmarshal(node.GetData(), &callback) != nil || callback.RequestId == "" ||
		callback.State != enums.CALLBACK_STATE_STANDBY || callback.Attempt != 0 || callback.GetCallback().GetNexus().GetUrl() != optionCallbacks(31)[0].GetNexus().Url {
		return nil, fmt.Errorf("wrong callback data on %s", cell.name)
	}
	return &pb.StateMachineNode{Children: info.SubStateMachinesByType}, nil
}

type cancelLow struct {
	migration atomic.Pointer[freshMigration]
	fresh     atomic.Pointer[freshSenderWork]
	returned  atomic.Bool
	priorLow  atomic.Pointer[replication.ReplicationState]
	middleAck atomic.Bool
	priorHigh atomic.Pointer[replication.ReplicationState]
	firstHigh atomic.Pointer[replication.HistoryTaskAttributes]
	forwarded atomic.Int64
	highAck   atomic.Int64
	lowAck    atomic.Int64
	replaySeq atomic.Int32
	firstHSM  atomic.Pointer[replication.SyncHSMAttributes]
	passive   *pb.StateMachineNode
	tree      atomic.Pointer[pb.StateMachineNode]
	blocked   atomic.Int64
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
	if swapLow() {
		tree, err := fixture.callbackTree(ctx, owner)
		if err != nil {
			return err
		}
		before, err := fixture.callbackTree(ctx, passive)
		if err != nil {
			return err
		}
		low.passive = before
		source := tree.Children["callbacks.Callback"].MachinesById["1-1-0"]
		local := proto.Clone(before).(*pb.StateMachineNode)
		target := local.Children["callbacks.Callback"].MachinesById["1-1-0"]
		var left, right pb.CallbackInfo
		if proto.Unmarshal(source.Data, &left) != nil || proto.Unmarshal(target.Data, &right) != nil {
			return fmt.Errorf("invalid callback payload")
		}
		right.RequestId = left.RequestId
		target.Data = source.Data
		if !proto.Equal(&left, &right) || !proto.Equal(tree, local) {
			return fmt.Errorf("pre-migration HSM mismatch: %v %v", tree, before)
		}
		source.TransitionCount = 1
		low.tree.Store(tree)
	}
	low.started.Store(true)
	return low.generateTasks(ctx, owner, passive, fixture, low.high.Load())
}

func (low *cancelLow) generateTasks(ctx context.Context, owner, passive *restoreCluster, fixture *continuityFixture, first int64) error {
	run := fixture.inflight.execution
	resp, err := admin.NewAdminServiceClient(owner.conn).GenerateLastHistoryReplicationTasks(ctx, &admin.GenerateLastHistoryReplicationTasksRequest{
		Namespace: fixture.name, Execution: run, TargetClusters: []string{passive.name},
	})
	if err != nil || resp.GetHistoryLength() != 13 {
		return fmt.Errorf("generate running migration: %v %v", resp, err)
	}
	rows, err := standbyHeartbeatSQL(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM replication_tasks WHERE shard_id=1 AND task_id >= %d AND position(convert_to('%s','UTF8') IN data)>0 ORDER BY task_id", first, run.RunId))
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

func (low *cancelLow) holding(lane string) bool {
	return !low.returned.Load() && (!low.restarted.Load() || os.Getenv("CANCEL_REMAINING") == lane)
}

func (low *cancelLow) holdHighAck(state *replication.SyncReplicationState) bool {
	high := state.GetHighPriorityState()
	if high == nil || !low.holding("high") {
		return false
	}
	task := low.high.Load()
	if task == 0 || (!low.restarted.Load() && high.InclusiveLowWatermark <= task) {
		low.priorHigh.Store(high)
		return false
	}
	prior := low.priorHigh.Load()
	if prior == nil || prior.InclusiveLowWatermark <= 0 || prior.InclusiveLowWatermark > task || low.firstHigh.Load() == nil {
		low.invalid.Store(true)
		return true
	}
	if low.highAck.CompareAndSwap(0, high.InclusiveLowWatermark) {
		fmt.Printf("processed HIGH=%d receiver HIGH=%d held at %d LOW=%d\n", task, high.InclusiveLowWatermark, prior.InclusiveLowWatermark, state.GetLowPriorityState().GetInclusiveLowWatermark())
	}
	if low.restarted.Load() && low.resumed.Load() && high.InclusiveLowWatermark > task {
		low.middleAck.Store(true)
	}
	high.InclusiveLowWatermark = prior.InclusiveLowWatermark
	high.InclusiveLowWatermarkTime = prior.InclusiveLowWatermarkTime
	if state.InclusiveLowWatermark > high.InclusiveLowWatermark {
		state.InclusiveLowWatermark = high.InclusiveLowWatermark
		state.InclusiveLowWatermarkTime = high.InclusiveLowWatermarkTime
	}
	return false
}

func (low *cancelLow) holdAck(state *replication.SyncReplicationState, previous *replication.ReplicationState) bool {
	boundary := low.blocked.Load()
	next := state.GetLowPriorityState().GetInclusiveLowWatermark()
	if fresh := low.migration.Load(); fresh != nil {
		fresh.processed.Store(next)
		if partialLow() && !low.returned.Load() && fresh.history.Load() != nil {
			historyID := fresh.history.Load().SourceTaskId
			if next > historyID && (fresh.hsm.Load() == nil || next <= fresh.hsm.Load().SourceTaskId) {
				low.priorLow.Store(state.LowPriorityState)
				return false
			}
			if low.priorLow.Load().GetInclusiveLowWatermark() > historyID {
				boundary = low.priorLow.Load().InclusiveLowWatermark
			}
		}
	}
	if boundary == 0 || next <= boundary || !low.holding("low") {
		return false
	}
	if low.restarted.Load() {
		previous = low.priorLow.Load()
		if low.hsmCount.Load() == 1 {
			low.middleAck.Store(true)
		}
	}
	if previous.GetInclusiveLowWatermark() != boundary || low.firstHSM.Load() == nil {
		low.invalid.Store(true)
		return true
	}
	if low.lowAck.CompareAndSwap(0, next) {
		low.priorLow.Store(previous)
		fmt.Printf("processed SyncHSM=%d receiver LOW=%d held at %d HIGH=%d\n", boundary, next, boundary, state.GetHighPriorityState().GetInclusiveLowWatermark())
	}
	state.LowPriorityState.InclusiveLowWatermark = boundary
	state.LowPriorityState.InclusiveLowWatermarkTime = previous.InclusiveLowWatermarkTime
	if state.InclusiveLowWatermark > boundary {
		state.InclusiveLowWatermark = boundary
		state.InclusiveLowWatermarkTime = previous.InclusiveLowWatermarkTime
	}
	return false
}

func (low *cancelLow) withhold(batch *replication.WorkflowReplicationMessages) bool {
	if low.high.Load() == 0 {
		return false
	}
	for index, task := range batch.GetReplicationTasks() {
		if fresh := low.migration.Load(); fresh != nil && task.SourceTaskId > low.hsm.Load() {
			if !fresh.observe(low, batch, task) {
				low.invalid.Store(true)
			}
			continue
		}
		if fresh := low.fresh.Load(); fresh != nil && task.GetHistoryTaskAttributes().GetWorkflowId() == fresh.workflow {
			if !fresh.observe(batch, task, low.returned.Load(), low.resumed.Load()) {
				low.invalid.Store(true)
			}
			continue
		}
		if task.SourceTaskId == low.high.Load() {
			if batch.Priority != enums.TASK_PRIORITY_HIGH || task.Priority != enums.TASK_PRIORITY_HIGH || (low.restarted.Load() && !unackedHigh()) {
				low.invalid.Store(true)
			}
			if unackedHigh() {
				history := task.GetHistoryTaskAttributes()
				if low.restarted.Load() {
					fmt.Printf("sender replay #%d HIGH History task=%d\n", low.replaySeq.Add(1), task.SourceTaskId)
					if !proto.Equal(history, low.firstHigh.Load()) || (low.returned.Load() && os.Getenv("CANCEL_REMAINING") != "high") || !low.resumed.CompareAndSwap(false, true) {
						low.invalid.Store(true)
					}
				} else if history == nil || !low.firstHigh.CompareAndSwap(nil, history) {
					low.invalid.Store(true)
				}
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
			if swapLow() {
				root := task.GetSyncHsmAttributes().GetStateMachineNode()
				if !proto.Equal(low.tree.Load(), &pb.StateMachineNode{Children: root.GetChildren()}) {
					low.invalid.Store(true)
				}
				if unackedHigh() && !unackedHSM() {
					if low.restarted.Load() || low.hsmCount.Add(1) != 1 {
						low.invalid.Store(true)
					}
					continue
				}
				if !low.restarted.Load() {
					low.blocked.Store(task.SourceTaskId)
					if unackedHSM() {
						if !low.firstHSM.CompareAndSwap(nil, task.GetSyncHsmAttributes()) {
							low.invalid.Store(true)
						}
						return false
					}
					batch.ReplicationTasks = batch.ReplicationTasks[:index]
					batch.ExclusiveHighWatermark = task.SourceTaskId
					return index == 0
				}
				if unackedHSM() && !proto.Equal(low.firstHSM.Load(), task.GetSyncHsmAttributes()) {
					low.invalid.Store(true)
				}
			}
			if low.restarted.Load() && task.SourceTaskId == low.hsm.Load() {
				if unackedHSM() {
					fmt.Printf("sender replay #%d LOW SyncHSM task=%d\n", low.replaySeq.Add(1), task.SourceTaskId)
				}
				if low.returned.Load() && os.Getenv("CANCEL_REMAINING") != "low" {
					low.invalid.Store(true)
				}
				low.hsmCount.Add(1)
			}
			continue
		}
		if task.GetHistoryTaskAttributes() == nil {
			low.invalid.Store(true)
		}
		if low.restarted.Load() {
			if swapLow() {
				low.invalid.Store(true)
			}
			low.resumed.Store(true)
		} else {
			low.held.Store(true)
		}
	}
	limit := low.high.Load() + 1
	if swapLow() {
		limit = low.blocked.Load()
		if limit == 0 {
			return false
		}
	}
	return low.started.Load() && !low.restarted.Load() && batch.GetPriority() == enums.TASK_PRIORITY_LOW && batch.GetExclusiveHighWatermark() > limit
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
	if err := awaitRestoreFor(ctx, 45*time.Second, "independent tiered checkpoint before replacement", func(call context.Context) error {
		var err error
		epoch, split, err = reverseLanes(call)
		highReady := split[1] > low.hsm.Load()
		if unackedHigh() {
			highReady = split[1] == low.priorHigh.Load().GetInclusiveLowWatermark() && split[1] <= low.high.Load() && low.highAck.Load() > low.high.Load()
		}
		lowReady := split[2] <= id
		if unackedHigh() && !unackedHSM() {
			lowReady = split[2] > low.hsm.Load() && low.hsmCount.Load() == 1
		} else if swapLow() {
			lowReady = split[2] == low.hsm.Load() && low.blocked.Load() == split[2] && (!unackedHSM() || low.lowAck.Load() > split[2])
		}
		if err != nil || !low.held.Load() || low.invalid.Load() || !highReady || !lowReady {
			return fmt.Errorf("waiting for split %v task=%d held=%t invalid=%t: %v", split, id, low.held.Load(), low.invalid.Load(), err)
		}
		if unackedHSM() || unackedHigh() {
			after, err := fixture.callbackTree(call, passive)
			if err != nil || !proto.Equal(after, low.passive) {
				return fmt.Errorf("passive callback changed before replacement: %v", err)
			}
			return fixture.checkCanceledHistory(call, passive)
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
	binary := prior.Path
	if swapLow() {
		from, to := os.Getenv("GO_SERVER"), os.Getenv("RUST_SERVER")
		if os.Getenv("RESTORE_RUST_PEERS") == "matching_both" {
			from, to = to, from
		}
		control := partialLow() && os.Getenv("CANCEL_GO_CONTROL") == "true"
		if control {
			from, to = os.Getenv("GO_SERVER"), os.Getenv("GO_SERVER")
		}
		if prior.Path != from || (!control && from == to) {
			return fmt.Errorf("unexpected sender %s for %s -> %s", prior.Path, from, to)
		}
		binary = to
		if err := stopRestoreServer(prior); err != nil {
			return err
		}
		current, ids, err := reverseLanes(ctx)
		if err != nil || current != epoch || ids[1] < split[1] || ids[2] != split[2] || (unackedHigh() && ids[1] != split[1]) {
			return fmt.Errorf("checkpoint changed at shutdown %d:%v -> %d:%v: %v", epoch, split, current, ids, err)
		}
		split = ids
		fmt.Printf("graceful sender %s -> %s split=%v\n", prior.Path, binary, split)
	} else if err := killUpdateReceiver(prior); err != nil {
		return err
	}
	owner.peers[index] = nil
	low.restarted.Store(true)
	peer, err := owner.launch(ctx, binary, "low-resume", "history")
	if err != nil {
		return err
	}
	owner.peers[index] = peer
	if swapLow() && os.Getenv("CANCEL_GO_CONTROL") != "true" {
		rust := peer
		if prior.Path == os.Getenv("RUST_SERVER") {
			rust = prior
		}
		fmt.Printf("%s Rust history pid=%d migration sender\n", owner.name, rust.Process.Pid)
	}
	remaining := os.Getenv("CANCEL_REMAINING")
	if remaining != "" && swapLow() {
		if remaining != "high" && remaining != "low" {
			return fmt.Errorf("unexpected remaining lane %q", remaining)
		}
		held, advanced := 1, 2
		if remaining == "low" {
			held, advanced = 2, 1
		}
		var middle [3]int64
		var generation int64
		if err := awaitRestoreFor(ctx, 45*time.Second, "one replay acknowledged", func(call context.Context) error {
			var err error
			generation, middle, err = reverseLanes(call)
			if err != nil || generation <= epoch || middle[held] != split[held] || middle[advanced] <= low.hsm.Load() ||
				!low.middleAck.Load() || !low.resumed.Load() || low.hsmCount.Load() != 1 || low.replaySeq.Load() != 2 || low.invalid.Load() {
				return fmt.Errorf("remaining=%s middle=%v generation=%d replay=%d invalid=%t: %v", remaining, middle, generation, low.replaySeq.Load(), low.invalid.Load(), err)
			}
			after, err := fixture.callbackTree(call, passive)
			if err != nil || !proto.Equal(after, low.passive) {
				return fmt.Errorf("passive callback changed after first replay: %v", err)
			}
			if err := fixture.checkCanceledHistory(call, owner); err != nil {
				return err
			}
			return fixture.checkCanceledHistory(call, passive)
		}); err != nil {
			return err
		}
		if os.Getenv("CANCEL_FRESH") == "true" {
			if err := low.startFresh(ctx, fixture, owner, passive, held, advanced, generation, &middle); err != nil {
				return err
			}
		}
		if os.Getenv("CANCEL_FRESH_LOW") == "true" {
			if err := low.startMigration(ctx, fixture, owner, passive, held, advanced, generation, &middle); err != nil {
				return err
			}
			if bufferedLow() && os.Getenv("CANCEL_PLANNED") == "true" {
				if ready, err := low.waitForCutover(ctx, time.Second, generation, &middle); err != nil || ready {
					return fmt.Errorf("expected blocked preflush cutover, ready=%t: %v", ready, err)
				}
				if ready, err := low.waitForCutover(ctx, 45*time.Second, generation, &middle); err != nil || !ready {
					return fmt.Errorf("planned cutover not ready at %v: %v", middle, err)
				}
				after, err := fixture.callbackTree(ctx, passive)
				if err != nil || !proto.Equal(after, low.passive) {
					return fmt.Errorf("passive callback changed before cutover: %v", err)
				}
				if err := fixture.checkCanceledHistory(ctx, passive); err != nil {
					return err
				}
			}
		}
		if err := stopRestoreServer(peer); err != nil {
			return err
		}
		owner.peers[index] = nil
		current, ids, err := reverseLanes(ctx)
		validLow := ids[held] == middle[held]
		if bufferedLow() {
			fresh := low.migration.Load()
			validLow = ids[held] >= middle[held] && ids[held] <= fresh.hsm.Load().SourceTaskId
			fresh.shutdown.Store(ids[held])
			fmt.Printf("graceful checkpoint before=%v after=%v replay original HSM=%t fresh History=%t fresh HSM=true\n", middle, ids, ids[2] <= low.hsm.Load(), fresh.replayHistory())
		}
		if err != nil || current != generation || !validLow || ids[advanced] < middle[advanced] || low.replaySeq.Load() != 2 {
			return fmt.Errorf("checkpoint changed at return %d:%v -> %d:%v: %v", generation, middle, current, ids, err)
		}
		epoch, split = current, ids
		if remaining == "high" {
			low.resumed.Store(false)
		} else if !partialLow() || ids[2] <= low.hsm.Load() {
			low.hsmCount.Store(0)
		}
		low.returned.Store(true)
		fmt.Printf("return sender=%s remaining=%s split=%v\n", prior.Path, remaining, split)
		owner.peers[index], err = owner.launch(ctx, prior.Path, "lane-return", "history")
		if err != nil {
			return err
		}
	}
	return awaitRestoreFor(ctx, 30*time.Second, "payload resumed from durable split", func(call context.Context) error {
		current, ids, err := reverseLanes(call)
		resumed := low.resumed.Load()
		if swapLow() {
			resumed = low.hsmCount.Load() == 1 && ids[2] > low.hsm.Load()
			if unackedHigh() {
				resumed = resumed && low.resumed.Load() && ids[1] > low.hsm.Load()
				if unackedHSM() {
					want := int32(2)
					if low.returned.Load() {
						want++
						if bufferedLow() && split[2] <= low.hsm.Load() {
							want++
						}
					}
					resumed = resumed && low.replaySeq.Load() == want
				}
			}
		}
		if err != nil || current <= epoch || ids[1] < split[1] || ids[2] < split[2] || !resumed || low.invalid.Load() {
			return fmt.Errorf("resume %d:%v expected after %d:%v resumed=%t invalid=%t: %v", current, ids, epoch, split, low.resumed.Load(), low.invalid.Load(), err)
		}
		fmt.Printf("low task=%d restart=%d->%d positions=%v\n", id, epoch, current, ids)
		return fixture.checkCanceledHistory(call, owner)
	})
}
