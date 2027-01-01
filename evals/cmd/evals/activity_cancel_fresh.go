package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	enums "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func partialLow() bool {
	return swapLow() && os.Getenv("CANCEL_PARTIAL") == "true"
}

func bufferedLow() bool {
	return partialLow() && os.Getenv("CANCEL_BUFFERED") == "true"
}

type freshMigration struct {
	highFloor int64
	sentHigh  atomic.Int64
	shutdown  atomic.Int64
	history   atomic.Pointer[replication.ReplicationTask]
	hsm       atomic.Pointer[replication.ReplicationTask]
	processed atomic.Int64
	replays   atomic.Int32
}

func (fresh *freshMigration) observe(low *cancelLow, batch *replication.WorkflowReplicationMessages, task *replication.ReplicationTask) bool {
	if batch.Priority != enums.TASK_PRIORITY_LOW || task.Priority != enums.TASK_PRIORITY_LOW || task.GetRawTaskInfo().GetPriority() != enums.TASK_PRIORITY_LOW {
		return false
	}
	returned := low.returned.Load()
	if returned && partialLow() && !fresh.replayHistory() {
		prior := fresh.hsm.Load()
		if prior == nil || task.SourceTaskId != prior.SourceTaskId || !proto.Equal(task.GetSyncHsmAttributes(), prior.GetSyncHsmAttributes()) || !fresh.replays.CompareAndSwap(0, 1) {
			return false
		}
		fmt.Printf("sender replay #%d fresh LOW SyncHSM task=%d\n", low.replaySeq.Add(1), task.SourceTaskId)
		return true
	}
	if returned && (os.Getenv("CANCEL_REMAINING") != "low" || low.hsmCount.Load() != 1) {
		return false
	}
	if attrs := task.GetHistoryTaskAttributes(); attrs != nil {
		if !returned {
			return proto.Equal(attrs, low.firstHigh.Load()) && fresh.history.CompareAndSwap(nil, task)
		}
		prior := fresh.history.Load()
		return prior != nil && task.SourceTaskId == prior.SourceTaskId && proto.Equal(attrs, prior.GetHistoryTaskAttributes()) && fresh.replays.CompareAndSwap(0, 1)
	}
	if !proto.Equal(task.GetSyncHsmAttributes(), low.firstHSM.Load()) || fresh.history.Load() == nil {
		return false
	}
	if !returned {
		return fresh.hsm.CompareAndSwap(nil, task)
	}
	prior := fresh.hsm.Load()
	if prior == nil || task.SourceTaskId != prior.SourceTaskId || !fresh.replays.CompareAndSwap(1, 2) {
		return false
	}
	if bufferedLow() {
		fmt.Printf("sender replay #%d fresh LOW SyncHSM task=%d\n", low.replaySeq.Add(1), task.SourceTaskId)
	}
	return true
}

func (fresh *freshMigration) replayHistory() bool {
	return bufferedLow() && fresh.shutdown.Load() <= fresh.history.Load().GetSourceTaskId()
}

func senderHigh(ctx context.Context, client historyservice.HistoryServiceClient) (int64, error) {
	status, err := client.GetReplicationStatus(ctx, &historyservice.GetReplicationStatusRequest{RemoteClusters: []string{"active"}})
	if err != nil {
		return 0, err
	}
	for _, shard := range status.Shards {
		if shard.ShardId == 1 && shard.RemoteClusters["active"] != nil {
			return shard.RemoteClusters["active"].AckedTaskId + 1, nil
		}
	}
	return 0, fmt.Errorf("missing sender shard 1 active ACK status")
}

func (low *cancelLow) startMigration(ctx context.Context, fixture *continuityFixture, owner, passive *restoreCluster, held, advanced int, generation int64, middle *[3]int64) error {
	fresh := &freshMigration{}
	var client historyservice.HistoryServiceClient
	if bufferedLow() && os.Getenv("CANCEL_PROCESSED") == "true" {
		conn, err := grpc.NewClient("127.0.0.1:8234", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		client = historyservice.NewHistoryServiceClient(conn)
		fresh.highFloor = middle[advanced]
		before, err := senderHigh(ctx, client)
		if err != nil || before > fresh.highFloor {
			return fmt.Errorf("unexpected initial sender HIGH=%d checkpoint=%v: %v", before, *middle, err)
		}
		fmt.Printf("sender initial HIGH minimum=%d gate=%d\n", before, fresh.highFloor)
	}
	low.migration.Store(fresh)
	var source cancelLow
	if err := source.generateTasks(ctx, owner, passive, fixture, middle[advanced]); err != nil {
		return err
	}
	if client != nil && (source.task.Load() < fresh.highFloor || source.hsm.Load() != source.task.Load()+1) {
		return fmt.Errorf("cannot isolate partial ACK for tasks %d,%d", source.task.Load(), source.hsm.Load())
	}
	return awaitRestoreFor(ctx, 45*time.Second, "fresh LOW migration processed before return", func(call context.Context) error {
		if client != nil {
			high, err := senderHigh(call, client)
			if err != nil || high <= source.hsm.Load() || high > fresh.sentHigh.Load() {
				return fmt.Errorf("sender HIGH minimum=%d sent=%d partial LOW=%d: %v", high, fresh.sentHigh.Load(), source.hsm.Load(), err)
			}
			fmt.Printf("sender processed HIGH minimum=%d with partial LOW=%d\n", high, source.hsm.Load())
		}
		current, ids, err := reverseLanes(call)
		boundary := middle[held]
		if partialLow() {
			boundary = source.hsm.Load()
		}
		ready := ids[held] == boundary && ids[advanced] > source.hsm.Load()
		if bufferedLow() {
			ready = fresh.sentHigh.Load() > boundary && low.forwarded.Load() == boundary &&
				ids[held] >= middle[held] && ids[held] <= boundary && ids[advanced] >= middle[advanced]
		}
		if err != nil || current != generation || !ready ||
			fresh.processed.Load() <= source.hsm.Load() || fresh.history.Load().GetSourceTaskId() != source.task.Load() ||
			fresh.hsm.Load().GetSourceTaskId() != source.hsm.Load() || low.invalid.Load() {
			return fmt.Errorf("fresh LOW history=%d HSM=%d receiver=%d positions=%v invalid=%t: %v", source.task.Load(), source.hsm.Load(), fresh.processed.Load(), ids, low.invalid.Load(), err)
		}
		after, err := fixture.callbackTree(call, passive)
		if err != nil || !proto.Equal(after, low.passive) {
			return fmt.Errorf("passive callback changed during fresh migration: %v", err)
		}
		if err := fixture.checkCanceledHistory(call, passive); err != nil {
			return err
		}
		fmt.Printf("fresh LOW history=%d HSM=%d receiver=%d checkpoint %v -> %v sent HIGH=%d LOW=%d\n", source.task.Load(), source.hsm.Load(), fresh.processed.Load(), *middle, ids, fresh.sentHigh.Load(), low.forwarded.Load())
		*middle = ids
		return nil
	})
}

func (low *cancelLow) waitForCutover(ctx context.Context, budget time.Duration, generation int64, middle *[3]int64) (bool, error) {
	wait, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	started := time.Now()
	fresh := low.migration.Load()
	boundary := fresh.hsm.Load().SourceTaskId
	for {
		current, ids, err := reverseLanes(wait)
		if err != nil || current != generation || ids[1] < middle[1] || ids[2] < middle[2] || ids[2] > boundary ||
			low.forwarded.Load() != boundary || low.invalid.Load() || low.replaySeq.Load() != 2 {
			return false, fmt.Errorf("unsafe cutover checkpoint %d:%v -> %d:%v target=%d: %v", generation, *middle, current, ids, boundary, err)
		}
		*middle = ids
		if ids[2] == boundary && ids[1] > boundary && wait.Err() == nil {
			fmt.Printf("planned cutover ready epoch=%d checkpoint=%v elapsed=%v\n", current, ids, time.Since(started))
			return true, nil
		}
		select {
		case <-wait.Done():
			fmt.Printf("planned cutover blocked epoch=%d checkpoint=%v target=%d budget=%v\n", current, ids, boundary, budget)
			return false, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

type freshSenderWork struct {
	workflow string
	task     atomic.Int64
	first    atomic.Pointer[replication.HistoryTaskAttributes]
	run      *common.WorkflowExecution
	history  *history.History
	request  string
	local    string
}

func (fresh *freshSenderWork) observe(batch *replication.WorkflowReplicationMessages, task *replication.ReplicationTask, returned, canceled bool) bool {
	if batch.Priority != enums.TASK_PRIORITY_HIGH || task.Priority != enums.TASK_PRIORITY_HIGH || !canceled {
		return false
	}
	attrs := task.GetHistoryTaskAttributes()
	if returned {
		return os.Getenv("CANCEL_REMAINING") == "high" && task.SourceTaskId == fresh.task.Load() && proto.Equal(attrs, fresh.first.Load())
	}
	return fresh.first.CompareAndSwap(nil, attrs) && fresh.task.CompareAndSwap(0, task.SourceTaskId)
}

func (fresh *freshSenderWork) check(ctx context.Context, namespace string, owner, passive *restoreCluster) error {
	key := uuid.MustParse(fresh.run.RunId)
	for _, cell := range []*restoreCluster{owner, passive} {
		got, err := fullLocalHistory(ctx, cell.workflow, namespace, fresh.run)
		if err != nil || !proto.Equal(got, fresh.history) {
			return fmt.Errorf("fresh history mismatch on %s: %v", cell.name, err)
		}
		db := &workerCluster{restoreCluster: cell}
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(e.state,'hex') FROM executions e
JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.shard_id=1 AND e.run_id=decode('%x','hex') AND e.next_event_id=3 AND c.status=1`, key[:]))
		data, decode := hex.DecodeString(row)
		var state pb.WorkflowExecutionState
		if err != nil || decode != nil || proto.Unmarshal(data, &state) != nil || state.RunId != fresh.run.RunId {
			return fmt.Errorf("fresh current run missing on %s: %v", cell.name, err)
		}
		id := state.CreateRequestId
		ptr := state.RequestIds[id]
		if id == "" || len(state.RequestIds) != 1 || ptr.GetEventId() != 1 || ptr.GetEventType() != api.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
			return fmt.Errorf("bad fresh request on %s: %v", cell.name, &state)
		}
		if cell == passive && fresh.local == "" {
			fresh.local = id
		}
		if (cell == owner && id != fresh.request) || (cell == passive && id != fresh.local) {
			return fmt.Errorf("fresh request ID changed on %s", cell.name)
		}
	}
	return nil
}

func (low *cancelLow) startFresh(ctx context.Context, fixture *continuityFixture, owner, passive *restoreCluster, held, advanced int, generation int64, middle *[3]int64) error {
	req := smokeStartRequest(fixture.name)
	req.WorkflowId = shardOnePrefixed(fixture.ns, "fresh-swap-")
	fresh := &freshSenderWork{workflow: req.WorkflowId, request: req.RequestId}
	low.fresh.Store(fresh)
	start, err := owner.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return fmt.Errorf("fresh start: %w", err)
	}
	fresh.run = &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: start.RunId}
	fresh.history, err = fullLocalHistory(ctx, owner.workflow, fixture.name, fresh.run)
	if err != nil || len(fresh.history.GetEvents()) != 2 || fresh.history.Events[0].GetWorkflowExecutionStartedEventAttributes().GetTaskQueue().GetName() != req.TaskQueue.Name || fresh.history.Events[1].GetWorkflowTaskScheduledEventAttributes() == nil {
		return fmt.Errorf("invalid fresh start history: %v", err)
	}
	return awaitRestoreFor(ctx, 45*time.Second, "fresh workflow processed before return", func(call context.Context) error {
		current, ids, err := reverseLanes(call)
		task := fresh.task.Load()
		attrs := fresh.first.Load()
		if err != nil || current != generation || ids[held] != middle[held] || task < middle[advanced] || ids[advanced] <= task ||
			attrs.GetRunId() != fresh.run.RunId || attrs.GetNamespaceId() != fixture.ns || low.invalid.Load() {
			return fmt.Errorf("fresh task=%d initial=%v now=%v invalid=%t: %v", task, *middle, ids, low.invalid.Load(), err)
		}
		if err := fresh.check(call, fixture.name, owner, passive); err != nil {
			return err
		}
		fmt.Printf("fresh HIGH task=%d selective checkpoint %v -> %v\n", task, *middle, ids)
		*middle = ids
		return nil
	})
}
