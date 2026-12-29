package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	history "go.temporal.io/api/history/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	rep "go.temporal.io/server/api/replication/v1"
	"google.golang.org/protobuf/proto"
)

// This relay forwards every source batch unchanged. Only the ACK covering
// the old owner's signal flush is suppressed on the first connection.
type bufferedReplay struct {
	mu              sync.Mutex
	run             string
	first           *rep.ReplicationTask
	stream, retry   int32
	held, forwarded int64
	sourceRange     int64
	pending         string
	restarting      bool
	lag             bool
	failure         error
}

// Sample for more than two default Go cleanup intervals with jitter.
// A retained row at the bound is a censored observation, not a deletion.
func (r *bufferedReplay) observeCleanup(ctx context.Context, a *restoreCluster, launch, durable time.Time) error {
	r.mu.Lock()
	id, expected := r.first.GetSourceTaskId(), r.pending
	r.mu.Unlock()
	if id <= 0 || expected == "" || durable.IsZero() {
		return fmt.Errorf("missing pre-kill task or durable checkpoint")
	}
	db := &workerCluster{restoreCluster: a}
	query := fmt.Sprintf("SELECT encode(data,'hex') FROM replication_tasks WHERE shard_id=1 AND task_id=%d", id)
	var last time.Duration
	for {
		row, err := db.sql(ctx, query)
		if err != nil {
			return err
		}
		elapsed := time.Since(durable)
		if row == "" {
			fmt.Printf("buffered cleanup removed task=%d last_present_ms=%d absent_ms=%d launch_to_ack_ms=%d\n", id, last.Milliseconds(), elapsed.Milliseconds(), durable.Sub(launch).Milliseconds())
			return nil
		}
		if row != expected {
			return fmt.Errorf("replication task %d changed during cleanup observation", id)
		}
		last = elapsed
		if elapsed >= 150*time.Second {
			fmt.Printf("buffered cleanup retained task=%d last_present_ms=%d launch_to_ack_ms=%d\n", id, last.Milliseconds(), durable.Sub(launch).Milliseconds())
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// The reader checkpoint can lag even if the task row has disappeared.
// Check the source row through shutdown and the new lease after replay.
func (r *bufferedReplay) senderState(ctx context.Context, a *restoreCluster, after bool) error {
	r.mu.Lock()
	id := r.first.GetSourceTaskId()
	r.mu.Unlock()
	if id <= 0 {
		return fmt.Errorf("missing buffered task ID")
	}
	db := &workerCluster{restoreCluster: a}
	row, err := db.sql(ctx, fmt.Sprintf(`SELECT s.range_id,coalesce(encode(t.data,'hex'),'absent')
		FROM shards s LEFT JOIN replication_tasks t ON t.shard_id=s.shard_id AND t.task_id=%d WHERE s.shard_id=1`, id))
	if err != nil {
		return err
	}
	var epoch int64
	var task string
	if _, err := fmt.Sscan(strings.ReplaceAll(row, "|", " "), &epoch, &task); err != nil || epoch <= 0 {
		return fmt.Errorf("invalid source lease: %v", err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if after {
		if r.sourceRange == 0 || epoch <= r.sourceRange {
			return fmt.Errorf("sender did not reacquire shard: %d -> %d", r.sourceRange, epoch)
		}
	} else {
		if task == "absent" || (r.pending != "" && task != r.pending) {
			return fmt.Errorf("missing or changed pending task %d", id)
		}
		r.pending = task
		if r.sourceRange == 0 {
			r.sourceRange = epoch
		}
	}
	fmt.Printf("buffered sender after=%t range=%d task=%d present=%t\n", after, epoch, id, task != "absent")
	return nil
}

func (r *bufferedReplay) observe(stream int32, task *rep.ReplicationTask) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	a := task.GetHistoryTaskAttributes()
	if r.run == "" || a.GetRunId() != r.run {
		return nil
	}
	blob := a.Events
	if blob == nil && len(a.EventsBatches) == 1 {
		blob = a.EventsBatches[0]
	}
	var batch history.History
	if proto.Unmarshal(blob.GetData(), &batch) != nil || len(batch.Events) == 0 {
		r.failure = fmt.Errorf("invalid buffered source task %d", task.SourceTaskId)
		return r.failure
	}
	if batch.Events[0].EventId < 4 {
		if r.restarting {
			fmt.Printf("buffered prefix replay run=%s stream=%d task=%d events=%d..%d version=%d\n", r.run, stream, task.SourceTaskId, batch.Events[0].EventId, batch.Events[len(batch.Events)-1].EventId, batch.Events[0].Version)
		}
		return nil
	}
	if len(batch.Events) != 4 || batch.Events[0].EventId != 4 || batch.Events[0].Version != 1 ||
		batch.Events[1].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "buffer-one" ||
		batch.Events[2].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "buffer-two" ||
		batch.Events[3].GetWorkflowTaskScheduledEventAttributes() == nil || task.SourceTaskId <= 0 {
		r.failure = fmt.Errorf("unexpected buffered source batch %v", &batch)
		return r.failure
	}
	if r.first == nil {
		r.first = proto.Clone(task).(*rep.ReplicationTask)
		r.stream = stream
	} else if stream <= r.stream || r.retry != 0 || r.first.SourceTaskId != task.SourceTaskId ||
		!proto.Equal(r.first.GetHistoryTaskAttributes(), a) {
		r.failure = fmt.Errorf("unexpected replay stream=%d task=%d original=%d", stream, task.SourceTaskId, r.first.SourceTaskId)
		return r.failure
	} else if r.lag && !r.restarting {
		// Keep withholding through natural reconnects. Only a later stream
		// after confirmed sender exit can satisfy the restart assertion.
		r.stream = stream
		fmt.Printf("buffered pre-kill reconnect stream=%d task=%d\n", stream, task.SourceTaskId)
	} else if !r.restarting {
		r.failure = fmt.Errorf("unexpected pre-restart replay stream=%d", stream)
		return r.failure
	} else {
		r.retry = stream
	}
	fmt.Printf("buffered source run=%s stream=%d task=%d events=4..7 sha256=%x\n", r.run, stream, task.SourceTaskId, sha256.Sum256(blob.Data))
	return nil
}

func (r *bufferedReplay) withhold(stream int32, ack int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.first == nil || ack <= r.first.SourceTaskId {
		return false
	}
	if stream == r.stream || (r.lag && (!r.restarting || stream < r.stream)) {
		r.held = ack
		return true
	}
	if stream != r.retry {
		r.failure = fmt.Errorf("ack %d on stream %d before exact retry", ack, stream)
		return true
	}
	r.forwarded = ack
	return false
}

func (r *bufferedReplay) checkpoint(ctx context.Context, a *restoreCluster, after bool) error {
	db := &workerCluster{restoreCluster: a}
	row, err := db.sql(ctx, "SELECT encode(data,'hex') FROM shards WHERE shard_id=1")
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(row)
	var shard pb.ShardInfo
	if err != nil || proto.Unmarshal(data, &shard) != nil {
		return fmt.Errorf("bad source shard")
	}
	scopes := shard.QueueStates[3].GetReaderStates()[2<<32|1].GetScopes()
	if len(scopes) != 1 {
		return fmt.Errorf("missing source reader")
	}
	cursor := scopes[0].GetRange().GetInclusiveMin().GetTaskId()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failure != nil {
		return r.failure
	}
	if r.first == nil || r.held <= r.first.SourceTaskId || cursor <= 0 {
		return fmt.Errorf("missing withheld ACK or reader, held=%d cursor=%d", r.held, cursor)
	}
	id := r.first.SourceTaskId
	if after {
		if r.retry <= r.stream || r.forwarded <= id || cursor <= id {
			return fmt.Errorf("waiting for replay stream=%d ack=%d cursor=%d task=%d", r.retry, r.forwarded, cursor, id)
		}
	} else if cursor > id || r.retry != 0 || r.forwarded != 0 {
		return fmt.Errorf("source advanced before restart task=%d cursor=%d", id, cursor)
	}
	fmt.Printf("buffered checkpoint after=%t stream=%d retry=%d task=%d held=%d forwarded=%d persisted=%d\n", after, r.stream, r.retry, id, r.held, r.forwarded, cursor)
	return nil
}

// Compare both branches including physical row identities and transaction
// IDs, so a replacement write with the same public history cannot pass.
func bufferedSnapshot(ctx context.Context, a, b *restoreCluster, key string) (string, error) {
	var snapshot strings.Builder
	for _, cell := range []*restoreCluster{a, b} {
		db := &workerCluster{restoreCluster: cell}
		rows, err := db.sql(ctx, "SELECT branch_id,node_id,txn_id,xmin,ctid,encode(data,'hex') FROM history_node WHERE tree_id="+key+" ORDER BY branch_id,node_id,txn_id")
		if err != nil || rows == "" {
			return "", fmt.Errorf("missing persisted history on %s: %v", cell.name, err)
		}
		fmt.Fprintf(&snapshot, "%s\n%s\n", cell.name, rows)
	}
	return snapshot.String(), nil
}
