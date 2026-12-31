package main

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/google/uuid"
	rep "go.temporal.io/server/api/replication/v1"
	"google.golang.org/protobuf/proto"
)

// Only the promoted owner's stream to the former owner uses this probe.
type reverseLoss struct {
	mu             sync.Mutex
	run            string
	repeat         bool
	activity       bool
	second         int32
	secondLost     int64
	disconnect     chan struct{}
	first          *rep.ReplicationTask
	stream, replay int32
	lost, sent     int64
	rows           string
	failure        error
}

func (p *reverseLoss) observe(stream int32, task *rep.ReplicationTask) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if task.GetHistoryTaskAttributes().GetRunId() != p.run {
		return
	}
	if p.first == nil {
		p.first = proto.Clone(task).(*rep.ReplicationTask)
		p.stream = stream
		return
	}
	if task.SourceTaskId != p.first.SourceTaskId {
		return
	}
	if p.lost == 0 || stream <= p.stream || stream <= p.second || p.replay != 0 || task.Priority != p.first.Priority ||
		!proto.Equal(task.GetHistoryTaskAttributes(), p.first.GetHistoryTaskAttributes()) {
		p.failure = fmt.Errorf("unexpected reverse replay stream=%d first=%d replay=%d", stream, p.stream, p.replay)
		return
	}
	if p.repeat && p.second == 0 {
		p.second = stream
	} else {
		p.replay = stream
	}
}

func (p *reverseLoss) drop(stream int32, ack int64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.first == nil || ack <= p.first.SourceTaskId {
		return false
	}
	if stream == p.stream {
		p.lost = ack
		return true
	}
	if p.repeat && stream == p.second {
		p.secondLost = ack
		return true
	}
	if p.sent == 0 && stream == p.replay {
		p.sent = ack
	}
	return false
}

func (p *reverseLoss) snapshot(ctx context.Context, old *restoreCluster) (string, error) {
	id, err := uuid.Parse(p.run)
	if err != nil {
		return "", err
	}
	db := &workerCluster{restoreCluster: old}
	next, nodes := 8, []string{"1", "3", "4", "5", "6", "7"}
	if p.activity {
		next, nodes = 9, []string{"1", "3", "4", "6"}
	}
	rows, err := db.sql(ctx, fmt.Sprintf(`WITH k AS (SELECT decode('%x','hex') AS id)
SELECT (SELECT xmin FROM executions WHERE run_id=id AND next_event_id=%d),
 (SELECT xmin FROM current_executions WHERE run_id=id),
 (SELECT xmin FROM history_tree WHERE tree_id=id),
 (SELECT string_agg(node_id::text || ':' || xmin::text,',' ORDER BY node_id) FROM history_node WHERE tree_id=id)
FROM k`, id[:], next))
	fields := strings.Split(rows, "|")
	if err != nil || len(fields) != 4 || fields[0] == "" || fields[1] == "" || fields[2] == "" || len(strings.Split(fields[3], ",")) != len(nodes) {
		return "", fmt.Errorf("invalid reverse receiver rows %q: %v", rows, err)
	}
	for i, node := range strings.Split(fields[3], ",") {
		if !strings.HasPrefix(node, nodes[i]+":") {
			return "", fmt.Errorf("unexpected reverse node %q at %d", node, i)
		}
	}
	return rows, nil
}

func (p *reverseLoss) interrupt(ctx context.Context, old *restoreCluster, id int64) error {
	if err := awaitRestore(ctx, "reverse ACK withheld", func(context.Context) error {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.first.GetSourceTaskId() != id || p.lost <= id || p.failure != nil {
			return fmt.Errorf("reverse task=%d expected=%d held=%d: %v", p.first.GetSourceTaskId(), id, p.lost, p.failure)
		}
		return nil
	}); err != nil {
		return err
	}
	next, err := reverseReaderNext(ctx)
	if err != nil || next > id {
		return fmt.Errorf("checkpoint passed unacknowledged task next=%d task=%d: %v", next, id, err)
	}
	p.rows, err = p.snapshot(ctx, old)
	if err != nil {
		return err
	}
	fmt.Printf("reverse ACK lost persisted=%d task=%d rows=%s\n", next, id, p.rows)
	close(p.disconnect)
	return nil
}

func (p *reverseLoss) verify(ctx context.Context, old *restoreCluster, next int64) error {
	rows, err := p.snapshot(ctx, old)
	if err != nil || rows != p.rows {
		return fmt.Errorf("reverse replay rewrote rows %s -> %s: %v", p.rows, rows, err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.repeat {
		if p.secondLost <= p.first.SourceTaskId || p.second <= p.stream || p.replay <= p.second {
			return fmt.Errorf("expected two lost ACKs streams=%d,%d,%d second=%d", p.stream, p.second, p.replay, p.secondLost)
		}
		fmt.Printf("reverse repeated loss streams=%d,%d,%d dropped=%d,%d\n", p.stream, p.second, p.replay, p.lost, p.secondLost)
	}
	if p.failure != nil || p.replay <= p.stream || p.sent <= p.first.SourceTaskId {
		return fmt.Errorf("reverse streams=%d,%d lost=%d sent=%d: %v", p.stream, p.replay, p.lost, p.sent, p.failure)
	}
	fmt.Printf("reverse retransmission verified streams=%d,%d task=%d lost=%d sent=%d next=%d\n", p.stream, p.replay, p.first.SourceTaskId, p.lost, p.sent, next)
	return nil
}
