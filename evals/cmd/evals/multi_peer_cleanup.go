package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	rep "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Only standby uses this relay. Replica receives an independent direct stream.
type cleanupGate struct {
	prefix, target, held, passed atomic.Int64
	released                     atomic.Bool
}

func (g *cleanupGate) observe(task *rep.ReplicationTask) {
	id := task.GetHistoryTaskAttributes().GetWorkflowId()
	switch {
	case strings.HasPrefix(id, "cleanup-prefix-"):
		g.prefix.CompareAndSwap(0, task.SourceTaskId)
	case strings.HasPrefix(id, "cleanup-target-"):
		g.target.CompareAndSwap(0, task.SourceTaskId)
	}
}

func (g *cleanupGate) hold(ack int64) bool {
	if id := g.target.Load(); id > 0 && ack > id {
		if !g.released.Load() {
			g.held.Store(ack)
			return true
		}
		g.passed.Store(ack)
	}
	return false
}

type cleanupSample struct {
	slow, fast int64
	prefix     bool
	task       string
}

func cleanupRead(ctx context.Context, db *workerCluster, prefix, target int64) (cleanupSample, error) {
	var s cleanupSample
	row, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(s.data,'hex'),
		EXISTS(SELECT 1 FROM replication_tasks WHERE shard_id=1 AND task_id=%d),
		coalesce(encode(t.data,'hex'),'absent') FROM shards s
		LEFT JOIN replication_tasks t ON t.shard_id=s.shard_id AND t.task_id=%d WHERE s.shard_id=1`, prefix, target))
	fields := strings.Split(row, "|")
	if err != nil || len(fields) != 3 || (fields[1] != "t" && fields[1] != "f") {
		return s, fmt.Errorf("invalid cleanup sample: %v", err)
	}
	data, err := hex.DecodeString(fields[0])
	var shard pb.ShardInfo
	if err != nil || proto.Unmarshal(data, &shard) != nil {
		return s, fmt.Errorf("invalid shard checkpoint")
	}
	for peer, cursor := range map[int64]*int64{2: &s.slow, 3: &s.fast} {
		scopes := shard.QueueStates[3].GetReaderStates()[peer<<32|1].GetScopes()
		if len(scopes) != 1 {
			return s, fmt.Errorf("missing reader %d", peer)
		}
		*cursor = scopes[0].GetRange().GetInclusiveMin().GetTaskId()
	}
	s.prefix, s.task = fields[1] == "t", fields[2]
	return s, nil
}

func multiPeerCleanup(ctx context.Context, a, b, c *restoreCluster, ns string, g *cleanupGate) error {
	binary := os.Getenv("GO_SERVER")
	if os.Getenv("RESTORE_RUST_PEERS") == "sender-rust" {
		binary = os.Getenv("RUST_SERVER")
	}
	for _, cell := range []*restoreCluster{a, b, c} {
		want := os.Getenv("RUST_SERVER")
		if cell == a {
			want = binary
		}
		if len(cell.peers) != 2 || cell.peers[0].Path != want {
			return fmt.Errorf("unexpected History on %s", cell.name)
		}
		fmt.Printf("cleanup cluster=%s history=%s pid=%d\n", cell.name, want, cell.peers[0].Process.Pid)
	}
	d, err := a.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
	if err != nil || len(d.GetReplicationConfig().GetClusters()) != 3 {
		return fmt.Errorf("expected three namespace members: %v", err)
	}
	db := &workerCluster{restoreCluster: a}
	if err := awaitRestore(ctx, "both readers durable", func(ctx context.Context) error {
		s, err := cleanupRead(ctx, db, 0, 0)
		if err != nil || s.slow <= 0 || s.fast <= 0 {
			return fmt.Errorf("readers not initialized: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	var runs []*common.WorkflowExecution
	for _, label := range []string{"prefix", "target"} {
		req := smokeStartRequest(ns)
		req.WorkflowId = shardOnePrefixed(d.NamespaceInfo.Id, "cleanup-"+label+"-")
		req.WorkflowExecutionTimeout = durationpb.New(10 * time.Minute)
		res, err := a.workflow.StartWorkflowExecution(ctx, req)
		if err != nil {
			return err
		}
		runs = append(runs, &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: res.RunId})
		if label == "prefix" {
			if err := awaitRestore(ctx, "prefix acknowledged by both readers", func(ctx context.Context) error {
				id := g.prefix.Load()
				s, err := cleanupRead(ctx, db, id, 0)
				if err != nil || id <= 0 || s.fast <= id || s.slow <= id || !s.prefix {
					return fmt.Errorf("prefix=%d fast=%d slow=%d present=%t err=%v", id, s.fast, s.slow, s.prefix, err)
				}
				return nil
			}); err != nil {
				return err
			}
		}
	}
	check := func(ctx context.Context) error {
		local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
		for _, run := range runs {
			h, err := fullLocalHistory(local, a.workflow, ns, run)
			if err != nil || len(h.GetEvents()) != 2 {
				return fmt.Errorf("source history %s: %v", run.RunId, err)
			}
			for _, peer := range []*restoreCluster{b, c} {
				got, err := fullLocalHistory(local, peer.workflow, ns, run)
				if err != nil || !proto.Equal(got, h) {
					return fmt.Errorf("history %s on %s: %v", run.RunId, peer.name, err)
				}
			}
		}
		return nil
	}
	if err := awaitRestore(ctx, "both recipients applied both starts", check); err != nil {
		return err
	}
	var expected string
	prefix := g.prefix.Load()
	if err := awaitRestore(ctx, "one durable ACK and one held", func(ctx context.Context) error {
		id := g.target.Load()
		s, err := cleanupRead(ctx, db, prefix, id)
		if err != nil || id <= prefix || g.held.Load() <= id || s.fast <= id || s.slow <= prefix || s.slow > id || !s.prefix {
			return fmt.Errorf("prefix=%d target=%d held=%d fast=%d slow=%d prefixPresent=%t err=%v", prefix, id, g.held.Load(), s.fast, s.slow, s.prefix, err)
		}
		data, err := hex.DecodeString(s.task)
		var task pb.ReplicationTaskInfo
		if err != nil || proto.Unmarshal(data, &task) != nil || task.RunId != runs[1].RunId || task.WorkflowId != runs[1].WorkflowId {
			return fmt.Errorf("missing or unrelated target row %d", id)
		}
		expected = s.task
		return nil
	}); err != nil {
		return err
	}
	id := g.target.Load()
	start := time.Now()
	var released, ack time.Time
	for {
		s, err := cleanupRead(ctx, db, prefix, id)
		if err != nil || s.fast <= id || s.slow <= prefix || (s.task != expected && s.task != "absent") {
			return fmt.Errorf("invalid cleanup state fast=%d slow=%d: %v", s.fast, s.slow, err)
		}
		if released.IsZero() {
			if s.slow > id || s.task == "absent" || g.passed.Load() != 0 {
				return fmt.Errorf("premature progress slow=%d target=%d", s.slow, id)
			}
			if !s.prefix && time.Since(start) >= 72*time.Second {
				fmt.Printf("cleanup retained prefix=%d removed=true target=%d fast=%d slow=%d held=%d elapsed=%s\n", prefix, id, s.fast, s.slow, g.held.Load(), time.Since(start))
				released = time.Now()
				g.released.Store(true)
			} else if time.Since(start) > 150*time.Second {
				return fmt.Errorf("fully acknowledged prefix retained")
			}
		} else {
			if s.prefix {
				return fmt.Errorf("prefix returned")
			}
			if ack.IsZero() && s.slow > id && g.passed.Load() > id {
				ack = time.Now()
				fmt.Printf("cleanup both acknowledged target=%d slow=%d fast=%d present=%t\n", id, s.slow, s.fast, s.task != "absent")
			}
			if s.task == "absent" {
				if ack.IsZero() || s.slow <= id {
					return fmt.Errorf("target removed without both durable ACKs")
				}
				if err := check(ctx); err != nil {
					return err
				}
				fmt.Printf("cleanup verified target=%d removed after=%s histories=3\n", id, time.Since(ack))
				return nil
			}
			if time.Since(released) > 150*time.Second {
				return fmt.Errorf("target retained after release slow=%d fast=%d passed=%d", s.slow, s.fast, g.passed.Load())
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
