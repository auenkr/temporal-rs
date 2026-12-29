package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	rep "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Only standby uses this relay. Replica receives an independent direct stream.
type cleanupGate struct {
	cold                         *mappedColdProbe
	repair                       *repairProbe
	prefix, target, held, passed atomic.Int64
	released                     atomic.Bool
	wrong                        atomic.Bool
	fanin                        atomic.Int64
	disconnected, replayed       atomic.Int32
}

func liveMapped() bool {
	return unequalCleanup() && os.Getenv("LIVE_MAPPED") == "true"
}

func mappedActivity() bool {
	return liveMapped() && os.Getenv("MAPPED_ACTIVITY") == "true"
}

func (g *cleanupGate) route(task *rep.ReplicationTask, source, target string) {
	if mappedActivity() {
		g.activityRoute(task, source, target)
		return
	}
	a := task.GetHistoryTaskAttributes()
	if !strings.HasPrefix(a.GetWorkflowId(), "cleanup-") {
		return
	}
	hash := farm.Fingerprint32([]byte(a.NamespaceId + "_" + a.WorkflowId))
	if fmt.Sprint(hash%4+1) != source || fmt.Sprint(hash%8+1) != target {
		g.wrong.Store(true)
	}
	if strings.HasPrefix(a.WorkflowId, "cleanup-fanin-") {
		g.fanin.Store(task.SourceTaskId)
	}
	fmt.Printf("mapped delivery source=%s standby=%s task=%d workflow=%s\n", source, target, task.SourceTaskId, a.WorkflowId)
}

// Source shards 1 and 3 both feed replica shard 1. Check independent progress
// on 3 even while the other sender's reader for standby shard 5 is held.
func faninReady(ctx context.Context, db *workerCluster, id int64) error {
	row, err := db.sql(ctx, "SELECT encode(data,'hex') FROM shards WHERE shard_id=3")
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(row)
	var shard pb.ShardInfo
	if err != nil || proto.Unmarshal(data, &shard) != nil {
		return fmt.Errorf("invalid source shard 3")
	}
	for _, reader := range []int64{2<<32 | 3, 2<<32 | 7, 3<<32 | 1} {
		scopes := shard.QueueStates[3].GetReaderStates()[reader].GetScopes()
		if len(scopes) != 1 || scopes[0].GetRange().GetInclusiveMin().GetTaskId() <= id {
			return fmt.Errorf("shard 3 reader %d not beyond %d", reader, id)
		}
	}
	return nil
}

func (g *cleanupGate) observe(task *rep.ReplicationTask) {
	if mappedActivity() || mappedStandalone() {
		return // Only heartbeat-bearing SyncActivity tasks arm this gate.
	}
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

func unequalCleanup() bool {
	return os.Getenv("MULTI_PEER_CLEANUP") == "true" && os.Getenv("UNEQUAL_CLEANUP") == "true"
}

type cleanupSample struct {
	slow, fast, sibling, epoch int64
	prefix                     bool
	task                       string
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
	s.epoch = shard.RangeId
	readers := map[int64]*int64{2<<32 | 1: &s.slow, 3<<32 | 1: &s.fast}
	if unequalCleanup() {
		readers[2<<32|1] = &s.sibling
		readers[2<<32|5] = &s.slow
	}
	for peer, cursor := range readers {
		scopes := shard.QueueStates[3].GetReaderStates()[peer].GetScopes()
		if len(scopes) != 1 {
			return s, fmt.Errorf("missing reader %d", peer)
		}
		*cursor = scopes[0].GetRange().GetInclusiveMin().GetTaskId()
	}
	if !unequalCleanup() {
		s.sibling = s.fast
	}
	s.prefix, s.task = fields[1] == "t", fields[2]
	return s, nil
}

func multiPeerCleanup(ctx context.Context, a, b, c *restoreCluster, ns string, g *cleanupGate) error {
	binary := os.Getenv("GO_SERVER")
	takeover := unequalCleanup() && !liveMapped() && os.Getenv("RESTORE_RUST_PEERS") == "sender-rust"
	if !unequalCleanup() && os.Getenv("RESTORE_RUST_PEERS") == "sender-rust" {
		binary = os.Getenv("RUST_SERVER")
	}
	for _, cell := range []*restoreCluster{a, b, c} {
		want := os.Getenv("RUST_SERVER")
		if cell == a || unequalCleanup() {
			want = binary
		}
		if liveMapped() && os.Getenv("RESTORE_RUST_PEERS") != "go" && (cell == a) == (os.Getenv("RESTORE_RUST_PEERS") == "sender") {
			want = os.Getenv("RUST_SERVER")
		}
		if liveMapped() && os.Getenv("RESTORE_RUST_PEERS") == "sender-rust" {
			want = os.Getenv("RUST_SERVER")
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
		if err != nil || s.slow <= 0 || s.fast <= 0 || s.sibling <= 0 {
			return fmt.Errorf("readers not initialized: %v", err)
		}
		if liveMapped() {
			return faninReady(ctx, db, 0)
		}
		return nil
	}); err != nil {
		return err
	}
	if g.cold != nil {
		return g.cold.run(ctx, a, b, c, ns, d.NamespaceInfo.Id)
	}
	if mappedRepair() {
		return verifyMissingStandalone(ctx, a, b, c, ns, d.NamespaceInfo.Id, g)
	}
	var runs []*common.WorkflowExecution
	labels := []string{"prefix", "target"}
	if liveMapped() {
		labels = append(labels, "fanin")
	}
	for _, label := range labels {
		req := smokeStartRequest(ns)
		req.WorkflowId = shardOnePrefixed(d.NamespaceInfo.Id, "cleanup-"+label+"-")
		// Source shard 1 maps to standby shards 1 and 5. Hold only 5.
		dest := uint32(4)
		if liveMapped() {
			dest = map[string]uint32{"prefix": 0, "target": 4, "fanin": 6}[label]
		}
		for unequalCleanup() && farm.Fingerprint32([]byte(d.NamespaceInfo.Id+"_"+req.WorkflowId))%8 != dest {
			req.WorkflowId = "cleanup-" + label + "-" + uuid.NewString()
		}
		req.WorkflowExecutionTimeout = durationpb.New(10 * time.Minute)
		if mappedStandalone() {
			run, err := startMappedStandalone(ctx, req, a, b, c)
			if err != nil {
				return err
			}
			runs = append(runs, run)
		} else if mappedActivity() {
			probe, err := startFailoverActivity(ctx, a, ns, req)
			if err != nil {
				return err
			}
			runs = append(runs, probe.execution)
		} else {
			res, err := a.workflow.StartWorkflowExecution(ctx, req)
			if err != nil {
				return err
			}
			runs = append(runs, &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: res.RunId})
		}
		if label == "prefix" {
			if err := awaitRestore(ctx, "prefix acknowledged by both readers", func(ctx context.Context) error {
				id := g.prefix.Load()
				s, err := cleanupRead(ctx, db, id, 0)
				if err != nil || id <= 0 || s.fast <= id || s.sibling <= id || s.slow <= id || !s.prefix {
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
		events := 2
		if mappedActivity() {
			events = 5
		}
		for _, run := range runs {
			if mappedStandalone() {
				if err := checkMappedStandalone(local, ns, d.NamespaceInfo.Id, run, a, b, c); err != nil {
					return err
				}
				continue
			}
			h, err := fullLocalHistory(local, a.workflow, ns, run)
			if err != nil || len(h.GetEvents()) != events {
				return fmt.Errorf("source history %s: %v", run.RunId, err)
			}
			for _, peer := range []*restoreCluster{b, c} {
				got, err := fullLocalHistory(local, peer.workflow, ns, run)
				if err != nil || !proto.Equal(got, h) {
					return fmt.Errorf("history %s on %s: %v", run.RunId, peer.name, err)
				}
			}
			if mappedActivity() {
				if err := checkMappedHeartbeat(ctx, d.NamespaceInfo.Id, run, a, b, c); err != nil {
					return err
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
		if liveMapped() {
			if g.fanin.Load() <= 0 || g.wrong.Load() {
				return fmt.Errorf("missing or incorrect mapped task delivery")
			}
			if err := faninReady(ctx, db, g.fanin.Load()); err != nil {
				return err
			}
		}
		id := g.target.Load()
		s, err := cleanupRead(ctx, db, prefix, id)
		if err != nil || id <= prefix || g.held.Load() <= id || s.fast <= id || s.sibling <= id || s.slow <= prefix || s.slow > id || !s.prefix {
			return fmt.Errorf("prefix=%d target=%d held=%d fast=%d slow=%d prefixPresent=%t err=%v", prefix, id, g.held.Load(), s.fast, s.slow, s.prefix, err)
		}
		data, err := hex.DecodeString(s.task)
		var task pb.ReplicationTaskInfo
		if err != nil || proto.Unmarshal(data, &task) != nil || task.RunId != runs[1].RunId || task.WorkflowId != runs[1].WorkflowId {
			return fmt.Errorf("missing or unrelated target row %d", id)
		}
		if mappedActivity() && (task.TaskType != enums.TASK_TYPE_REPLICATION_SYNC_ACTIVITY || task.ScheduledEventId != 5) {
			return fmt.Errorf("target %d is not the scheduled activity sync", id)
		}
		if mappedStandalone() && (task.TaskType != enums.TASK_TYPE_REPLICATION_SYNC_VERSIONED_TRANSITION || task.ArchetypeId != standaloneType() || task.GetVersionedTransition().GetTransitionCount() != 2) {
			return fmt.Errorf("target %d is not the standalone heartbeat transition", id)
		}
		expected = s.task
		return nil
	}); err != nil {
		return err
	}
	id := g.target.Load()
	// Go owns the live unequal-shard streams. Require the new owner to
	// acquire the same database with the exact target still present.
	replace := func(binary, label string, prefixPresent, acknowledged bool) error {
		before, err := cleanupRead(ctx, db, prefix, id)
		if err != nil {
			return err
		}
		if err := stopRestoreServer(a.peers[0]); err != nil {
			return err
		}
		a.peers[0], err = a.launch(ctx, binary, label, "history")
		if err != nil {
			return err
		}
		return awaitRestore(ctx, label, func(ctx context.Context) error {
			if _, err := a.workflow.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: runs[1]}); err != nil {
				return err
			}
			s, err := cleanupRead(ctx, db, prefix, id)
			if err != nil || s.epoch <= before.epoch || s.task != expected || s.prefix != prefixPresent || (s.slow > id) != acknowledged || s.sibling <= id || s.fast <= id {
				return fmt.Errorf("handoff epoch=%d prefix=%t slow=%d sibling=%d fast=%d err=%v", s.epoch, s.prefix, s.slow, s.sibling, s.fast, err)
			}
			fmt.Printf("cleanup handoff binary=%s pid=%d epoch=%d slow=%d sibling=%d fast=%d prefix=%t target=%d\n", binary, a.peers[0].Process.Pid, s.epoch, s.slow, s.sibling, s.fast, s.prefix, id)
			return nil
		})
	}
	if takeover {
		if err := replace(os.Getenv("RUST_SERVER"), "rust-retain", true, false); err != nil {
			return err
		}
	}
	start := time.Now()
	var released, ack time.Time
	for {
		s, err := cleanupRead(ctx, db, prefix, id)
		if err != nil || s.fast <= id || s.sibling <= id || s.slow <= prefix || (s.task != expected && s.task != "absent") {
			return fmt.Errorf("invalid cleanup state fast=%d slow=%d: %v", s.fast, s.slow, err)
		}
		if released.IsZero() {
			if s.slow > id || s.task == "absent" || g.passed.Load() != 0 {
				return fmt.Errorf("premature progress slow=%d target=%d", s.slow, id)
			}
			if !s.prefix && time.Since(start) >= 72*time.Second {
				if mappedStandalone() && (g.disconnected.Load() <= 0 || g.replayed.Load() <= g.disconnected.Load()) {
					return fmt.Errorf("no mapped standalone replay after disconnect")
				}
				if liveMapped() {
					if err := faninReady(ctx, db, g.fanin.Load()); err != nil {
						return err
					}
					fmt.Printf("mapped fanin durable source=3 task=%d standby=3,7 replica=1\n", g.fanin.Load())
				}
				if unequalCleanup() {
					fmt.Printf("cleanup mapped 4-to-8 shard1=%d shard5=%d 4-to-2 shard1=%d\n", s.sibling, s.slow, s.fast)
				}
				fmt.Printf("cleanup retained prefix=%d removed=true target=%d fast=%d slow=%d held=%d elapsed=%s\n", prefix, id, s.fast, s.slow, g.held.Load(), time.Since(start))
				if takeover {
					if err := replace(os.Getenv("GO_SERVER"), "go-resume", false, false); err != nil {
						return err
					}
				}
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
				if takeover {
					if err := replace(os.Getenv("RUST_SERVER"), "rust-remove", false, true); err != nil {
						return err
					}
				}
			}
			if s.task == "absent" {
				if g.wrong.Load() {
					return fmt.Errorf("wrong mapped delivery")
				}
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
