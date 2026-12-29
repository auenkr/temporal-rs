package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	rep "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"
)

func mappedRepair() bool {
	return mappedStandalone() && os.Getenv("MAPPED_REPAIR") == "true"
}

type repairProbe struct {
	source, receiver *restoreCluster
	initial          atomic.Pointer[rep.SyncVersionedTransitionTaskAttributes]
	nodes            atomic.Pointer[pb.WorkflowMutableState]
	sent             atomic.Bool
}

func (p *repairProbe) frame(g *cleanupGate, t *rep.ReplicationTask, source, target string, stream int32) error {
	s, v := t.GetSyncVersionedTransitionTaskAttributes(), t.GetVerifyVersionedTransitionTaskAttributes()
	if !strings.HasPrefix(s.GetWorkflowId(), "repair-") && !strings.HasPrefix(v.GetWorkflowId(), "repair-") {
		return nil
	}
	if source != "1" || target != "5" || stream <= 0 || t.SourceTaskId <= 0 || t.GetVersionedTransition().GetNamespaceFailoverVersion() != 1 {
		g.wrong.Store(true)
		return fmt.Errorf("misrouted repair task")
	}
	if g.released.Load() && t.GetVersionedTransition().GetTransitionCount() == 2 {
		if s.GetRunId() != p.initial.Load().GetRunId() || s.GetArchetypeId() != standaloneType() {
			g.wrong.Store(true)
		}
		g.fanin.Store(t.SourceTaskId)
		return nil
	}
	if t.GetVersionedTransition().GetTransitionCount() != 1 {
		g.wrong.Store(true)
		return fmt.Errorf("unexpected repair transition")
	}
	if s != nil && s.ArchetypeId == standaloneType() && s.VersionedTransitionArtifact != nil && p.initial.CompareAndSwap(nil, s) {
		g.target.Store(t.SourceTaskId)
		g.disconnected.Store(stream)
		fmt.Printf("repair withheld before delivery run=%s stream=%d task=%d\n", s.RunId, stream, t.SourceTaskId)
		return fmt.Errorf("fixture disconnected before initial SendMsg")
	}
	first := p.initial.Load()
	if first == nil || v == nil || v.ArchetypeId != standaloneType() || v.NamespaceId != first.NamespaceId || v.WorkflowId != first.WorkflowId || v.RunId != first.RunId || t.SourceTaskId != g.target.Load() || stream <= g.disconnected.Load() {
		g.wrong.Store(true)
		return fmt.Errorf("expected exact Verify after lost initial state")
	}
	g.replayed.Store(stream)
	fmt.Printf("repair Verify run=%s stream=%d task=%d\n", v.RunId, stream, t.SourceTaskId)
	return nil
}

func (p *repairProbe) snapshot(ctx context.Context, down grpc.ServerStream, g *cleanupGate) error {
	req := new(admin.SyncWorkflowStateRequest)
	if err := down.RecvMsg(req); err != nil {
		return err
	}
	first := p.initial.Load()
	if first == nil || g.replayed.Load() <= g.disconnected.Load() || req.NamespaceId != first.NamespaceId || req.GetExecution().GetRunId() != first.RunId || req.GetExecution().GetWorkflowId() != first.WorkflowId || req.TargetClusterId != 2 || req.ArchetypeId != standaloneType() || req.VersionedTransition != nil {
		g.wrong.Store(true)
		return fmt.Errorf("unexpected repair input: %v", req)
	}
	resp, err := admin.NewAdminServiceClient(p.source.conn).SyncWorkflowState(ctx, req)
	if err != nil {
		return err
	}
	state := resp.GetVersionedTransitionArtifact().GetSyncWorkflowStateSnapshotAttributes().GetState()
	if state.GetExecutionState().GetRunId() != first.RunId || state.GetChasmNodes()[""] == nil || state.GetChasmNodes()["LastAttempt"] == nil {
		g.wrong.Store(true)
		return fmt.Errorf("repair did not return an eager activity snapshot")
	}
	id := uuid.MustParse(first.RunId)
	key := fmt.Sprintf("decode('%x','hex')", id[:])
	rows, err := (&workerCluster{restoreCluster: p.receiver}).sql(ctx, fmt.Sprintf(`SELECT
		(SELECT count(*) FROM executions WHERE run_id=%[1]s),
		(SELECT count(*) FROM current_executions WHERE run_id=%[1]s),
		(SELECT count(*) FROM chasm_node_maps WHERE run_id=%[1]s)`, key))
	if err != nil || rows != "0|0|0" {
		g.wrong.Store(true)
		return fmt.Errorf("receiver already has state: %s %v", rows, err)
	}
	task := g.target.Load()
	s, err := cleanupRead(ctx, &workerCluster{restoreCluster: p.source}, 0, task)
	if err != nil || s.slow <= 0 || s.slow > task || s.task == "absent" || g.held.Load() != 0 || g.passed.Load() != 0 {
		g.wrong.Store(true)
		return fmt.Errorf("unsafe cursor while snapshot pending: cursor=%d task=%d err=%v", s.slow, task, err)
	}
	fmt.Printf("repair missing rows=%s target=2 base=nil task=%d cursor=%d snapshotNodes=%d\n", rows, task, s.slow, len(state.ChasmNodes))
	p.nodes.Store(state)
	p.sent.Store(true)
	return down.SendMsg(resp)
}

func verifyMissingStandalone(ctx context.Context, a, b, c *restoreCluster, name, ns string, g *cleanupGate) error {
	want := os.Getenv("GO_SERVER")
	if os.Getenv("RUST_VERIFY") == "true" {
		want = os.Getenv("RUST_SERVER")
	}
	if a.peers[0].Path != want || g.repair == nil {
		return fmt.Errorf("requires selected sender and isolated repair relay")
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	r := smokeStartRequest(name)
	id := "repair-" + uuid.NewString()
	for farm.Fingerprint32([]byte(ns+"_"+id))%8 != 4 {
		id = "repair-" + uuid.NewString()
	}
	start, err := a.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{
		Namespace: name, ActivityId: id, RequestId: r.RequestId, Identity: r.Identity,
		ActivityType: &common.ActivityType{Name: "repair"}, TaskQueue: r.TaskQueue,
		StartToCloseTimeout: durationpb.New(8 * time.Minute), RequestEagerExecution: true,
	})
	t := start.GetEagerActivityTask()
	if err != nil || t.GetActivityId() != id || t.GetActivityRunId() != start.GetRunId() || t.GetAttempt() != 1 || len(t.GetTaskToken()) == 0 {
		return fmt.Errorf("repair eager start: %v", err)
	}
	run := &common.WorkflowExecution{WorkflowId: id, RunId: start.RunId}
	key := uuid.MustParse(run.RunId)
	db := &workerCluster{restoreCluster: a}
	if err := awaitRestore(ctx, "repair committed before ACK release", func(ctx context.Context) error {
		task := g.target.Load()
		state := g.repair.nodes.Load()
		if task <= 0 || state == nil || g.wrong.Load() || g.held.Load() <= task || g.passed.Load() != 0 {
			return fmt.Errorf("waiting for snapshot task=%d held=%d wrong=%t", task, g.held.Load(), g.wrong.Load())
		}
		s, err := cleanupRead(ctx, db, 0, task)
		if err != nil || s.slow <= 0 || s.slow > task || s.sibling <= task || s.fast <= task || s.task == "absent" {
			return fmt.Errorf("repair cursors slow=%d sibling=%d fast=%d err=%v", s.slow, s.sibling, s.fast, err)
		}
		rows, err := (&workerCluster{restoreCluster: b}).sql(ctx, fmt.Sprintf("SELECT encode(chasm_path,'hex'),encode(metadata,'hex'),encode(data,'hex') FROM chasm_node_maps WHERE shard_id=5 AND run_id=decode('%x','hex')", key[:]))
		if err != nil {
			return err
		}
		for path, node := range state.ChasmNodes {
			if err := checkOutboundRow(rows, path, node); err != nil {
				return err
			}
		}
		desc, err := b.workflow.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: run.RunId})
		if err != nil || desc.GetInfo().GetRunId() != run.RunId || desc.GetInfo().GetAttempt() != 1 || desc.GetInfo().GetTotalHeartbeatCount() != 0 {
			return fmt.Errorf("repaired local describe: %v", err)
		}
		fmt.Printf("repair verified task=%d nodes=%d slow=%d sibling=%d fast=%d held=%d\n", task, len(state.ChasmNodes), s.slow, s.sibling, s.fast, g.held.Load())
		return nil
	}); err != nil {
		return err
	}
	g.released.Store(true)
	task := g.target.Load()
	if err := awaitRestore(ctx, "repair cursor durable", func(ctx context.Context) error {
		s, err := cleanupRead(ctx, db, 0, task)
		if err != nil || g.passed.Load() <= task || s.slow <= task || g.wrong.Load() {
			return fmt.Errorf("repair ACK %d cursor=%d err=%v", g.passed.Load(), s.slow, err)
		}
		fmt.Printf("repair advanced task=%d cursor=%d\n", task, s.slow)
		return nil
	}); err != nil {
		return err
	}
	if _, err := a.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{
		Namespace: name, TaskToken: t.TaskToken, Identity: r.Identity, Details: mappedBeat(run.RunId),
	}); err != nil {
		return err
	}
	return awaitRestoreFor(ctx, 150*time.Second, "repair follow-up and cleanup verified", func(ctx context.Context) error {
		s, err := cleanupRead(ctx, db, 0, task)
		next := g.fanin.Load()
		if err != nil || g.wrong.Load() || next <= task || s.slow <= next || s.fast <= next || s.sibling <= next || s.task != "absent" {
			return fmt.Errorf("post-repair task=%d slow=%d fast=%d sibling=%d retained=%t err=%v", next, s.slow, s.fast, s.sibling, s.task != "absent", err)
		}
		if err := checkMappedStandalone(ctx, name, ns, run, a, b, c); err != nil {
			return err
		}
		fmt.Printf("repair cleaned task=%d heartbeat=%d cursor=%d\n", task, next, s.slow)
		return nil
	})
}
