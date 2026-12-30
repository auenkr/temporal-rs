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
	admin "go.temporal.io/server/api/adminservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	rep "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Transitions 1 and 4 are controls. Lose 2 before delivery on a warm
// sender, then deliver 3, lose it on a warm stream or stop History.
type mappedColdProbe struct {
	source, receiver *restoreCluster
	offline          chan struct{}
	deltaBytes       atomic.Int64
	lostVerify       atomic.Int32
	verifyAgain      atomic.Bool
	failedRepair     atomic.Pointer[cleanupSample]
	outageStart      atomic.Pointer[time.Time]
	failures         atomic.Int32
	verifyStream     atomic.Int32
	agedStream       atomic.Int32
	rollFailures     atomic.Int32
	rollCount        atomic.Int32
	firstRetry       atomic.Pointer[time.Time]
	resetCount       atomic.Int32
	pendingWatermark atomic.Bool
	lastCursor       atomic.Int64
	exhausted        atomic.Pointer[time.Time]
	rawVerify        atomic.Pointer[pb.ReplicationTaskInfo]
	tasks            [5]atomic.Int64
	streams          [5]atomic.Int32
	held             [5]atomic.Int64
	released         atomic.Int64
	initial          atomic.Pointer[rep.SyncVersionedTransitionTaskAttributes]
	verify           atomic.Bool
	repaired         atomic.Bool
	restarted        atomic.Bool
	replayed         atomic.Bool
	unsafe           atomic.Bool
}

func (p *mappedColdProbe) fail(reason string) error {
	fmt.Printf("cold invariant failed: %s\n", reason)
	p.unsafe.Store(true)
	return fmt.Errorf("mapped cold: %s", reason)
}

func (p *mappedColdProbe) hold(ctx context.Context, ack int64) bool {
	if ack > 0 && ack == p.tasks[3].Load() && p.pendingWatermark.CompareAndSwap(false, true) {
		fmt.Printf("repair inclusive pending watermark=%d\n", ack)
	}
	for step := int64(3); step >= 2; step-- {
		if task := p.tasks[step].Load(); task > 0 && ack > task && p.released.Load() < step {
			if (step == 2 && !p.repaired.Load()) || (step == 3 && !p.replayed.Load() && !(deliverMappedDelta() && p.deltaBytes.Load() > 0)) {
				// A NACK may advance past the task only after durable DLQ.
				if step != 3 || p.exhausted.Load() == nil {
					p.unsafe.Store(true)
				} else {
					first := p.initial.Load()
					ok, err := p.deadLetter(ctx, &common.WorkflowExecution{WorkflowId: first.WorkflowId, RunId: first.RunId})
					if err != nil || !ok {
						p.unsafe.Store(true)
					}
				}
			}
			p.held[step].Store(ack)
			return true
		}
	}
	return false
}

func (p *mappedColdProbe) frame(ctx context.Context, task *rep.ReplicationTask, source, target string, stream int32) error {
	s, v := task.GetSyncVersionedTransitionTaskAttributes(), task.GetVerifyVersionedTransitionTaskAttributes()
	if !strings.HasPrefix(s.GetWorkflowId(), "cold-") && !strings.HasPrefix(v.GetWorkflowId(), "cold-") {
		return nil
	}
	vt := task.GetVersionedTransition()
	step := vt.GetTransitionCount()
	if source != "1" || target != "5" || stream <= 0 || vt.GetNamespaceFailoverVersion() != 1 || step < 1 || step > 4 || task.SourceTaskId <= 0 {
		return p.fail("unexpected route or transition")
	}
	if step == 1 && s != nil {
		p.initial.CompareAndSwap(nil, s)
	}
	first := p.initial.Load()
	if first == nil || (s != nil && (s.ArchetypeId != standaloneType() || s.RunId != first.RunId || s.WorkflowId != first.WorkflowId || s.NamespaceId != first.NamespaceId)) || (v != nil && (v.ArchetypeId != standaloneType() || v.RunId != first.RunId || v.WorkflowId != first.WorkflowId || v.NamespaceId != first.NamespaceId)) {
		return p.fail("wrong activity identity")
	}
	if v != nil {
		sample, err := cleanupRead(ctx, &workerCluster{restoreCluster: p.source}, 0, task.SourceTaskId)
		data, decodeErr := hex.DecodeString(sample.task)
		var stored pb.ReplicationTaskInfo
		if err != nil || decodeErr != nil || proto.Unmarshal(data, &stored) != nil || !proto.Equal(&stored, task.RawTaskInfo) {
			return p.fail("Verify metadata differs from durable source task")
		}
		fmt.Printf("Verify matches persisted source task=%d transition=%d\n", task.SourceTaskId, step)
		if step == 3 {
			p.rawVerify.Store(task.RawTaskInfo)
		}
	}
	artifact := s.GetVersionedTransitionArtifact()
	base := artifact.GetSyncWorkflowStateMutationAttributes().GetExclusiveStartVersionedTransition()
	full := artifact.GetSyncWorkflowStateSnapshotAttributes().GetState()
	fmt.Printf("cold frame step=%d stream=%d task=%d verify=%t snapshot=%t base=%v\n", step, stream, task.SourceTaskId, v != nil, full != nil, base)
	if p.tasks[step].CompareAndSwap(0, task.SourceTaskId) {
		p.streams[step].Store(stream)
		if artifact == nil || task.SourceTaskId <= p.tasks[step-1].Load() {
			return p.fail("expected increasing Sync tasks")
		}
		switch step {
		case 2:
			return fmt.Errorf("fixture disconnected before intermediate heartbeat delivery")
		case 3:
			if base.GetNamespaceFailoverVersion() != 1 || base.GetTransitionCount() != 2 || artifact.GetSyncWorkflowStateMutationAttributes().GetStateMutation().GetUpdatedChasmNodes()["LastHeartbeat"].GetMetadata().GetLastUpdateVersionedTransition().GetTransitionCount() != 3 {
				return p.fail("expected post-repair heartbeat mutation from transition 2")
			}
			p.deltaBytes.Store(int64(proto.Size(task)))
			if loseMappedDelta() {
				return fmt.Errorf("fixture dropped delta before standby apply")
			}
			if deliverMappedDelta() {
				return nil
			}
			select {
			case <-p.offline:
			case <-ctx.Done():
			}
			return fmt.Errorf("fixture withheld heartbeat across sender stop")
		case 4:
			if loseMappedDelta() && (base.GetNamespaceFailoverVersion() != 1 || base.GetTransitionCount() != 3) {
				return p.fail("missing follow-up mutation from repaired transition 3")
			}
		}
		return nil
	}
	if stream <= p.streams[step].Load() || task.SourceTaskId != p.tasks[step].Load() {
		return p.fail("replay changed source task or stream did not reconnect")
	}
	switch step {
	case 2:
		if v == nil {
			return p.fail("warm replay did not Verify")
		}
		p.verify.Store(true)
	case 3:
		if loseMappedDelta() {
			if v == nil {
				return p.fail("warm sender did not Verify lost delta")
			}
			if p.lostVerify.CompareAndSwap(0, stream) {
				return fmt.Errorf("fixture disconnected after receiving Verify before forwarding")
			}
			if stream <= p.lostVerify.Load() {
				return p.fail("expected another stream after Verify loss")
			}
			if previous := p.verifyStream.Swap(stream); exhaustMapped() && previous != 0 && previous != stream && p.failures.Load() != 0 {
				if !mappedRollover() || previous != p.agedStream.Load() || stream <= previous || (p.rollCount.Load() != 0 && !repeatedRollover()) || p.rollCount.Load() >= 2 {
					return p.fail("repair retry budget interrupted by an unexpected Verify stream")
				}
				p.rollFailures.Store(p.failures.Load())
				p.rollCount.Add(1)
				fmt.Printf("rollover redelivery task=%d old=%d new=%d rejected=%d\n", task.SourceTaskId, previous, stream, p.rollFailures.Load())
			}
			if exhaustMapped() {
				fmt.Printf("exhaust Verify stream=%d raw=%t rawID=%d\n", stream, task.RawTaskInfo != nil, task.GetRawTaskInfo().GetTaskId())
			}
			p.verifyAgain.Store(true)
			return nil
		}
		if !p.restarted.Load() || full.GetExecutionState().GetRunId() != first.RunId || full.GetChasmNodes()["LastHeartbeat"] == nil {
			return p.fail("cold replay missing complete activity snapshot")
		}
		fmt.Printf("cold serialized task=%d deltaBytes=%d snapshotBytes=%d\n", task.SourceTaskId, p.deltaBytes.Load(), proto.Size(task))
		p.replayed.Store(true)
	default:
		return p.fail("unexpected control task replay")
	}
	return nil
}

func (p *mappedColdProbe) repair(ctx context.Context, down grpc.ServerStream) error {
	req := new(admin.SyncWorkflowStateRequest)
	if err := down.RecvMsg(req); err != nil {
		return err
	}
	first := p.initial.Load()
	step := int64(2)
	if loseMappedDelta() && p.verifyAgain.Load() {
		step = 3
	}
	if first == nil || !p.verify.Load() || req.TargetClusterId != 2 || req.NamespaceId != first.NamespaceId || req.GetExecution().GetRunId() != first.RunId || req.GetExecution().GetWorkflowId() != first.WorkflowId || req.ArchetypeId != standaloneType() || req.VersionedTransition.GetTransitionCount() != step-1 || req.VersionedTransition.GetNamespaceFailoverVersion() != 1 {
		return p.fail("unexpected intermediate repair request")
	}
	resp, err := admin.NewAdminServiceClient(p.source.conn).SyncWorkflowState(ctx, req)
	if err != nil {
		return err
	}
	art := resp.GetVersionedTransitionArtifact()
	delta := art.GetSyncWorkflowStateMutationAttributes()
	base := delta.GetExclusiveStartVersionedTransition()
	nodes := delta.GetStateMutation().GetUpdatedChasmNodes()
	if full := art.GetSyncWorkflowStateSnapshotAttributes().GetState(); full != nil {
		nodes = full.ChasmNodes
	} else if base.GetTransitionCount() != step-1 || base.GetNamespaceFailoverVersion() != 1 {
		return p.fail("incorrect repair base")
	}
	if nodes["LastHeartbeat"].GetMetadata().GetLastUpdateVersionedTransition().GetTransitionCount() != step {
		return p.fail("missing intermediate heartbeat")
	}
	id := uuid.MustParse(first.RunId)
	row, err := (&workerCluster{restoreCluster: p.receiver}).sql(ctx, fmt.Sprintf("SELECT count(*), count(*) FILTER (WHERE chasm_path=convert_to('LastHeartbeat','UTF8')) FROM chasm_node_maps WHERE shard_id=5 AND run_id=decode('%x','hex') AND (octet_length(chasm_path)=0 OR chasm_path=convert_to('LastHeartbeat','UTF8'))", id[:]))
	if err != nil || (step == 2 && row != "1|0") || (step == 3 && row != "2|1") {
		return p.fail("unexpected standby rows before repair")
	}
	if step == 3 {
		if err := p.checkPriorHeartbeat(ctx, id); err != nil {
			return p.fail(err.Error())
		}
	}
	task := p.tasks[step].Load()
	s, err := cleanupRead(ctx, &workerCluster{restoreCluster: p.source}, 0, task)
	if err != nil || s.task == "absent" || s.slow <= p.tasks[step-1].Load() || s.slow > task || p.held[step].Load() != 0 {
		return p.fail("unsafe progress before intermediate repair")
	}
	fmt.Printf("cold intermediate requestBase=%d snapshot=%t task=%d cursor=%d rows=%s\n", step-1, delta == nil, task, s.slow, row)
	if step == 3 {
		if os.Getenv("MAPPED_RETRY") == "true" {
			// Only the receiver retries. Check retention even on rejected replies.
			firstFailure := p.failedRepair.CompareAndSwap(nil, &s)
			before := p.failedRepair.Load()
			// Go's tracker may advance to the first pending ID, never past it.
			// Require that exact inclusive watermark on the relay before allowing it.
			advancedToPending := s.slow == task && p.pendingWatermark.Load()
			if s.task != before.task || s.epoch != before.epoch || s.slow < p.lastCursor.Swap(s.slow) || (s.slow != before.slow && !advancedToPending) {
				return p.fail("retained task, reader or shard violated repair bounds")
			}
			now := time.Now()
			p.outageStart.CompareAndSwap(nil, &now)
			elapsed := time.Since(*p.outageStart.Load())
			outage := os.Getenv("MAPPED_OUTAGE") == "true"
			limit := int32(80)
			if repeatedRollover() {
				limit = 161 // Two budgets of at most 79 errors and three more after redelivery.
				if p.rollCount.Load() == 2 {
					limit = p.rollFailures.Load() + 3
				}
			}
			if firstFailure || (outage && elapsed < 30*time.Second) || (exhaustMapped() && p.failures.Load() < limit) {
				attempt := p.failures.Add(1)
				if repeatedRollover() && p.rollCount.Load() > 0 {
					switch attempt - p.rollFailures.Load() {
					case 1:
						p.firstRetry.Store(&now)
					case 2:
						start := p.firstRetry.Load()
						if start == nil || now.Sub(*start) < 800*time.Millisecond || now.Sub(*start) >= 4*time.Second {
							return p.fail("retry did not return to initial backoff")
						}
						fmt.Printf("rollover reset=%d stream=%d interval=%s cursor=%d\n", p.resetCount.Add(1), p.verifyStream.Load(), now.Sub(*start), s.slow)
					}
				}
				if exhaustMapped() && attempt == limit {
					p.exhausted.Store(&now)
				}
				fmt.Printf("repair injected Unavailable task=%d cursor=%d attempt=%d stream=%d elapsed=%s\n", task, s.slow, attempt, p.verifyStream.Load(), elapsed)
				return status.Error(codes.Unavailable, "fixture dropped intermediate repair response")
			}
			if outage {
				if p.failures.Load() < 2 {
					return p.fail("outage did not exercise repeated failures")
				}
				fmt.Printf("repair outage recovered failures=%d stream=%d elapsed=%s\n", p.failures.Load(), p.verifyStream.Load(), elapsed)
			}
			fmt.Printf("repair retry retained task=%d cursor=%d range=%d\n", task, s.slow, s.epoch)
		}
		p.replayed.Store(true)
	} else {
		p.repaired.Store(true)
	}
	return down.SendMsg(resp)
}

func (p *mappedColdProbe) restart(ctx context.Context, a *restoreCluster, db *workerCluster, key uuid.UUID) error {
	var before cleanupSample
	if err := awaitRestore(ctx, "cold pre-delivery stop ready", func(ctx context.Context) error {
		task := p.tasks[3].Load()
		s, err := cleanupRead(ctx, db, 0, task)
		if err != nil || task <= 0 || s.task == "absent" || s.slow <= p.tasks[2].Load() || s.slow > task || s.fast <= task || s.sibling <= task || p.unsafe.Load() {
			return fmt.Errorf("task=%d cursor=%d sibling=%d fast=%d err=%v", task, s.slow, s.sibling, s.fast, err)
		}
		before = s
		return nil
	}); err != nil {
		return err
	}
	old := a.peers[0]
	if os.Getenv("GITHUB_ACTIONS") != "true" || a.name != "active" || len(a.peers) != 2 || old.Process.Pid == p.receiver.peers[0].Process.Pid {
		return fmt.Errorf("expected isolated sender")
	}
	if err := stopRestoreServer(old); err != nil {
		return err
	}
	a.peers[0] = nil
	close(p.offline)
	s, err := cleanupRead(ctx, db, 0, p.tasks[3].Load())
	if err != nil || s.epoch != before.epoch || s.slow != before.slow || s.task != before.task || p.held[3].Load() != 0 {
		return fmt.Errorf("offline task or cursor changed: %v", err)
	}
	if err := p.checkPriorHeartbeat(ctx, key); err != nil {
		return err
	}
	p.restarted.Store(true)
	a.peers[0], err = a.launch(ctx, old.Path, "mapped-cold", "history")
	if err != nil {
		return err
	}
	if a.peers[0].Process.Pid == old.Process.Pid {
		return fmt.Errorf("sender PID unchanged")
	}
	fmt.Printf("cold offline task=%d cursor=%d range=%d old=%d new=%d binary=%s\n", p.tasks[3].Load(), s.slow, s.epoch, old.Process.Pid, a.peers[0].Process.Pid, old.Path)
	return awaitRestore(ctx, "cold sender reacquired", func(ctx context.Context) error {
		after, err := cleanupRead(ctx, db, 0, p.tasks[3].Load())
		if err != nil || after.epoch <= s.epoch || after.task != s.task || after.slow > p.tasks[3].Load() || !p.replayed.Load() {
			return fmt.Errorf("range=%d cursor=%d replay=%t unsafe=%t err=%v", after.epoch, after.slow, p.replayed.Load(), p.unsafe.Load(), err)
		}
		return nil
	})
}

func (p *mappedColdProbe) checkPriorHeartbeat(ctx context.Context, key uuid.UUID) error {
	rows, err := (&workerCluster{restoreCluster: p.receiver}).sql(ctx, fmt.Sprintf("SELECT encode(metadata,'hex') FROM chasm_node_maps WHERE shard_id=5 AND run_id=decode('%x','hex') AND chasm_path=convert_to('LastHeartbeat','UTF8')", key[:]))
	if err != nil || rows == "" {
		return fmt.Errorf("missing prior standby heartbeat: %v", err)
	}
	raw, err := hex.DecodeString(rows)
	var meta pb.ChasmNodeMetadata
	if err != nil || proto.Unmarshal(raw, &meta) != nil || meta.GetLastUpdateVersionedTransition().GetTransitionCount() != 2 || meta.GetLastUpdateVersionedTransition().GetNamespaceFailoverVersion() != 1 {
		return fmt.Errorf("unexpected standby heartbeat transition")
	}
	return nil
}

func loseMappedDelta() bool {
	return os.Getenv("MAPPED_LOSS") == "true"
}

func deliverMappedDelta() bool {
	return os.Getenv("MAPPED_DELTA") == "true"
}

func (p *mappedColdProbe) run(ctx context.Context, a, b, c *restoreCluster, name, ns string) error {
	if mappedRollover() {
		// Age the existing connection before starting the timed activity.
		// Keep stock Frontend keepalive and task retry settings.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(55 * time.Second):
		}
	}
	if os.Getenv("MAPPED_DLQ_FAULT") == "true" {
		if err := p.blockDLQ(ctx); err != nil {
			return err
		}
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	r := smokeStartRequest(name)
	activityTimeout := 8 * time.Minute
	if repeatedRollover() {
		activityTimeout = 16 * time.Minute
	}
	id := "cold-" + uuid.NewString()
	for farm.Fingerprint32([]byte(ns+"_"+id))%8 != 4 {
		id = "cold-" + uuid.NewString()
	}
	res, err := a.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{
		Namespace: name, ActivityId: id, RequestId: r.RequestId, Identity: r.Identity,
		ActivityType: &common.ActivityType{Name: "cold"}, TaskQueue: r.TaskQueue,
		StartToCloseTimeout: durationpb.New(activityTimeout), RequestEagerExecution: true,
	})
	t := res.GetEagerActivityTask()
	if err != nil || t.GetActivityId() != id || t.GetActivityRunId() != res.GetRunId() || t.GetAttempt() != 1 || len(t.GetTaskToken()) == 0 {
		return fmt.Errorf("mapped cold eager activity: %v", err)
	}
	run := &common.WorkflowExecution{WorkflowId: id, RunId: res.RunId}
	db := &workerCluster{restoreCluster: a}
	for step := int64(1); step <= 4; step++ {
		details := mappedBeat(fmt.Sprintf("%s-%d", run.RunId, step))
		if step > 1 {
			if _, err := a.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: t.TaskToken, Identity: r.Identity, Details: details}); err != nil {
				return err
			}
		}
		if step == 3 && !deliverMappedDelta() && !loseMappedDelta() {
			if err := p.restart(ctx, a, db, uuid.MustParse(run.RunId)); err != nil {
				return err
			}
		}
		if step == 3 && exhaustMapped() {
			dead, err := p.observeExhaustion(ctx, db, run)
			if err == nil && mappedRollover() {
				if repeatedRollover() && (p.rollCount.Load() != 2 || p.resetCount.Load() != 2 || p.failures.Load() != p.rollFailures.Load()+3 || dead) {
					return p.fail("expected two budget resets and recovery after release")
				}
				if p.agedStream.Load() == 0 || (!dead && p.rollFailures.Load() == 0) {
					return p.fail("no observed connection rollover during retry")
				}
				fmt.Printf("rollover disposition dlq=%t failures=%d beforeRedelivery=%d\n", dead, p.failures.Load(), p.rollFailures.Load())
			}
			if err != nil || dead {
				return err
			}
		}
		if step == 2 || step == 3 {
			if err := awaitRestore(ctx, "cold recovery before ACK release", func(ctx context.Context) error {
				task := p.tasks[step].Load()
				s, err := cleanupRead(ctx, db, 0, task)
				if err != nil || p.unsafe.Load() || task <= 0 || p.held[step].Load() <= task || s.slow > task || s.slow <= p.tasks[step-1].Load() || s.task == "absent" {
					return fmt.Errorf("step=%d task=%d held=%d cursor=%d unsafe=%t err=%v", step, task, p.held[step].Load(), s.slow, p.unsafe.Load(), err)
				}
				return checkMappedBeat(ctx, name, ns, run, step-1, details, a, b, c)
			}); err != nil {
				return err
			}
			if step == 3 && deliverMappedDelta() {
				fmt.Printf("post-repair delta applied before ACK task=%d bytes=%d held=%d\n", p.tasks[3].Load(), p.deltaBytes.Load(), p.held[3].Load())
			}
			p.released.Store(step)
		}
		if err := awaitRestore(ctx, "cold cursor durable", func(ctx context.Context) error {
			task := p.tasks[step].Load()
			s, err := cleanupRead(ctx, db, 0, task)
			if err != nil || task <= 0 || p.unsafe.Load() || s.slow <= task || s.sibling <= task || s.fast <= task {
				return fmt.Errorf("step=%d task=%d cursor=%d sibling=%d fast=%d unsafe=%t err=%v", step, task, s.slow, s.sibling, s.fast, p.unsafe.Load(), err)
			}
			fmt.Printf("cold durable step=%d task=%d cursor=%d range=%d\n", step, task, s.slow, s.epoch)
			return nil
		}); err != nil {
			return err
		}
	}
	return awaitRestoreFor(ctx, 150*time.Second, "cold cleanup verified", func(ctx context.Context) error {
		s, err := cleanupRead(ctx, db, p.tasks[2].Load(), p.tasks[3].Load())
		if err != nil || s.prefix || s.task != "absent" || s.slow <= p.tasks[4].Load() || p.unsafe.Load() {
			return fmt.Errorf("waiting for natural cleanup: %v", err)
		}
		if exhaustMapped() {
			if dead, err := p.deadLetter(ctx, run); err != nil || dead {
				return fmt.Errorf("unexpected DLQ after recovery: %v", err)
			}
		}
		return checkMappedBeat(ctx, name, ns, run, 3, mappedBeat(run.RunId+"-4"), a, b, c)
	})
}
