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
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	rep "go.temporal.io/server/api/replication/v1"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type reconnectTrace struct {
	lostReply bool
	ready     bool
	first     proto.Message
	sourceDB  string
	lossIndex int
	repaired  string
	syncs     int
	next      atomic.Int64
	frames    []reconnectFrame
	pressure  map[string]int64
	blocked   int64
	drop      chan struct{}
	loss      chan struct{}
	lost      bool
	unsafe    bool
}
type reconnectFrame struct {
	stream int64
	task   *rep.ReplicationTask
}

func (r *outboundActivityTrace) record(stream int64, task *rep.ReplicationTask) {
	id := task.GetSyncVersionedTransitionTaskAttributes().GetWorkflowId()
	if id == "" {
		id = task.GetVerifyVersionedTransitionTaskAttributes().GetWorkflowId()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if strings.HasPrefix(id, "pressure-") && r.pressure != nil {
		r.pressure[id] = stream
	}
	if !strings.HasPrefix(id, "reconnect-") {
		return
	}
	r.frames = append(r.frames, reconnectFrame{stream, proto.Clone(task).(*rep.ReplicationTask)})
	a := task.GetSyncVersionedTransitionTaskAttributes().GetVersionedTransitionArtifact()
	fmt.Printf("reconnect stream=%d task=%d transition=%v verify=%t snapshot=%t base=%v\n", stream, task.SourceTaskId, task.VersionedTransition, task.GetVerifyVersionedTransitionTaskAttributes() != nil, a.GetSyncWorkflowStateSnapshotAttributes() != nil, a.GetSyncWorkflowStateMutationAttributes().GetExclusiveStartVersionedTransition())
}

func (r *outboundActivityTrace) lose(ctx context.Context, stream int64, task *rep.ReplicationTask) bool {
	r.mu.Lock()
	i := r.lossIndex
	if r.loss == nil || r.lost || len(r.frames) != i+1 || r.frames[i].stream != stream || task.SourceTaskId != r.frames[i].task.SourceTaskId {
		r.mu.Unlock()
		return false
	}
	r.lost = true
	release := r.loss
	r.mu.Unlock()
	fmt.Printf("predelivery withheld stream=%d task=%d before SendMsg\n", stream, task.SourceTaskId)
	select {
	case <-ctx.Done():
	case <-release:
	}
	return true
}

// Hold the first covering ack until the test disconnects or stops History.
func (r *outboundActivityTrace) hold(ctx context.Context, stream, ack int64) bool {
	r.mu.Lock()
	index := 1
	if r.loss != nil {
		i := r.lossIndex
		if r.lost && r.frames[i].stream == stream && ack > r.frames[i].task.SourceTaskId {
			r.unsafe = true
			r.mu.Unlock()
			return true
		}
		index = i + 2
		if i == 0 {
			index = 1 // Hold the verification that repaired initial state.
			if os.Getenv("FAILBACK_LOST_SYNC") == "true" && r.blocked == 0 && len(r.frames) > 1 {
				index = len(r.frames) - 1
				if !r.ready && r.frames[index].stream == stream && ack > r.frames[index].task.SourceTaskId {
					r.unsafe = true
					r.mu.Unlock()
					return true
				}
			}
		}
	}
	if r.drop == nil || r.blocked != 0 || len(r.frames) <= index || r.frames[index].stream != stream || ack <= r.frames[index].task.SourceTaskId {
		r.mu.Unlock()
		return false
	}
	r.blocked = ack
	drop := r.drop
	r.mu.Unlock()
	fmt.Printf("reconnect blocked stream=%d exclusive=%d\n", stream, ack)
	select {
	case <-ctx.Done():
	case <-drop:
	}
	return true
}

func reconnectActivity(ctx context.Context, source, receiver *restoreCluster, name, ns string, held *failoverActivity) (func(context.Context, *restoreCluster) error, error) {
	r := source.outbound
	predelivery := os.Getenv("FAILBACK_PREDELIVERY") == "true"
	lostSync := os.Getenv("FAILBACK_LOST_SYNC") == "true"
	wantSyncs := 1
	if lostSync {
		wantSyncs = 2
	}
	repairIndex := 1
	lossStep := int64(2)
	if os.Getenv("FAILBACK_MISSING_INITIAL") == "true" {
		lossStep = 1
	}
	blockedStep := int64(2)
	r.mu.Lock()
	if predelivery {
		r.loss = make(chan struct{})
		r.lossIndex = int(lossStep - 1)
		blockedStep = lossStep + 1
		if lossStep == 1 {
			blockedStep = 1
		}
	}
	r.drop = make(chan struct{})
	r.pressure = make(map[string]int64)
	r.mu.Unlock()
	start := func(id string) (*wf.PollActivityTaskQueueResponse, error) {
		s, err := source.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{Namespace: name, ActivityId: id, RequestId: uuid.NewString(), Identity: held.poll.Identity, ActivityType: &common.ActivityType{Name: "reconnect"}, TaskQueue: held.poll.TaskQueue, StartToCloseTimeout: durationpb.New(4 * time.Minute), RequestEagerExecution: true})
		t := s.GetEagerActivityTask()
		if err != nil || t.GetActivityId() != id || t.GetActivityRunId() != s.GetRunId() || t.GetAttempt() != 1 || len(t.GetTaskToken()) == 0 {
			return nil, fmt.Errorf("start %s: %v", id, err)
		}
		return t, nil
	}
	t, err := start("reconnect-" + uuid.NewString())
	if err != nil {
		return nil, err
	}
	run := uuid.MustParse(t.ActivityRunId)
	rust := os.Getenv("RESTORE_RUST_PEERS") == "receiver"
	ack := func() error { return waitForReplicationAcks(ctx, "active", time.Time{}, time.Time{}) }
	var stream, previous int64
	var before map[string]string
	var payload *common.Payloads
	var initial string
	for step := int64(1); step <= 5; step++ {
		if step == 4 {
			shard := func(id string) uint32 { return farm.Fingerprint32([]byte(ns+"_"+id)) % 4 }
			for n := 0; n < 513; {
				id := "pressure-" + uuid.NewString()
				if shard(id) != shard(t.ActivityId) {
					continue
				}
				if _, err := start(id); err != nil {
					return nil, err
				}
				n++
			}
			if err := awaitRestore(ctx, "513 same-stream pressure tasks", func(context.Context) error {
				r.mu.Lock()
				defer r.mu.Unlock()
				if len(r.pressure) != 513 {
					return fmt.Errorf("pressure tasks %d", len(r.pressure))
				}
				for _, s := range r.pressure {
					if s != stream {
						return fmt.Errorf("pressure crossed streams %d %d", s, stream)
					}
				}
				return nil
			}); err != nil {
				return nil, err
			}
			if err := ack(); err != nil {
				return nil, err
			}
		}
		payload = &common.Payloads{Payloads: []*common.Payload{{Data: []byte(fmt.Sprintf("%s-%d", run, step))}}}
		if step == 5 {
			_, err = source.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, Identity: held.poll.Identity, TaskToken: t.TaskToken, Result: payload})
		} else if step > 1 {
			_, err = source.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, Identity: held.poll.Identity, TaskToken: t.TaskToken, Details: payload})
		}
		if err != nil {
			return nil, fmt.Errorf("reconnect write %d: %w", step, err)
		}
		var f reconnectFrame
		if err := awaitRestore(ctx, fmt.Sprintf("reconnect observed step %d", step), func(context.Context) error {
			r.mu.Lock()
			defer r.mu.Unlock()
			if len(r.frames) == 0 || (step == blockedStep && step != 1 && r.blocked == 0) || (predelivery && step == lossStep && !r.lost) {
				return fmt.Errorf("waiting for frame or ack")
			}
			f = r.frames[len(r.frames)-1]
			if f.task.GetVersionedTransition().GetTransitionCount() != step {
				return fmt.Errorf("last transition %v", f.task.VersionedTransition)
			}
			return nil
		}); err != nil {
			return nil, err
		}
		if step != blockedStep && !(predelivery && step == lossStep) {
			if err := ack(); err != nil {
				return nil, err
			}
		}
		a := f.task.GetSyncVersionedTransitionTaskAttributes()
		artifact := a.GetVersionedTransitionArtifact()
		snap := artifact.GetSyncWorkflowStateSnapshotAttributes()
		delta := artifact.GetSyncWorkflowStateMutationAttributes()
		base := delta.GetExclusiveStartVersionedTransition()
		if a.GetRunId() != t.ActivityRunId || a.GetWorkflowId() != t.ActivityId || f.task.GetVersionedTransition().GetNamespaceFailoverVersion() != 2 || f.task.SourceTaskId <= previous || (step > 1 && stream != f.stream) {
			return nil, fmt.Errorf("unexpected reconnect frame at %d stream=%d expected=%d", step, f.stream, stream)
		}
		stream = f.stream
		previous = f.task.SourceTaskId
		nodes := delta.GetStateMutation().GetUpdatedChasmNodes()
		if snap != nil {
			nodes = snap.GetState().GetChasmNodes()
			if nodes[""] == nil || nodes["LastAttempt"] == nil || (step != 1 && step != 4) {
				return nil, fmt.Errorf("unexpected snapshot %d", step)
			}
		} else if base == nil || base.GetTransitionCount() != step-1 || (step > 1 && base.GetNamespaceFailoverVersion() != 2) || (step == 4 && rust) {
			return nil, fmt.Errorf("unexpected base %v at %d", base, step)
		}
		if step == 1 && lossStep != 1 {
			if predelivery {
				initial, err = standaloneRows(ctx, "global_active", run)
				if err != nil {
					return nil, err
				}
			}
			continue
		}
		path := "LastHeartbeat"
		if step == 1 {
			path = "LastAttempt"
		} else if step == 5 {
			path = "Outcome"
		}
		node := nodes[path]
		if node == nil || !proto.Equal(node.GetMetadata().GetLastUpdateVersionedTransition(), f.task.VersionedTransition) {
			return nil, fmt.Errorf("invalid %s transition", path)
		}
		if step == 1 {
			if nodes[""] == nil {
				return nil, fmt.Errorf("missing initial root")
			}
		} else if step < 5 {
			var beat activitypb.ActivityHeartbeatState
			if proto.Unmarshal(node.GetData().GetData(), &beat) != nil || beat.TotalHeartbeatCount != step-1 || !proto.Equal(beat.Details, payload) {
				return nil, fmt.Errorf("invalid heartbeat %d", step)
			}
		} else {
			var outcome activitypb.ActivityOutcome
			if proto.Unmarshal(node.GetData().GetData(), &outcome) != nil || !proto.Equal(outcome.GetSuccessful().GetOutput(), payload) {
				return nil, fmt.Errorf("invalid outcome")
			}
		}
		if predelivery && step == lossStep {
			rows, err := standaloneRows(ctx, "global_standby", run)
			if err != nil {
				return nil, err
			}
			if err := checkOutboundRow(rows, path, node); err != nil {
				return nil, err
			}
			got, err := readStandaloneRows(ctx, "global_active", run, step == 1)
			if err != nil || got != initial {
				return nil, fmt.Errorf("receiver changed before delivery: %v", err)
			}
			fmt.Printf("predelivery source committed receiver unchanged run=%s\n", run)
			r.mu.Lock()
			r.sourceDB = rows
			r.mu.Unlock()
			close(r.loss)
			if step == 1 {
				if err := awaitRestore(ctx, "initial repair covering ack", func(context.Context) error {
					r.mu.Lock()
					defer r.mu.Unlock()
					if r.blocked == 0 {
						return fmt.Errorf("waiting for initial repair")
					}
					return nil
				}); err != nil {
					return nil, err
				}
			} else if err := ack(); err != nil {
				return nil, err
			}
			r.mu.Lock()
			frames := append([]reconnectFrame(nil), r.frames...)
			unsafe := r.unsafe
			repaired := r.repaired
			lostReply := r.lostReply
			r.mu.Unlock()
			if step == 1 && repaired != t.ActivityRunId {
				return nil, fmt.Errorf("missing initial SyncWorkflowState for %s", run)
			}
			repairIndex = int(step)
			if lostSync {
				if !lostReply || len(frames) < 2 || len(frames) > 3 {
					return nil, fmt.Errorf("lost reply=%t repair frames=%d", lostReply, len(frames))
				}
				repairIndex = len(frames) - 1
				for _, retry := range frames[1:] {
					if retry.task.SourceTaskId != previous || !proto.Equal(retry.task.VersionedTransition, f.task.VersionedTransition) ||
						!proto.Equal(retry.task.GetVerifyVersionedTransitionTaskAttributes(), frames[1].task.GetVerifyVersionedTransitionTaskAttributes()) {
						return nil, fmt.Errorf("verification changed during repair")
					}
				}
			}
			if unsafe || len(frames) != repairIndex+1 || frames[repairIndex].stream == stream || frames[repairIndex].task.SourceTaskId != previous {
				return nil, fmt.Errorf("predelivery replay unsafe=%t frames=%d", unsafe, len(frames))
			}
			stream = frames[repairIndex].stream
			replay := frames[repairIndex].task
			if rust {
				a := replay.GetSyncVersionedTransitionTaskAttributes()
				if a.GetRunId() != t.ActivityRunId || !proto.Equal(a.GetVersionedTransitionArtifact().GetSyncWorkflowStateSnapshotAttributes().GetState().GetChasmNodes()[path], node) {
					return nil, fmt.Errorf("missing recovery snapshot")
				}
			} else if replay.GetVerifyVersionedTransitionTaskAttributes().GetRunId() != t.ActivityRunId {
				return nil, fmt.Errorf("missing recovery verify")
			}
		}
		before = map[string]string{}
		for _, db := range []string{"global_active", "global_standby"} {
			rows, err := standaloneRows(ctx, db, run)
			if err != nil {
				return nil, err
			}
			if err := checkOutboundRow(rows, path, node); err != nil {
				return nil, err
			}
			before[db] = rows
			if step == 1 {
				for key, expected := range nodes {
					if err := checkOutboundRow(rows, key, expected); err != nil {
						return nil, fmt.Errorf("initial %s: %w", db, err)
					}
				}
			}
		}
		if step == blockedStep {
			index := 2
			if predelivery {
				index = int(blockedStep) + 1
				if lostSync {
					index = repairIndex + 1
				}
				old := receiver.peers[0]
				binary := os.Getenv("GO_SERVER")
				if os.Getenv("RESTORE_RUST_PEERS") == "receiver-reverse" {
					binary = os.Getenv("RUST_SERVER")
				}
				if old.Path != binary {
					return nil, fmt.Errorf("unexpected receiver binary %s, expected %s", old.Path, binary)
				}
				fmt.Printf("restart committed run=%s task=%d stopping History binary=%s pid=%d\n", run, previous, binary, old.Process.Pid)
				if err := old.Process.Kill(); err != nil {
					return nil, err
				}
				if err := old.Wait(); err == nil || old.ProcessState == nil || old.ProcessState.Success() {
					return nil, fmt.Errorf("receiver did not crash")
				}
				receiver.peers[0] = nil
				got, err := standaloneRows(ctx, "global_active", run)
				if err != nil || got != before["global_active"] {
					return nil, fmt.Errorf("receiver changed while down: %v", err)
				}
				restarted, err := receiver.launch(ctx, binary, "history-after-crash", "history")
				if err != nil {
					return nil, err
				}
				receiver.peers[0] = restarted
				fmt.Printf("restart durable while down replacement History binary=%s pid=%d\n", restarted.Path, restarted.Process.Pid)
			} else {
				close(r.drop)
			}
			if err := ack(); err != nil {
				return nil, err
			}
			r.mu.Lock()
			frames := append([]reconnectFrame(nil), r.frames...)
			syncs := r.syncs
			r.mu.Unlock()
			if step == 1 && (syncs != wantSyncs || len(frames) != index+1 ||
				!proto.Equal(frames[0].task.VersionedTransition, frames[1].task.VersionedTransition) ||
				!proto.Equal(frames[1].task.VersionedTransition, frames[index].task.VersionedTransition) ||
				!proto.Equal(frames[1].task.GetVerifyVersionedTransitionTaskAttributes(), frames[index].task.GetVerifyVersionedTransitionTaskAttributes())) {
				return nil, fmt.Errorf("initial replay frames=%d syncs=%d", len(frames), syncs)
			}
			if len(frames) != index+1 || frames[index].stream == stream || frames[index].task.SourceTaskId != previous {
				return nil, fmt.Errorf("missing reconnect replay frames=%d", len(frames))
			}
			replay := frames[index].task
			stream = frames[index].stream
			snapshot := replay.GetSyncVersionedTransitionTaskAttributes().GetVersionedTransitionArtifact().GetSyncWorkflowStateSnapshotAttributes()
			if snapshot != nil {
				if !proto.Equal(snapshot.GetState().GetChasmNodes()[path], node) {
					return nil, fmt.Errorf("changed replay heartbeat")
				}
			} else if rust || replay.GetVerifyVersionedTransitionTaskAttributes().GetRunId() != t.ActivityRunId {
				return nil, fmt.Errorf("unexpected reconnect replay")
			}
			for db, want := range before {
				got, err := standaloneRows(ctx, db, run)
				if err != nil || got != want {
					return nil, fmt.Errorf("duplicate changed %s: %v", db, err)
				}
			}
		}
	}
	check := func(ctx context.Context, cell *restoreCluster) error {
		d, err := cell.workflow.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: t.ActivityId, RunId: t.ActivityRunId, IncludeOutcome: true})
		i := d.GetInfo()
		if err != nil || i.GetRunId() != t.ActivityRunId || i.GetTotalHeartbeatCount() != 3 || i.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_COMPLETED || !proto.Equal(d.GetOutcome().GetResult(), payload) {
			return fmt.Errorf("reconnect outcome %v: %v", d, err)
		}
		for db, want := range before {
			got, err := standaloneRows(ctx, db, run)
			if err != nil || got != want {
				return fmt.Errorf("reconnect changed %s: %v", db, err)
			}
		}
		fmt.Printf("reconnect converged run=%s cell=%s\n", run, cell.name)
		return nil
	}
	return check, check(ctx, source)
}
