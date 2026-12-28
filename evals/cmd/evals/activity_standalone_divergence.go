package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	rep "go.temporal.io/server/api/replication/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Only the clock boundary selector changes frames, after recording the source.
type clockOverride struct {
	id    string
	clock int64
	prior *rep.ReplicationTask
}

// Delay one real owner update in each direction without rewriting its envelope.
type activityFork struct {
	version, count int64
	frames         chan *rep.ReplicationTask
	release        chan struct{}
	terminal       chan struct{}
	checkpoint     chan int64
	gap            bool
	clock          atomic.Pointer[clockOverride]
	firstStart     *rep.ReplicationTask
	firstClose     *rep.ReplicationTask
}

func newActivityFork(version, count int64) *activityFork {
	return &activityFork{version: version, count: count, frames: make(chan *rep.ReplicationTask, 16), release: make(chan struct{}), terminal: make(chan struct{}), checkpoint: make(chan int64, 1)}
}
func displacedTerminal() int64 {
	if os.Getenv("DISPLACED_ORDER") == "true" {
		return 4
	}
	return 3
}
func (g *activityFork) displaced(task *rep.ReplicationTask) bool {
	a := task.GetSyncVersionedTransitionTaskAttributes()
	return os.Getenv("FAILBACK_DISPLACED") == "true" && strings.HasPrefix(a.GetWorkflowId(), fmt.Sprintf("split-runs-%d-", g.version)) && task.GetVersionedTransition().GetNamespaceFailoverVersion() == g.version
}
func (g *activityFork) intercept(ctx context.Context, task *rep.ReplicationTask) error {
	a := task.GetSyncVersionedTransitionTaskAttributes()
	if !strings.HasPrefix(a.GetWorkflowId(), "split-") && !strings.HasPrefix(task.GetVerifyVersionedTransitionTaskAttributes().GetWorkflowId(), "split-") {
		return nil
	}
	vt := task.GetVersionedTransition()
	art := a.GetVersionedTransitionArtifact()
	if os.Getenv("FAILBACK_DISPLACED") == "true" && vt.GetTransitionCount() == displacedTerminal() && vt.GetNamespaceFailoverVersion() == g.version && strings.HasPrefix(task.GetVerifyVersionedTransitionTaskAttributes().GetWorkflowId(), fmt.Sprintf("split-runs-%d-", g.version)) {
		select {
		case <-g.terminal:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	hold := vt.GetNamespaceFailoverVersion() == g.version && vt.GetTransitionCount() == g.count
	gate := g.release
	if strings.HasPrefix(a.GetWorkflowId(), "split-runs-") {
		hold = strings.HasPrefix(a.WorkflowId, fmt.Sprintf("split-runs-%d-", g.version)) && vt.GetTransitionCount() == 1 && vt.GetNamespaceFailoverVersion() == g.version
		fmt.Printf("run conflict id=%s run=%s\n", a.WorkflowId, a.RunId)
		if g.displaced(task) {
			hold = vt.GetTransitionCount() >= displacedTerminal()-1
			if vt.GetTransitionCount() == displacedTerminal() {
				gate = g.terminal
			}
		}
	}
	if strings.HasPrefix(a.GetWorkflowId(), "split-close-") {
		hold = strings.HasPrefix(a.WorkflowId, fmt.Sprintf("split-close-%d-", g.version)) && vt.GetTransitionCount() == 2 && vt.GetNamespaceFailoverVersion() == g.version
	}
	fmt.Printf("split task=%d transition=%v snapshot=%t base=%v held=%t verify=%t\n", task.SourceTaskId, vt, art.GetSyncWorkflowStateSnapshotAttributes() != nil, art.GetSyncWorkflowStateMutationAttributes().GetExclusiveStartVersionedTransition(), hold, task.GetVerifyVersionedTransitionTaskAttributes() != nil)
	select {
	case g.frames <- proto.Clone(task).(*rep.ReplicationTask):
	case <-ctx.Done():
		return ctx.Err()
	}
	if override := g.clock.Load(); override != nil && override.id == a.GetWorkflowId() {
		if prior := override.prior; prior != nil {
			// Replay the first start, then deliver its held close in the successor close slot.
			sameRun := prior.GetSyncVersionedTransitionTaskAttributes().GetRunId() == a.GetRunId()
			slot := int64(2)
			if sameRun && os.Getenv("CLOCK_BOUNDARY") == "late-cancel" {
				slot = 3
			} else if !sameRun && os.Getenv("CLOCK_BOUNDARY") == "late-closed" {
				slot = 1
			}
			if vt.GetTransitionCount() != slot || sameRun != (prior.GetVersionedTransition().GetTransitionCount() == 1) {
				return fmt.Errorf("unexpected clock completion slot")
			}
			task.Attributes, task.VersionedTransition = prior.Attributes, prior.VersionedTransition
		} else {
			info := art.GetSyncWorkflowStateSnapshotAttributes().GetState().GetExecutionInfo()
			if info == nil {
				info = art.GetSyncWorkflowStateMutationAttributes().GetStateMutation().GetExecutionInfo()
			}
			if info == nil || vt.GetTransitionCount() != 1 || info.LastRunningClock <= override.clock {
				return fmt.Errorf("expected fresh clock snapshot")
			}
			fmt.Printf("clock injection run=%s original=%d incoming=%d\n", a.RunId, info.LastRunningClock, override.clock)
			info.LastRunningClock = override.clock
		}
	}
	if hold {
		select {
		case <-gate:
			fmt.Printf("split release task=%d\n", task.SourceTaskId)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
func (g *activityFork) next(ctx context.Context, run string, version, count int64, path string) (*pb.ChasmNode, error) {
	select {
	case task := <-g.frames:
		if runningClockCase(os.Getenv("CLOCK_BOUNDARY")) {
			if count == 1 && g.firstStart == nil {
				g.firstStart = task
			} else if path == "Outcome" && g.firstClose == nil {
				g.firstClose = task
			}
		}
		a := task.GetSyncVersionedTransitionTaskAttributes()
		vt := task.GetVersionedTransition()
		if a.GetRunId() != run || vt.GetNamespaceFailoverVersion() != version || vt.GetTransitionCount() != count {
			return nil, fmt.Errorf("unexpected split transition %v for %s", vt, run)
		}
		art := a.GetVersionedTransitionArtifact()
		if path == "LastHeartbeat" && g.displaced(task) && (version == 2 || art.GetSyncWorkflowStateSnapshotAttributes() == nil) {
			base := art.GetSyncWorkflowStateMutationAttributes().GetExclusiveStartVersionedTransition()
			if base.GetNamespaceFailoverVersion() != version || base.GetTransitionCount() != count-1 {
				return nil, fmt.Errorf("unexpected displaced mutation base %v", base)
			}
			g.gap = count == 3
		}
		if path == "Outcome" && strings.HasPrefix(a.WorkflowId, "split-close-") && !strings.HasPrefix(a.WorkflowId, fmt.Sprintf("split-close-%d-", version)) && art.GetSyncWorkflowStateSnapshotAttributes() == nil {
			return nil, fmt.Errorf("winning close is not a full snapshot at %v", vt)
		}
		nodes := art.GetSyncWorkflowStateMutationAttributes().GetStateMutation().GetUpdatedChasmNodes()
		if snap := art.GetSyncWorkflowStateSnapshotAttributes(); snap != nil {
			nodes = snap.GetState().GetChasmNodes()
		}
		node := nodes[path]
		if node == nil || !proto.Equal(node.GetMetadata().GetLastUpdateVersionedTransition(), vt) {
			return nil, fmt.Errorf("wrong split node %s at %v", path, vt)
		}
		return node, nil
	case <-time.After(90 * time.Second):
		return nil, fmt.Errorf("missing split transition %d/%d", version, count)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func divergentActivity(ctx context.Context, active, standby *restoreCluster, name string, held *failoverActivity, move func(int, int64) error) error {
	id := "split-" + uuid.NewString()
	worker := held.poll.Identity
	s, err := active.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{Namespace: name, ActivityId: id, RequestId: uuid.NewString(), Identity: worker, ActivityType: &common.ActivityType{Name: "split"}, TaskQueue: held.poll.TaskQueue, StartToCloseTimeout: durationpb.New(4 * time.Minute), RequestEagerExecution: true})
	t := s.GetEagerActivityTask()
	if err != nil || t.GetActivityId() != id || len(t.GetTaskToken()) == 0 || t.GetActivityRunId() != s.GetRunId() {
		return fmt.Errorf("split start: %v", err)
	}
	run := uuid.MustParse(t.ActivityRunId)
	fmt.Printf("split run=%s\n", run)
	q := &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: t.ActivityRunId, IncludeHeartbeatDetails: true, IncludeOutcome: true}
	ack := func(target *restoreCluster) error {
		return waitForReplicationAcks(ctx, target.name, time.Time{}, time.Time{})
	}
	rows := func(cell *restoreCluster) (string, error) { return standaloneRows(ctx, "global_"+cell.name, run) }
	if _, err := active.activityRelay.forkActivity.next(ctx, t.ActivityRunId, 1, 1, ""); err != nil {
		return err
	}
	if err := ack(standby); err != nil {
		return err
	}
	payload := func(label string) *common.Payloads {
		return &common.Payloads{Payloads: []*common.Payload{{Data: []byte(label + "-" + t.ActivityRunId)}}}
	}
	beat := func(cell *restoreCluster, version, count int64, p *common.Payloads) (*pb.ChasmNode, error) {
		_, err := cell.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, Identity: worker, TaskToken: t.TaskToken, Details: p})
		if err != nil {
			return nil, err
		}
		return cell.activityRelay.forkActivity.next(ctx, t.ActivityRunId, version, count, "LastHeartbeat")
	}
	check := func(cell *restoreCluster, node *pb.ChasmNode, p *common.Payloads, count int64) (string, error) {
		d, err := cell.workflow.DescribeActivityExecution(ctx, q)
		i := d.GetInfo()
		if err != nil || i.GetRunId() != t.ActivityRunId || i.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || i.GetAttempt() != 1 || !proto.Equal(i.GetHeartbeatDetails(), p) || i.GetTotalHeartbeatCount() != count {
			return "", fmt.Errorf("%s split heartbeat %v: %v", cell.name, i, err)
		}
		r, err := rows(cell)
		if err != nil {
			return "", err
		}
		return r, checkOutboundRow(r, "LastHeartbeat", node)
	}
	for n, round := range []struct {
		loser, winner *restoreCluster
		owner         int
		old, new      int64
	}{{active, standby, 1, 1, 2}, {standby, active, 0, 2, 11}} {
		count := int64(n + 2)
		prior, err := rows(round.winner)
		if err != nil {
			return err
		}
		old := payload(fmt.Sprintf("lose-%d", round.old))
		losing, err := beat(round.loser, round.old, count, old)
		if err != nil {
			return err
		}
		if _, err := check(round.loser, losing, old, count-1); err != nil {
			return err
		}
		if got, err := rows(round.winner); err != nil || got != prior {
			return fmt.Errorf("held update escaped: %v", err)
		}
		if err := move(round.owner, round.new); err != nil {
			return err
		}
		p := payload(fmt.Sprintf("win-%d", round.new))
		node, err := beat(round.winner, round.new, count, p)
		if err != nil {
			return err
		}
		if err := ack(round.loser); err != nil {
			return err
		}
		before := map[*restoreCluster]string{}
		for _, cell := range []*restoreCluster{active, standby} {
			r, err := check(cell, node, p, count-1)
			if err != nil {
				return err
			}
			before[cell] = r
		}
		fmt.Printf("split winner version=%d count=%d durable on both before stale release\n", round.new, count)
		close(round.loser.activityRelay.forkActivity.release)
		if err := ack(round.winner); err != nil {
			return err
		}
		for cell, want := range before {
			got, err := check(cell, node, p, count-1)
			if err != nil || got != want {
				return fmt.Errorf("stale branch changed %s: %v", cell.name, err)
			}
		}
		fmt.Printf("split stale version=%d acknowledged with unchanged records\n", round.old)
	}
	result := payload("completed")
	_, err = active.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: t.TaskToken, Identity: worker, Result: result})
	if err != nil {
		return err
	}
	node, err := active.activityRelay.forkActivity.next(ctx, t.ActivityRunId, 11, 4, "Outcome")
	if err != nil {
		return err
	}
	if err := ack(standby); err != nil {
		return err
	}
	for _, cell := range []*restoreCluster{active, standby} {
		d, err := cell.workflow.DescribeActivityExecution(ctx, q)
		if err != nil || d.GetInfo().GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_COMPLETED || d.GetInfo().GetTotalHeartbeatCount() != 2 || !proto.Equal(d.GetOutcome().GetResult(), result) {
			return fmt.Errorf("%s split completion: %v %v", cell.name, d, err)
		}
		r, err := rows(cell)
		if err != nil {
			return err
		}
		if err := checkOutboundRow(r, "Outcome", node); err != nil {
			return err
		}
	}
	fmt.Println("split exact completion after two conflicts and stale deliveries")
	return nil
}
