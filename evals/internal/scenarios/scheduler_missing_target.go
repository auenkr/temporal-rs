package scenarios

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const missingTargetPrefix = "chain-buffer-fresh-"

// SchedulerMissingTarget asks which starts without a target may still be sent.
// Each schedule has a running leader and one waiting start, so the scenario
// picks the owner that makes the start sendable. Owners never overlap, except
// in the stale owner case.
func SchedulerMissingTarget(original string) Scenario {
	return schedulerScenario(original, "scheduler_missing_target")
}

// Rust writes a row before a start becomes sendable, and uses it up before the
// only call. Go knows nothing about this table.
const permitTable = `CREATE TABLE eval_scheduler_permit (
	namespace_id text NOT NULL, schedule_id text NOT NULL, schedule_run text NOT NULL, request_id text NOT NULL,
	target_id text NOT NULL, source_shard integer NOT NULL, source_range bigint NOT NULL, source_version bigint NOT NULL,
	state text NOT NULL CHECK (state IN ('fresh','issued','settled','retired')),
	issued_range bigint, issued_version bigint, generation text, request_digest bytea, target_run text,
	PRIMARY KEY (namespace_id, schedule_id, schedule_run, request_id),
	CHECK (state<>'fresh' OR request_digest IS NULL), CHECK (state<>'issued' OR request_digest IS NOT NULL),
	CHECK (state='settled' OR target_run IS NULL));`

// The result of each case once the selected owner has handled it. Go sends
// every start again that has no recorded run. Rust leaves it pending if it
// cannot show that the start was never sent, and history cannot prove the run.
var missingTargetCases = []struct {
	kind, rust, golang string
}{
	// Made sendable by Rust, but Go owned the shard before Rust could send it.
	{"gap", startPending, startRecorded},
	// Made sendable by Go, which never writes down whether it also sent it.
	{"goready", startPending, startRecorded},
	// Sent, and the response was lost.
	{"lost", startRecorded, startRecorded},
	// Lost in the same way, then the target was deleted.
	{"deleted", startPending, startRecreated},
	// Lost in the same way, then another workflow took the ID.
	{"reuse", startPending, startDropped},
	// Lost in the same way, then the target closed and its retention expired.
	{"expired", startPending, startRecreated},
	// The process stopped before it used the permit.
	{"blocked", startRecorded, startRecorded},
	// The process stopped after it used the permit and before the call.
	{"issued", startPending, startRecorded},
	{"plain", startRecorded, startRecorded},
	// Another workflow has the ID before the first call.
	{"occupied", startDropped, startDropped},
	// A paused owner resumes after its successor has taken over.
	{"stale", startRecorded, startRecorded},
}

type missingTarget struct {
	env           *Env
	kind, ns, id  string
	rust, golang  string
	leader, start *schedulespb.BufferedStart
	first         string // created by the first call, if the scenario saw it
	exists        bool   // whether that run is still stored
	foreign       string // other workflow with the same ID
	reused        string // request ID to repeat under the existing schedule ID
	earlier       int    // targets of a deleted schedule with the same ID
	state         string
	recorded      *schedulespb.BufferedStart
}

// finish closes one run through its first workflow task. Rust cannot signal a
// workflow with a completion callback. Other runs in the queue are left open.
func (t *missingTarget) finish(ctx context.Context, queue, workflowID, run string) error {
	result, err := converter.GetDefaultDataConverter().ToPayloads("finished:" + workflowID)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	api := t.env.Client.WorkflowService()
	for {
		task, err := api.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: t.env.Namespace, Identity: "missing-target",
			TaskQueue: &taskqueuepb.TaskQueue{Name: queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		})
		if err != nil {
			return fmt.Errorf("%s: poll %s for %s: %w", t.kind, queue, run, err)
		}
		if len(task.GetTaskToken()) == 0 {
			continue
		}
		found := task.GetWorkflowExecution().GetRunId() == run
		var commands []*commandpb.Command
		if found {
			commands = []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{Result: result},
				},
			}}
		}
		if _, err := api.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: t.env.Namespace, Identity: "missing-target", TaskToken: task.TaskToken, Commands: commands,
		}); err != nil {
			return fmt.Errorf("%s: complete %s: %w", t.kind, task.GetWorkflowExecution(), err)
		}
		if found {
			return nil
		}
	}
}

func (t *missingTarget) want(owner string) string {
	if owner == cluster.Rust {
		return t.rust
	}
	return t.golang
}

// seed imports a leader that Go sends at once, and a start that waits for it.
func (t *missingTarget) seed(ctx context.Context, c schedulerpb.SchedulerServiceClient, migrate func(string) *schedulerpb.CreateFromMigrationStateRequest) error {
	now := time.Now().UTC().Truncate(time.Second)
	var req *schedulerpb.CreateFromMigrationStateRequest
	for {
		if t.reused == "" {
			t.id = missingTargetPrefix + t.kind + "-" + uuid.NewString()
		} else {
			// Only the time in the target ID can select another shard.
			now = now.Add(-time.Second)
		}
		req = migrate(t.id)
		t.ns, t.id = req.NamespaceId, req.State.SchedulerState.ScheduleId
		target := req.State.SchedulerState.Schedule.Action.GetStartWorkflow().WorkflowId
		starts := make([]*schedulespb.BufferedStart, 2)
		for n := range starts {
			at := now.Add(time.Duration(n-2) * time.Second)
			starts[n] = &schedulespb.BufferedStart{
				Manual: true, OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
				ActualTime: timestamppb.New(at), NominalTime: timestamppb.New(at), DesiredTime: timestamppb.New(at),
				RequestId:  "sched-" + uuid.NewString() + "-" + uuid.NewString(),
				WorkflowId: target + "-" + at.Format(time.RFC3339),
			}
		}
		if t.reused != "" {
			starts[1].RequestId = t.reused
		}
		starts[0].Attempt, starts[1].Attempt = 1, -1
		t.leader, t.start = starts[0], starts[1]
		if common.WorkflowIDToHistoryShard(t.ns, t.id, 4) != common.WorkflowIDToHistoryShard(t.ns, t.start.WorkflowId, 4) {
			break
		}
	}
	s := req.State.SchedulerState.Schedule
	s.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE
	action := s.Action.GetStartWorkflow()
	action.WorkflowType.Name = "completeWorkflow"
	// Each leader has its own queue, so one of them can be closed at a time.
	queue := action.TaskQueue.Name
	action.TaskQueue.Name = "leader-" + t.id
	input, err := converter.GetDefaultDataConverter().ToPayloads(t.id)
	if err != nil {
		return err
	}
	action.Input = input
	req.State.InvokerState.LastProcessedTime = timestamppb.New(now)
	req.State.InvokerState.BufferedStarts = []*schedulespb.BufferedStart{t.leader, t.start}
	if _, err := c.CreateFromMigrationState(ctx, req); err != nil {
		return err
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		leader, start, _, err := t.load(ctx)
		if err != nil || leader.GetRunId() == "" || start.GetAttempt() != -1 {
			return fmt.Errorf("waiting for the leader: %v %v %v", leader, start, err)
		}
		t.leader, t.start = leader, start
		return nil
	}); err != nil {
		return err
	}
	root, _, _, err := t.rows(ctx)
	if err != nil {
		return err
	}
	replacement := proto.Clone(root.Schedule).(*schedulepb.Schedule)
	replacement.Action.GetStartWorkflow().TaskQueue.Name = queue
	if _, err := c.UpdateSchedule(ctx, &schedulerpb.UpdateScheduleRequest{NamespaceId: t.ns, FrontendRequest: &workflowservice.UpdateScheduleRequest{
		Namespace: t.env.Namespace, ScheduleId: t.id, RequestId: uuid.NewString(), Schedule: replacement,
		ConflictToken: binary.LittleEndian.AppendUint64(nil, uint64(root.ConflictToken)),
	}}); err != nil {
		return err
	}
	leader, start, _, err := t.load(ctx)
	if err != nil || !proto.Equal(leader, t.leader) || !proto.Equal(start, t.start) {
		return fmt.Errorf("update changed the starts: %v %v %v", leader, start, err)
	}
	return nil
}

// rows reads the current run only. A deleted schedule with the same ID is kept
// for a while.
func (t *missingTarget) rows(ctx context.Context) (*schedulerpb.SchedulerState, *schedulerpb.InvokerState, *schedulerpb.LastCompletionResult, error) {
	root, inv, last := &schedulerpb.SchedulerState{}, &schedulerpb.InvokerState{}, &schedulerpb.LastCompletionResult{}
	out, err := executionRows(ctx, t.ns, t.id, "", `SELECT 'x'||encode(r.data,'hex'),'x'||encode(i.data,'hex'),'x'||coalesce(encode(l.data,'hex'),'')
		FROM current_chasm_executions c
		JOIN chasm_node_maps r ON r.shard_id=c.shard_id AND r.namespace_id=c.namespace_id AND r.workflow_id=c.business_id AND r.run_id=c.run_id
		JOIN chasm_node_maps i ON i.shard_id=r.shard_id AND i.namespace_id=r.namespace_id AND i.workflow_id=r.workflow_id AND i.run_id=r.run_id
		JOIN chasm_node_maps l ON l.shard_id=r.shard_id AND l.namespace_id=r.namespace_id AND l.workflow_id=r.workflow_id AND l.run_id=r.run_id
		WHERE c.namespace_id=uuid_send(:'ns'::uuid) AND c.business_id=:'wid' AND octet_length(r.chasm_path)=0
		AND i.chasm_path=convert_to('Invoker','UTF8') AND l.chasm_path=convert_to('LastCompletionResult','UTF8');`)
	if err != nil {
		return nil, nil, nil, err
	}
	fields := strings.Fields(out)
	if len(fields) != 3 {
		return nil, nil, nil, fmt.Errorf("%s: unexpected schedule rows %.400q", t.kind, out)
	}
	for n, m := range []proto.Message{root, inv, last} {
		data, err := hex.DecodeString(fields[n][1:])
		if err != nil {
			return nil, nil, nil, err
		}
		if err := proto.Unmarshal(data, m); err != nil {
			return nil, nil, nil, err
		}
	}
	return root, inv, last, nil
}

func (t *missingTarget) load(ctx context.Context) (leader, start *schedulespb.BufferedStart, actions int64, err error) {
	root, inv, _, err := t.rows(ctx)
	if err != nil {
		return nil, nil, 0, err
	}
	for _, b := range inv.BufferedStarts {
		switch b.RequestId {
		case t.leader.RequestId:
			leader = b
		case t.start.RequestId:
			start = b
		default:
			return nil, nil, 0, fmt.Errorf("unexpected start %v", b)
		}
	}
	return leader, start, root.GetInfo().GetActionCount(), nil
}

// current returns the newest run of the target ID.
func (t *missingTarget) current(ctx context.Context) (string, error) {
	desc, err := t.env.Client.DescribeWorkflowExecution(ctx, t.start.WorkflowId, "")
	if err != nil {
		return "", err
	}
	return desc.GetWorkflowExecutionInfo().GetExecution().GetRunId(), nil
}

// ready closes the leader, which makes the waiting start sendable.
func (t *missingTarget) ready(ctx context.Context) error {
	return t.finish(ctx, "leader-"+t.id, t.leader.WorkflowId, t.leader.RunId)
}

// readyBlocked also waits until the owner has refused to send the start.
func (t *missingTarget) readyBlocked(ctx context.Context) error {
	if err := t.ready(ctx); err != nil {
		return err
	}
	return eventually(ctx, 45*time.Second, func() error {
		leader, start, actions, err := t.load(ctx)
		if err != nil || leader.GetCompleted() == nil || start.GetAttempt() != 1 || start.RunId != "" || actions != 1 {
			return fmt.Errorf("%s: waiting for a sendable start: %v %v %v", t.kind, leader, start, err)
		}
		if !t.env.Cluster.SchedulerDispatchBlocked(t.start.RequestId, t.start.WorkflowId) {
			return fmt.Errorf("%s: waiting for the dispatch barrier", t.kind)
		}
		return schedulerTargetCount(ctx, t.ns, t.id, 1)
	})
}

// dropped waits until a target exists whose response was lost.
func (t *missingTarget) dropped(ctx context.Context) error {
	return eventually(ctx, 45*time.Second, func() error {
		run, err := t.current(ctx)
		if err != nil {
			return fmt.Errorf("%s: %w", t.kind, err)
		}
		if !t.env.Cluster.SchedulerReplyDropped(t.start.RequestId, t.start.WorkflowId, run) {
			return fmt.Errorf("%s: waiting for a lost reply of %s", t.kind, run)
		}
		t.first, t.exists = run, true
		return t.check(ctx, startPending)
	})
}

// check compares the start, the accounting and the executions.
func (t *missingTarget) check(ctx context.Context, want string) error {
	_, start, actions, err := t.load(ctx)
	if err != nil {
		return err
	}
	wantActions, targets := int64(1), 2
	switch want {
	case startPending:
		if start.GetAttempt() != 1 || start.RunId != "" || start.StartTime != nil {
			return fmt.Errorf("%s: want a pending start, got %v", t.kind, start)
		}
		// Only the leader is left if the target was deleted or never sent.
		if !t.exists && t.foreign == "" {
			targets = 1
		}
	case startDropped:
		if start != nil {
			return fmt.Errorf("%s: want a dropped start, got %v", t.kind, start)
		}
	case startRecorded, startRecreated:
		wantActions = 2
		if start.GetRunId() == "" || start.WorkflowId != t.start.WorkflowId || start.StartTime == nil || !start.HasCallback {
			return fmt.Errorf("%s: waiting for a recorded run: %v", t.kind, start)
		}
		if t.first != "" && (start.RunId == t.first) != (want == startRecorded) {
			return fmt.Errorf("%s: %s start has run %s, created %s", t.kind, want, start.RunId, t.first)
		}
		run, err := t.current(ctx)
		if err != nil || run != start.RunId {
			return fmt.Errorf("%s: recorded run %s, current %s: %v", t.kind, start.RunId, run, err)
		}
		if t.recorded != nil && !proto.Equal(t.recorded, start) {
			return fmt.Errorf("%s: recorded start changed from %v to %v", t.kind, t.recorded, start)
		}
	}
	if actions != wantActions {
		return fmt.Errorf("%s: %s start has %d actions, want %d", t.kind, want, actions, wantActions)
	}
	if err := schedulerTargetCount(ctx, t.ns, t.id, t.earlier+targets); err != nil {
		return fmt.Errorf("%s: %w", t.kind, err)
	}
	if t.foreign != "" {
		if run, err := t.current(ctx); err != nil || run != t.foreign {
			return fmt.Errorf("%s: other workflow %s was replaced by %s: %v", t.kind, t.foreign, run, err)
		}
	}
	if want == startRecorded || want == startRecreated {
		t.recorded = start
	}
	return nil
}

// refused checks why this Rust process did not send a pending start.
func (t *missingTarget) refused() error {
	cl, req := t.env.Cluster, t.start.RequestId
	switch t.kind {
	case "gap", "goready":
		reason := map[string]string{"gap": "gap", "goready": "unwitnessed"}[t.kind]
		if !cl.SchedulerPermitRefused(req, reason) {
			return fmt.Errorf("%s: waiting for a %s refusal", t.kind, reason)
		}
	case "deleted", "reuse", "issued":
		proven, refused, err := cl.SchedulerReconciled(req)
		if err != nil || proven != 0 || refused == 0 {
			return fmt.Errorf("%s: waiting for an unproven target: proven=%d refused=%d %v", t.kind, proven, refused, err)
		}
	}
	// The early result keeps an expired start from reaching the dispatcher.
	return nil
}

func (t *missingTarget) settle(ctx context.Context, owner, want string) error {
	if err := eventually(ctx, 60*time.Second, func() error {
		if want == startPending && owner == cluster.Rust {
			if err := t.refused(); err != nil {
				return err
			}
		}
		return t.check(ctx, want)
	}); err != nil {
		return err
	}
	t.state = want
	return nil
}

func (t *missingTarget) occupy(ctx context.Context) error {
	return eventually(ctx, 20*time.Second, func() error {
		run, err := t.env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: t.start.WorkflowId, TaskQueue: "foreign-" + t.id, WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		}, "waiting")
		if err == nil {
			t.foreign = run.GetRunID()
		}
		return err
	})
}

// forceDelete removes the target without a result for the scheduler.
func (t *missingTarget) forceDelete(ctx context.Context) error {
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	reply, err := historyservice.NewHistoryServiceClient(conn).ForceDeleteWorkflowExecution(ctx, &historyservice.ForceDeleteWorkflowExecutionRequest{
		NamespaceId: t.ns, Request: &adminservice.DeleteWorkflowExecutionRequest{Execution: &commonpb.WorkflowExecution{WorkflowId: t.start.WorkflowId, RunId: t.first}},
	})
	if err != nil || len(reply.GetResponse().GetWarnings()) != 0 {
		return fmt.Errorf("%s: force delete: %v %v", t.kind, reply, err)
	}
	t.exists = false
	return schedulerTargetCount(ctx, t.ns, t.id, 1)
}

// expire closes the target under a short retention. The run has to outlive this
// owner, because Go would send the start again as soon as it is gone.
func (t *missingTarget) expire(ctx context.Context, retention *durationpb.Duration) error {
	if err := setRetention(ctx, t.env, durationpb.New(45*time.Second)); err != nil {
		return err
	}
	if err := t.finish(ctx, "sentinel-test", t.start.WorkflowId, t.first); err != nil {
		return err
	}
	if err := eventually(ctx, 45*time.Second, func() error {
		_, start, _, err := t.load(ctx)
		if err != nil || start.GetCompleted() == nil || start.RunId != "" {
			return fmt.Errorf("expired: waiting for an early result: %v %v", start, err)
		}
		return nil
	}); err != nil {
		return err
	}
	t.exists = false
	return setRetention(ctx, t.env, retention)
}

// takeOver replaces an owner that holds a successful reply. The successor has
// to find the same run, and the late write of the first owner has to fail.
func (t *missingTarget) takeOver(ctx context.Context, owner string) error {
	if err := eventually(ctx, 45*time.Second, func() error {
		run, err := t.current(ctx)
		if err != nil {
			return err
		}
		if !t.env.Cluster.SchedulerReplyHeld(t.start.RequestId, t.start.WorkflowId, run) {
			return fmt.Errorf("stale: waiting for a held reply of %s", run)
		}
		t.first, t.exists = run, true
		return t.check(ctx, startPending)
	}); err != nil {
		return err
	}
	if err := t.env.Cluster.ReplaceHeldHistory(ctx, owner, t.start.RequestId, t.start.WorkflowId, t.first, func() error {
		return t.check(ctx, startPending)
	}); err != nil {
		return err
	}
	return t.env.Cluster.ReleaseSchedulerReply()
}

// ownerPhases returns a function that runs one owner with at most one fault.
func ownerPhases(ctx context.Context, env *Env, label string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error) func(string, string, *bool, func(schedulerpb.SchedulerServiceClient) error) error {
	first := true
	return func(name, owner string, fault *bool, check func(schedulerpb.SchedulerServiceClient) error) error {
		if fault != nil {
			*fault = true
			defer func() { *fault = false }()
		}
		if !first {
			// A Frontend that saw the previous History stop is still waiting to
			// reconnect. It would fail the first call, which is then ambiguous.
			if err := restartFrontendWithoutHistory(ctx, env); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		}
		first = false
		if err := run(owner, func(c schedulerpb.SchedulerServiceClient) error {
			if err := eventually(ctx, 30*time.Second, func() error {
				_, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
				return err
			}); err != nil {
				return err
			}
			return check(c)
		}); err != nil {
			return fmt.Errorf("%s (%s): %w", name, owner, err)
		}
		fmt.Printf("scheduler %s phase=%s owner=%s\n", label, name, owner)
		return nil
	}
}

func checkMissingTargets(ctx context.Context, env *Env, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, migrate func(string) *schedulerpb.CreateFromMigrationStateRequest) error {
	desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	retention := desc.GetConfig().GetWorkflowExecutionRetentionTtl()
	targets := map[string]*missingTarget{}
	for _, c := range missingTargetCases {
		targets[c.kind] = &missingTarget{env: env, kind: c.kind, rust: c.rust, golang: c.golang}
	}
	each := func(f func(*missingTarget) error, kinds ...string) error {
		for _, kind := range kinds {
			if err := f(targets[kind]); err != nil {
				return err
			}
		}
		return nil
	}
	cl := env.Cluster
	defer func() {
		cl.SchedulerPermit, cl.BlockSchedulerDispatch, cl.DropSchedulerReply, cl.HoldSchedulerReply = false, false, false, false
	}()
	if original == cluster.Rust {
		if _, err := executionRows(ctx, desc.GetNamespaceInfo().GetId(), "", "", permitTable); err != nil {
			return err
		}
		cl.SchedulerPermit = true
	}
	phase := ownerPhases(ctx, env, "missing target", run)
	blocked := func(t *missingTarget) error { return t.readyBlocked(ctx) }
	dropped := func(t *missingTarget) error { return t.dropped(ctx) }
	ready := func(t *missingTarget) error { return t.ready(ctx) }

	if err := phase("seed", cluster.Go, nil, func(c schedulerpb.SchedulerServiceClient) error {
		for _, k := range missingTargetCases {
			if err := targets[k.kind].seed(ctx, c, migrate); err != nil {
				return fmt.Errorf("%s: %w", k.kind, err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := phase("ready", original, &cl.BlockSchedulerDispatch, func(schedulerpb.SchedulerServiceClient) error {
		return each(blocked, "gap")
	}); err != nil {
		return err
	}
	if err := phase("between", cluster.Go, &cl.BlockSchedulerDispatch, func(schedulerpb.SchedulerServiceClient) error {
		return each(blocked, "goready")
	}); err != nil {
		return err
	}
	if err := phase("lose", original, &cl.DropSchedulerReply, func(schedulerpb.SchedulerServiceClient) error {
		// Its target is the first one in the queue for a Rust owner.
		expired := targets["expired"]
		if err := expired.ready(ctx); err != nil {
			return err
		}
		if err := expired.dropped(ctx); err != nil {
			return err
		}
		if err := expired.expire(ctx, retention); err != nil {
			return err
		}
		lost := []string{"lost", "deleted", "reuse"}
		if err := each(ready, lost...); err != nil {
			return err
		}
		if original == cluster.Go {
			// Go sends these two as well, and loses the replies.
			return each(dropped, append(lost, "gap", "goready")...)
		}
		if err := each(dropped, lost...); err != nil {
			return err
		}
		return each(func(t *missingTarget) error { return t.settle(ctx, original, startPending) }, "gap", "goready")
	}); err != nil {
		return err
	}
	if err := phase("lost", original, &cl.BlockSchedulerDispatch, func(schedulerpb.SchedulerServiceClient) error {
		for _, kind := range []string{"deleted", "reuse"} {
			if err := targets[kind].forceDelete(ctx); err != nil {
				return err
			}
		}
		if err := targets["reuse"].occupy(ctx); err != nil {
			return err
		}
		if err := each(blocked, "blocked", "issued"); err != nil {
			return err
		}
		return eventually(ctx, 2*time.Minute, func() error {
			return each(func(t *missingTarget) error {
				t.state = startPending
				return t.check(ctx, startPending)
			}, "lost", "deleted", "reuse", "expired", "blocked", "issued")
		})
	}); err != nil {
		return err
	}
	// Everything except the last case is settled by a single owner.
	settled := []string{"gap", "goready", "lost", "deleted", "reuse", "expired", "blocked", "issued", "plain", "occupied"}
	verify := func(owner string) error {
		return each(func(t *missingTarget) error {
			from := t.state
			if err := t.settle(ctx, owner, t.want(owner)); err != nil {
				return err
			}
			if t.recorded != nil && t.first == "" {
				t.first = t.recorded.RunId
			}
			fmt.Printf("scheduler missing target=%s owner=%s from=%q to=%s created=%q recorded=%q\n", t.kind, owner, from, t.state, t.first, t.recorded.GetRunId())
			return nil
		}, settled...)
	}
	if err := phase("resolve", original, nil, func(schedulerpb.SchedulerServiceClient) error {
		if err := targets["occupied"].occupy(ctx); err != nil {
			return err
		}
		if err := each(ready, "plain", "occupied"); err != nil {
			return err
		}
		return verify(original)
	}); err != nil {
		return err
	}
	// Also repeats every refusal in a new process.
	if err := phase("stale", original, &cl.HoldSchedulerReply, func(schedulerpb.SchedulerServiceClient) error {
		if err := each(ready, "stale"); err != nil {
			return err
		}
		if err := targets["stale"].takeOver(ctx, original); err != nil {
			return err
		}
		settled = append(settled, "stale")
		return verify(original)
	}); err != nil {
		return err
	}
	// Go sends every start that Rust refused. Handing these schedules back is
	// only safe once an operator has resolved them.
	return phase("return", cluster.Go, nil, func(schedulerpb.SchedulerServiceClient) error { return verify(cluster.Go) })
}
