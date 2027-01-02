package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// What became of an ambiguous start whose target closed before its run ID
// was recorded.
const (
	startPending   = "pending"   // kept, without a run ID
	startRecorded  = "recorded"  // bound to the run created by the lost call
	startDropped   = "dropped"   // removed, and not counted as an action
	startRecreated = "recreated" // bound to a second run for the same request
)

func SchedulerClosedTarget(original string) Scenario {
	return schedulerScenario(original, "scheduler_closed_target")
}

// Only Go closes targets, always before the retry is due. Every later owner
// finds a start with a result, but without a run ID.
func closedTargetResult(kind, owner string) string {
	switch {
	case kind == "success" || kind == "timeout" || kind == "retries" && owner == cluster.Rust:
		return startRecorded
	case owner == cluster.Rust:
		return startPending
	case kind == "deletion" || kind == "retention":
		return startRecreated
	default:
		return startDropped
	}
}

type closedTarget struct {
	env                           *Env
	kind, ns, id, root            string
	workflow, first, last, reused string
	state                         string
	start                         *schedulespb.BufferedStart
	result                        *schedulerpb.LastCompletionResult
	callback                      *callbackpb.CallbackState

	// keep exports the history of the closed run before it can be deleted.
	keep   bool
	export *historypb.History
}

func (t *closedTarget) target(queue string) resetWorkflow {
	return resetWorkflow{env: t.env, id: t.workflow, queue: queue}
}

func (t *closedTarget) current(ctx context.Context) (string, enumspb.WorkflowExecutionStatus, error) {
	desc, err := t.env.Client.DescribeWorkflowExecution(ctx, t.workflow, "")
	if err != nil {
		return "", 0, err
	}
	info := desc.GetWorkflowExecutionInfo()
	return info.GetExecution().GetRunId(), info.GetStatus(), nil
}

// load reads the scheduler rows. The result of the action must never change
// once it is known.
func (t *closedTarget) load(ctx context.Context) (*schedulespb.BufferedStart, int64, error) {
	ref, inv, result, err := schedulerCallbackRows(ctx, t.ns, t.id)
	if err != nil {
		return nil, 0, err
	}
	var key persistencepb.ChasmComponentRef
	if err := proto.Unmarshal(ref, &key); err != nil {
		return nil, 0, err
	}
	if t.root == "" {
		t.root = key.RunId
	}
	if key.RunId == "" || key.RunId != t.root || len(inv.BufferedStarts) > 1 {
		return nil, 0, fmt.Errorf("unexpected scheduler run or starts: %v %v", &key, inv)
	}
	if t.result != nil && !proto.Equal(t.result, result) {
		return nil, 0, fmt.Errorf("result changed from %v to %v", t.result, result)
	}
	_, root, err := schedulerRoot(ctx, t.ns, t.id, true)
	if err != nil {
		return nil, 0, err
	}
	if root.GetSchedule().GetState().GetRemainingActions() != 0 {
		return nil, 0, fmt.Errorf("unexpected action budget: %v", root)
	}
	if len(inv.BufferedStarts) == 0 {
		return nil, root.GetInfo().GetActionCount(), nil
	}
	return inv.BufferedStarts[0], root.GetInfo().GetActionCount(), nil
}

// check verifies the accounting, the recorded run and the executions of the
// expected state.
func (t *closedTarget) check(ctx context.Context, want string) error {
	start, actions, err := t.load(ctx)
	if err != nil {
		return err
	}
	wantActions, targets := int64(0), 1
	if t.kind == "retries" || t.kind == "reuse" {
		targets = 2
	}
	// Recording the original run does not bring its execution back.
	if (t.kind == "deletion" || t.kind == "retention") && want != startRecreated {
		targets = 0
	}
	switch want {
	case startPending:
		if !proto.Equal(t.start, start) {
			return fmt.Errorf("pending start changed from %v to %v", t.start, start)
		}
	case startDropped:
		if start != nil {
			return fmt.Errorf("waiting for a dropped start: %v", start)
		}
	case startRecorded, startRecreated:
		wantActions = 1
		if start.GetRunId() == "" || start.RequestId != t.start.RequestId || start.WorkflowId != t.workflow || start.StartTime == nil || !start.HasCallback || !proto.Equal(start.Completed, t.start.Completed) {
			return fmt.Errorf("waiting for a recorded run: %v", start)
		}
		if (start.RunId == t.first) != (want == startRecorded) {
			return fmt.Errorf("%s start has run %s, created %s", want, start.RunId, t.first)
		}
		if t.state == want && !proto.Equal(t.start, start) {
			return fmt.Errorf("recorded start changed from %v to %v", t.start, start)
		}
	}
	if actions != wantActions {
		return fmt.Errorf("%s start has %d actions, want %d", want, actions, wantActions)
	}
	if err := schedulerTargetCount(ctx, t.ns, t.id, targets); err != nil {
		return err
	}
	if t.kind == "reuse" {
		run, status, err := t.current(ctx)
		if err != nil || run != t.reused || status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return fmt.Errorf("reusing workflow %s is %s %s: %v", t.reused, run, status, err)
		}
	}
	if start != nil {
		t.start = start
	}
	t.state = want
	return nil
}

// duplicate delivers a second and different result with the original token.
func (t *closedTarget) duplicate(ctx context.Context) error {
	if err := replayCompletion(ctx, t.callback, t.start.RequestId); err != nil {
		return fmt.Errorf("duplicate callback: %w", err)
	}
	return t.check(ctx, t.state)
}

func failTarget(ctx context.Context, w resetWorkflow, run string) error {
	return w.sendCommands(ctx, run, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_FailWorkflowExecutionCommandAttributes{
			FailWorkflowExecutionCommandAttributes: &commandpb.FailWorkflowExecutionCommandAttributes{Failure: &failurepb.Failure{
				Message: "closed " + run, FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
					ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "ClosedTarget"},
				},
			}},
		},
	})
}

// seed lets Go create a target, lose the response and deliver the target's
// result before the retry. Only one target runs at a time.
func (t *closedTarget) seed(ctx context.Context, c schedulerpb.SchedulerServiceClient, req *schedulerpb.CreateFromMigrationStateRequest) error {
	t.ns, t.id = req.NamespaceId, req.State.SchedulerState.ScheduleId
	s := req.State.SchedulerState.Schedule
	s.State = &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: 1}
	action := s.Action.GetStartWorkflow()
	action.WorkflowType.Name = "completeWorkflow"
	input, err := converter.GetDefaultDataConverter().ToPayloads(t.id)
	if err != nil {
		return err
	}
	action.Input = input
	status := enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	switch t.kind {
	case "timeout":
		status = enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT
		action.WorkflowRunTimeout = durationpb.New(5 * time.Second)
	case "retries":
		status = enumspb.WORKFLOW_EXECUTION_STATUS_FAILED
		action.RetryPolicy = &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumInterval: durationpb.New(time.Second), BackoffCoefficient: 1, MaximumAttempts: 2}
	}
	if _, err := c.CreateFromMigrationState(ctx, req); err != nil {
		return err
	}
	if err := eventually(ctx, 20*time.Second, func() error {
		start, _, err := t.load(ctx)
		if err != nil || start.GetAttempt() != 2 || start.RunId != "" || start.BackoffTime == nil {
			return fmt.Errorf("waiting for a lost response: %v %v", start, err)
		}
		t.start, t.workflow = start, start.WorkflowId
		return nil
	}); err != nil {
		return err
	}
	if common.WorkflowIDToHistoryShard(t.ns, t.id, 4) == common.WorkflowIDToHistoryShard(t.ns, t.workflow, 4) {
		return fmt.Errorf("schedule and target %s share a shard", t.workflow)
	}
	if t.first, _, err = t.current(ctx); err != nil {
		return err
	}
	t.last = t.first
	if _, err := c.PatchSchedule(ctx, &schedulerpb.PatchScheduleRequest{NamespaceId: t.ns, FrontendRequest: &workflowservice.PatchScheduleRequest{
		Namespace: t.env.Namespace, ScheduleId: t.id, RequestId: uuid.NewString(), Patch: &schedulepb.SchedulePatch{Pause: "closed target handoff"},
	}}); err != nil {
		return err
	}
	w := t.target(action.TaskQueue.Name)
	switch t.kind {
	case "timeout":
	case "retries":
		if err := failTarget(ctx, w, t.first); err != nil {
			return err
		}
		if err := eventually(ctx, 10*time.Second, func() error {
			run, _, err := t.current(ctx)
			if err != nil || run == t.first {
				return fmt.Errorf("waiting for the retry of %s: %v", t.first, err)
			}
			t.last = run
			return nil
		}); err != nil {
			return err
		}
		if err := failTarget(ctx, w, t.last); err != nil {
			return err
		}
	default:
		result, err := converter.GetDefaultDataConverter().ToPayloads("completed:" + t.id)
		if err != nil {
			return err
		}
		if err := w.sendCommands(ctx, t.first, &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{Result: result},
			},
		}); err != nil {
			return err
		}
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		start, actions, err := t.load(ctx)
		if err != nil || actions != 0 || start.GetCompleted().GetStatus() != status || !start.HasCallback || start.RunId != "" || start.StartTime != nil || start.Attempt != 2 {
			return fmt.Errorf("waiting for an early %s: %v %v", status, start, err)
		}
		t.callback, err = drainCallback(ctx, t.ns, t.env.Client.GetWorkflow(ctx, t.workflow, t.last))
		if err != nil {
			return err
		}
		if err := verifySuccess(t.callback, 1); err != nil {
			return err
		}
		_, _, t.result, err = schedulerCallbackRows(ctx, t.ns, t.id)
		t.start, t.state = start, startPending
		return err
	}); err != nil {
		return err
	}
	if t.result.GetSuccess() == nil && t.result.GetFailure() == nil {
		return fmt.Errorf("missing result of %s", t.workflow)
	}
	if t.keep {
		if t.export, err = exportTarget(ctx, t.env, w.execution(t.first)); err != nil {
			return err
		}
	}
	switch t.kind {
	case "deletion":
		_, err = t.env.Client.WorkflowService().DeleteWorkflowExecution(ctx, &workflowservice.DeleteWorkflowExecutionRequest{
			Namespace: t.env.Namespace, WorkflowExecution: w.execution(t.first),
		})
	case "reuse":
		var run client.WorkflowRun
		run, err = t.env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: t.workflow, TaskQueue: "reuse-" + t.id, WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		}, "waiting")
		if err == nil {
			t.reused = run.GetRunID()
		}
	}
	return err
}

// settle waits for the retry under a new owner.
func (t *closedTarget) settle(ctx context.Context, owner string) error {
	want := closedTargetResult(t.kind, owner)
	wait := max(0, time.Until(t.start.BackoffTime.AsTime())) + 60*time.Second
	if err := eventually(ctx, wait, func() error {
		if owner == cluster.Rust {
			proven, refused, err := t.env.Cluster.SchedulerReconciled(t.start.RequestId)
			if err != nil {
				return err
			}
			if want == startPending && (proven != 0 || refused == 0) || want == startRecorded && (proven != 1 || refused != 0) {
				return fmt.Errorf("waiting for a %s decision: proven=%d refused=%d", want, proven, refused)
			}
		}
		return t.check(ctx, want)
	}); err != nil {
		return err
	}
	if want != startRecreated {
		return nil
	}
	// The second run is real work. Its result arrives with the same request
	// ID and has to be ignored.
	run := t.start.RunId
	if err := failTarget(ctx, t.target("sentinel-test"), run); err != nil {
		return err
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		cb, err := drainCallback(ctx, t.ns, t.env.Client.GetWorkflow(ctx, t.workflow, run))
		if err != nil {
			return err
		}
		return verifySuccess(cb, 1)
	}); err != nil {
		return err
	}
	return t.check(ctx, startRecreated)
}

// describe checks the public view after the last handover.
func (t *closedTarget) describe(ctx context.Context, c schedulerpb.SchedulerServiceClient) error {
	desc, err := c.DescribeSchedule(ctx, &schedulerpb.DescribeScheduleRequest{NamespaceId: t.ns, FrontendRequest: &workflowservice.DescribeScheduleRequest{Namespace: t.env.Namespace, ScheduleId: t.id}})
	if err != nil {
		return err
	}
	info := desc.GetFrontendResponse().GetInfo()
	recent := info.GetRecentActions()
	if t.state == startDropped {
		if info.GetActionCount() != 0 || len(recent) != 0 || len(info.GetRunningWorkflows()) != 0 {
			return fmt.Errorf("dropped action is visible: %v", info)
		}
		return nil
	}
	if info.GetActionCount() != 1 || len(recent) != 1 || len(info.GetRunningWorkflows()) != 0 ||
		recent[0].GetStartWorkflowResult().GetRunId() != t.start.RunId || recent[0].GetStartWorkflowStatus() != t.start.Completed.Status {
		return fmt.Errorf("expected one closed action %v: %v", t.start, info)
	}
	return nil
}

func restartFrontendWithoutHistory(ctx context.Context, env *Env) error {
	for _, service := range []string{"history", "frontend"} {
		if service == "history" && env.Cluster.PIDs()["history"] == 0 {
			continue
		}
		if err := env.Cluster.StopService(service); err != nil {
			return err
		}
	}
	return env.Cluster.StartService(ctx, "frontend")
}

// checkClosedTargets hands five ambiguous starts from Go to the selected
// owner, to a second process of it, and back to Go. Owners never overlap.
func checkClosedTargets(ctx context.Context, env *Env, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, request func(string) *schedulerpb.CreateFromMigrationStateRequest) error {
	var targets []*closedTarget
	// Deletion waits for a queue checkpoint, so it goes first. The timeout
	// leaves an unused workflow task behind, so it goes last.
	for _, kind := range []string{"deletion", "reuse", "success", "retries", "timeout"} {
		targets = append(targets, &closedTarget{env: env, kind: kind})
	}
	env.Cluster.LoseStartResponse = true
	err := run(cluster.Go, func(c schedulerpb.SchedulerServiceClient) error {
		for _, t := range targets {
			if err := t.seed(ctx, c, request(t.kind)); err != nil {
				return fmt.Errorf("%s: %w", t.kind, err)
			}
		}
		for _, t := range targets {
			if err := eventually(ctx, time.Minute, func() error { return t.check(ctx, startPending) }); err != nil {
				return fmt.Errorf("%s: %w", t.kind, err)
			}
		}
		return nil
	})
	env.Cluster.LoseStartResponse = false
	if err != nil {
		return fmt.Errorf("seed: %w", err)
	}
	for phase, owner := range []string{original, original, cluster.Go} {
		if phase == 2 {
			// Every retry is overdue now, and Go sends it while History starts.
			// It never repeats a failed one, because it arms no timer for a start
			// that already has a result. A Frontend that saw the previous History
			// stop is still waiting to reconnect and would fail it.
			if err := restartFrontendWithoutHistory(ctx, env); err != nil {
				return fmt.Errorf("phase %d: %w", phase, err)
			}
		}
		err := run(owner, func(c schedulerpb.SchedulerServiceClient) error {
			for _, t := range targets {
				if phase == 0 && !time.Now().Before(t.start.BackoffTime.AsTime()) {
					return fmt.Errorf("%s: retry was due before the handover", t.kind)
				}
				// A refused start may be retried as soon as its owner changes.
				if t.state != startPending || phase == 0 {
					if err := t.check(ctx, t.state); err != nil {
						return fmt.Errorf("%s handover: %w", t.kind, err)
					}
					if err := t.duplicate(ctx); err != nil {
						return fmt.Errorf("%s handover: %w", t.kind, err)
					}
				}
			}
			for _, t := range targets {
				from := t.state
				if from == startPending {
					if err := t.settle(ctx, owner); err != nil {
						return fmt.Errorf("%s: %w", t.kind, err)
					}
				}
				if err := t.duplicate(ctx); err != nil {
					return fmt.Errorf("%s: %w", t.kind, err)
				}
				if phase == 2 {
					if err := t.describe(ctx, c); err != nil {
						return fmt.Errorf("%s: %w", t.kind, err)
					}
				}
				fmt.Printf("scheduler closed target=%s owner=%s phase=%d from=%s to=%s created=%s recorded=%s result=%s\n",
					t.kind, owner, phase, from, t.state, t.first, t.start.RunId, t.start.Completed.Status)
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("phase %d (%s): %w", phase, owner, err)
		}
	}
	return nil
}
