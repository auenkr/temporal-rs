package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/protobuf/proto"
)

const drainRunTimeout = 60 * time.Second

func duplicateTermination() bool {
	return os.Getenv("SCHEDULER_DUPLICATE_TERMINATION") == "true"
}

func blockerHistory(ctx context.Context, env *Env, run client.WorkflowRun) (*historypb.History, error) {
	events := env.Client.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	history := &historypb.History{}
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			return nil, err
		}
		history.Events = append(history.Events, event)
	}
	return history, nil
}

func SchedulerToWorkflowDrain(owner string) Scenario {
	return schedulerScenario(owner, "scheduler_to_workflow_drain")
}

func drainCallback(ctx context.Context, ns string, w client.WorkflowRun) (*callbackpb.CallbackState, error) {
	rows, err := callbackRows(ctx, ns, w)
	if err != nil {
		return nil, err
	}
	return decodeCallback(rows["Callbacks#"+w.GetID()+"-0"])
}

func awaitDrainRegistration(ctx context.Context, ns, id string, w client.WorkflowRun, i *schedulerpb.InvokerState) error {
	return eventually(ctx, 30*time.Second, func() error {
		cb, err := drainCallback(ctx, ns, w)
		if err != nil || cb.GetStatus() != callbackpb.CALLBACK_STATUS_STANDBY || cb.Attempt != 0 || cb.RequestId != w.GetID() {
			return fmt.Errorf("waiting for standby callback %v %v", cb, err)
		}
		raw, key, err := chasm.UnpackNexusCallbackToken(cb.GetCallback().GetNexus().GetHeader()["temporal-callback-token"])
		if err != nil {
			return err
		}
		var ref persistencepb.ChasmComponentRef
		if err := proto.Unmarshal(raw, &ref); err != nil {
			return err
		}
		old, _, err := migrationRows(ctx, ns, id)
		if err != nil || old == "" || ref.NamespaceId != ns || ref.BusinessId != id || strings.ReplaceAll(ref.RunId, "-", "") != old || key != w.GetID() {
			return fmt.Errorf("wrong callback reference %v %v", &ref, err)
		}
		return verifyInvoker(ctx, ns, id, i)
	})
}

// V1 watches the running workflow independently of the old CHASM callback.
func awaitWatcher(ctx context.Context, env *Env, wid, target string) error {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	events := env.Client.GetWorkflowHistory(ctx, wid, "", true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		e, err := events.Next()
		if err != nil {
			return fmt.Errorf("waiting for watcher of %s: %w", target, err)
		}
		a := e.GetActivityTaskScheduledEventAttributes()
		if a == nil || !strings.Contains(a.GetActivityType().GetName(), "WatchWorkflow") {
			continue
		}
		var req schedulespb.WatchWorkflowRequest
		if err := converter.GetDefaultDataConverter().FromPayloads(a.Input, &req); err != nil {
			return err
		}
		if req.LongPoll && req.GetExecution().GetWorkflowId() == target {
			fmt.Printf("reverse watcher target=%s event=%d\n", target, e.EventId)
			return nil
		}
	}
	return fmt.Errorf("missing watcher of %s", target)
}

func drainReverse(ctx context.Context, env *Env, ns, id, legacy, old string, closed *schedulerpb.SchedulerState, i *schedulerpb.InvokerState, outcome enumspb.WorkflowExecutionStatus, caller string) error {
	wid := "temporal-sys-scheduler:" + id
	block := i.BufferedStarts[0]
	w := env.Client.GetWorkflow(ctx, block.WorkflowId, block.RunId)
	if err := schedulerTargetCount(ctx, ns, id, 0); err != nil {
		return err
	}
	blocker := resetWorkflow{env: env, id: block.WorkflowId, queue: block.WorkflowId}
	var failure *failurepb.Failure
	var deadline time.Time
	deliveryWait := 30 * time.Second
	terminationReason := "terminated blocker " + block.RunId
	terminationDetails := "termination details"
	var winner string
	terminate := func() error {
		return env.Client.TerminateWorkflow(ctx, block.WorkflowId, block.RunId, terminationReason, terminationDetails, block.RunId)
	}
	switch outcome {
	case enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED:
		failure = &failurepb.Failure{Message: "operation terminated", FailureInfo: &failurepb.Failure_TerminatedFailureInfo{TerminatedFailureInfo: &failurepb.TerminatedFailureInfo{}}}
		if raceTermination() {
			var err error
			winner, err = raceBlocker(ctx, ns, env.Namespace, w, caller)
			if err != nil {
				return err
			}
			terminationReason = "reason " + winner
			terminationDetails = "details " + winner
		} else if err := terminate(); err != nil {
			return fmt.Errorf("terminate blocker: %w", err)
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		start, err := env.Client.GetWorkflowHistory(ctx, block.WorkflowId, block.RunId, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
		attrs := start.GetWorkflowExecutionStartedEventAttributes()
		if err != nil || attrs.GetWorkflowRunTimeout().AsDuration() != drainRunTimeout || attrs.GetWorkflowExecutionTimeout().AsDuration() != time.Hour || attrs.GetRetryPolicy() != nil {
			return fmt.Errorf("unexpected blocker timeout policy: %v", err)
		}
		deadline = start.GetEventTime().AsTime().Add(drainRunTimeout)
		cb, err := drainCallback(ctx, ns, w)
		if err != nil || cb.GetStatus() != callbackpb.CALLBACK_STATUS_STANDBY || cb.GetAttempt() != 0 || !time.Now().Before(deadline) {
			return fmt.Errorf("replacement missed standby blocker before deadline: %v", err)
		}
		deliveryWait += time.Until(deadline)
		failure = &failurepb.Failure{Message: "operation exceeded internal timeout", FailureInfo: &failurepb.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{}}}
		fmt.Printf("reverse timeout standby run=%s deadline=%s\n", block.RunId, deadline.UTC().Format(time.RFC3339Nano))
	case enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED:
		details, err := converter.GetDefaultDataConverter().ToPayloads("canceled blocker", block.RunId)
		if err != nil {
			return err
		}
		failure = &failurepb.Failure{Message: "operation canceled", FailureInfo: &failurepb.Failure_CanceledFailureInfo{CanceledFailureInfo: &failurepb.CanceledFailureInfo{Details: details}}}
		if err := blocker.sendCommands(ctx, block.RunId, &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CancelWorkflowExecutionCommandAttributes{
				CancelWorkflowExecutionCommandAttributes: &commandpb.CancelWorkflowExecutionCommandAttributes{Details: details},
			},
		}); err != nil {
			return fmt.Errorf("cancel blocker: %w", err)
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_FAILED:
		failure = &failurepb.Failure{Message: "failed blocker " + block.RunId, FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "DrainBlocker", NonRetryable: true}}}
		if err := blocker.sendCommands(ctx, block.RunId, &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_FailWorkflowExecutionCommandAttributes{
				FailWorkflowExecutionCommandAttributes: &commandpb.FailWorkflowExecutionCommandAttributes{Failure: failure},
			},
		}); err != nil {
			return fmt.Errorf("fail blocker: %w", err)
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		if err := blocker.completeTask(ctx, block.RunId, true); err != nil {
			return fmt.Errorf("complete blocker: %w", err)
		}
	default:
		return fmt.Errorf("unexpected blocker outcome %s", outcome)
	}
	if err := eventually(ctx, deliveryWait, func() error {
		cb, err := drainCallback(ctx, ns, w)
		if err != nil || cb.GetLastAttemptCompleteTime() == nil {
			return fmt.Errorf("waiting for delivery %v %v", cb, err)
		}
		fmt.Printf("reverse callback status=%s attempt=%d failure=%v\n", cb.Status, cb.Attempt, cb.LastAttemptFailure)
		return nil
	}); err != nil {
		return err
	}
	closeEvent, err := env.Client.GetWorkflowHistory(ctx, block.WorkflowId, block.RunId, false, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT).Next()
	if err != nil || closeEvent.GetEventTime() == nil {
		return fmt.Errorf("blocker completion %v %v", closeEvent, err)
	}
	switch outcome {
	case enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED:
		terminated := closeEvent.GetWorkflowExecutionTerminatedEventAttributes()
		details, err := converter.GetDefaultDataConverter().ToPayloads(terminationDetails, block.RunId)
		if err != nil || terminated.GetReason() != terminationReason || !proto.Equal(terminated.GetDetails(), details) || (winner != "" && terminated.GetIdentity() != winner) {
			return fmt.Errorf("blocker termination mismatch: %v %v", closeEvent, err)
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		timed := closeEvent.GetWorkflowExecutionTimedOutEventAttributes()
		if timed == nil || timed.GetRetryState() != enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET || timed.GetNewExecutionRunId() != "" || closeEvent.EventTime.AsTime().Before(deadline.Add(-time.Millisecond)) {
			return fmt.Errorf("unexpected blocker timeout: %v", closeEvent)
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED:
		canceled := closeEvent.GetWorkflowExecutionCanceledEventAttributes()
		if canceled == nil || !proto.Equal(canceled.Details, failure.GetCanceledFailureInfo().Details) {
			return fmt.Errorf("blocker cancellation details mismatch")
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_FAILED:
		if !proto.Equal(closeEvent.GetWorkflowExecutionFailedEventAttributes().GetFailure(), failure) {
			return fmt.Errorf("blocker failure mismatch")
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		if closeEvent.GetWorkflowExecutionCompletedEventAttributes() == nil {
			return fmt.Errorf("missing blocker completion")
		}
	}
	want := proto.Clone(i).(*schedulerpb.InvokerState)
	done := want.BufferedStarts[0]
	done.Completed = &schedulespb.CompletedResult{Status: outcome, CloseTime: closeEvent.EventTime}
	want.BufferedStarts = append(want.BufferedStarts[1:], done)
	want.BufferedStarts[0].DesiredTime = closeEvent.EventTime
	want.BufferedStarts[0].Attempt = 0
	want.BufferedStarts[1].Attempt = 0
	if err := verifyInvoker(ctx, ns, id, want); err != nil {
		return fmt.Errorf("closed scheduler completion: %w", err)
	}
	checkFailure := func() error {
		if failure == nil {
			return nil
		}
		_, _, last, err := schedulerCallbackRows(ctx, ns, id)
		if err != nil || !proto.Equal(last, &schedulerpb.LastCompletionResult{Failure: failure}) {
			return fmt.Errorf("retained blocker failure: %v %v", last, err)
		}
		return nil
	}
	if err := checkFailure(); err != nil {
		return err
	}
	fmt.Printf("reverse recorded blocker=%s outcome=%s closed=%v deferred=2\n", done.RunId, outcome, done.Completed.CloseTime)
	var terminal *historypb.History
	var delivered *callbackpb.CallbackState
	if duplicateTermination() || raceTermination() {
		terminal, err = blockerHistory(ctx, env, w)
		if err != nil || len(terminal.Events) == 0 || !proto.Equal(terminal.Events[len(terminal.Events)-1], closeEvent) {
			return fmt.Errorf("missing terminal history: %v", err)
		}
		delivered, err = drainCallback(ctx, ns, w)
		if err != nil {
			return err
		}
		if err := verifySuccess(delivered, 1); err != nil {
			return err
		}
	}
	checkReplay := func(phase string, targets int) error {
		if terminal == nil {
			return nil
		}
		if duplicateTermination() {
			rejected := terminate()
			var missing *serviceerror.NotFound
			if !errors.As(rejected, &missing) || missing.Message != "workflow execution already completed" {
				return fmt.Errorf("%s duplicate termination: %T %v", phase, rejected, rejected)
			}
			fmt.Printf("duplicate termination %s: %T %v\n", phase, rejected, rejected)
		}
		current, err := blockerHistory(ctx, env, w)
		if err != nil || !proto.Equal(current, terminal) {
			return fmt.Errorf("%s blocker history changed: %v", phase, err)
		}
		callback, err := drainCallback(ctx, ns, w)
		if err != nil || !proto.Equal(callback, delivered) {
			return fmt.Errorf("%s callback changed: %v", phase, err)
		}
		if err := schedulerTargetCount(ctx, ns, id, targets); err != nil {
			return err
		}
		fmt.Printf("termination %s: winner=%s unchanged events=%d attempt=%d targets=%d\n", phase, winner, len(current.Events), callback.Attempt, targets)
		return nil
	}

	for n, start := range i.BufferedStarts[1:] {
		// Pinned V1 defaults to the version before MigrationHandoffFixes.
		target := id + "-target-" + start.NominalTime.AsTime().UTC().Truncate(time.Second).Format(time.RFC3339)
		var rid string
		if err := eventually(ctx, 30*time.Second, func() error {
			var err error
			rid, err = legacyOwner(ctx, ns, target)
			if err != nil || rid == "" {
				return fmt.Errorf("waiting for deferred %s %v", target, err)
			}
			return nil
		}); err != nil {
			return err
		}
		if err := schedulerTargetCount(ctx, ns, id, n+1); err != nil {
			return err
		}
		if n == 0 {
			if err := awaitWatcher(ctx, env, wid, target); err != nil {
				return err
			}
			if err := checkReplay("before-handback", 1); err != nil {
				return err
			}
			if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
				return err
			}
			if err := checkReplay("after-handback", 1); err != nil {
				return err
			}
			if err := schedulerTargetCount(ctx, ns, id, 1); err != nil {
				return err
			}
		}
		run, err := uuid.Parse(rid)
		if err != nil {
			return err
		}
		task := resetWorkflow{env: env, id: target, queue: "sentinel-test"}
		if err := task.completeTask(ctx, run.String(), true); err != nil {
			return fmt.Errorf("complete deferred %d: %w", n, err)
		}
		if err := env.Client.GetWorkflow(ctx, target, run.String()).Get(ctx, nil); err != nil {
			return err
		}
		fmt.Printf("reverse drained ordinal=%d target=%s run=%s\n", n+1, target, rid)
	}
	if err := checkReplay("after-drain", 2); err != nil {
		return err
	}
	if current, err := legacyOwner(ctx, ns, wid); err != nil || current != legacy {
		return fmt.Errorf("legacy changed %s %v", current, err)
	}
	if rid, root, err := schedulerRoot(ctx, ns, id, true); err != nil || rid != old || !proto.Equal(root, closed) {
		return fmt.Errorf("closed source changed %v %v", root, err)
	}
	if err := schedulerTargetCount(ctx, ns, id, 2); err != nil {
		return err
	}
	cb, err := drainCallback(ctx, ns, w)
	if err != nil {
		return err
	}
	if err := verifyInvoker(ctx, ns, id, want); err != nil {
		return err
	}
	if err := checkFailure(); err != nil {
		return err
	}
	if err := verifySuccess(cb, 1); err != nil {
		return err
	}
	fmt.Printf("reverse drain schedule=%s blocker=%s callbacks=1 targets=2 completed=2\n", id, outcome)
	return nil
}
