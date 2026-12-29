package scenarios

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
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

func SchedulerToWorkflowDrain(owner string) Scenario {
	return schedulerScenario(owner, "scheduler_to_workflow_drain")
}

func drainCallback(ctx context.Context, ns string, w client.WorkflowRun) (*callbackpb.CallbackState, error) {
	rows, err := callbackRows(ctx, ns, w)
	if err != nil {
		return nil, err
	}
	var data string
	count := 0
	for path, value := range rows {
		if strings.HasPrefix(path, "Callbacks#") {
			data = value
			count++
		}
	}
	cb, err := decodeCallback(data)
	if err != nil || count != 1 || rows["Callbacks#"+cb.GetRequestId()+"-0"] != data {
		return nil, fmt.Errorf("expected one callback on %s, got %d: %v", w.GetRunID(), count, err)
	}
	return cb, nil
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

func traceWatcher(ctx context.Context, wid, phase string) *persistencepb.ActivityInfo {
	rows, err := chainSQL(ctx, wid, `SELECT encode(data,'hex') FROM activity_info_maps WHERE workflow_id=:'wid'`)
	if err != nil || rows == "" {
		fmt.Printf("watcher phase=%s empty or unavailable: %v\n", phase, err)
		return nil
	}
	var watcher *persistencepb.ActivityInfo
	for _, row := range strings.Fields(rows) {
		data, err := hex.DecodeString(row)
		var a persistencepb.ActivityInfo
		if err != nil || proto.Unmarshal(data, &a) != nil {
			fmt.Printf("watcher phase=%s invalid activity row\n", phase)
			return nil
		}
		if a.GetActivityType().GetName() == "WatchWorkflow" {
			if watcher != nil {
				return nil
			}
			watcher = &a
		}
		fmt.Printf("watcher phase=%s event=%d type=%s attempt=%d started=%v heartbeat=%v timeout=%v failure=%s\n", phase, a.ScheduledEventId, a.GetActivityType().GetName(), a.Attempt, a.GetStartedTime().AsTime(), a.GetLastHeartbeatUpdateTime().AsTime(), a.GetHeartbeatTimeout().AsDuration(), a.GetRetryLastFailure().GetMessage())
	}
	return watcher
}

func drainReverse(ctx context.Context, env *Env, ns, id, legacy, old string, closed *schedulerpb.SchedulerState, i *schedulerpb.InvokerState, outcome enumspb.WorkflowExecutionStatus, replacement string) error {
	wid := "temporal-sys-scheduler:" + id
	longOutage := os.Getenv("SCHEDULER_LONG_OUTAGE") == "true"
	align := os.Getenv("SCHEDULER_ALIGN_HEARTBEAT") == "true"
	var originalStop, requestedStop, stoppedAt, wakeAt time.Time
	if align && (!longOutage || os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1") {
		return fmt.Errorf("heartbeat alignment requires a disposable long outage")
	}
	var watcher *persistencepb.ActivityInfo
	var heartbeat, waitStart, restarted, second time.Time
	var blockerBegin, blockerEnd, observed time.Time
	var strictElapsed time.Duration
	block := i.BufferedStarts[0]
	w := env.Client.GetWorkflow(ctx, block.WorkflowId, block.RunId)
	if err := schedulerTargetCount(ctx, ns, id, 0); err != nil {
		return err
	}
	blocker := resetWorkflow{env: env, id: block.WorkflowId, queue: block.WorkflowId}
	var failure *failurepb.Failure
	var success *commonpb.Payload
	var deadline time.Time
	terminal := block.RunId
	retryState := enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET
	var checkPrevious func() error
	deliveryWait := 30 * time.Second
	switch outcome {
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
	case enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		start, err := env.Client.GetWorkflowHistory(ctx, block.WorkflowId, block.RunId, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
		attrs := start.GetWorkflowExecutionStartedEventAttributes()
		retry := os.Getenv("SCHEDULER_RETRY_BLOCKER") == "true"
		if err != nil || attrs.GetWorkflowRunTimeout().AsDuration() != drainRunTimeout || attrs.GetWorkflowExecutionTimeout().AsDuration() != time.Hour || (attrs.GetRetryPolicy() != nil) != retry || (retry && attrs.GetRetryPolicy().GetMaximumAttempts() != 2) {
			return fmt.Errorf("unexpected blocker timeout policy: %v", err)
		}
		deadline = start.GetEventTime().AsTime().Add(drainRunTimeout)
		cb, err := drainCallback(ctx, ns, w)
		if err != nil || cb.GetStatus() != callbackpb.CALLBACK_STATUS_STANDBY || cb.GetAttempt() != 0 || !time.Now().Before(deadline) {
			return fmt.Errorf("replacement missed standby blocker before deadline: %v", err)
		}
		if retry {
			first := w
			_, _, prior, err := schedulerCallbackRows(ctx, ns, id)
			if err != nil {
				return err
			}
			checkPrevious = func() error {
				old, err := drainCallback(ctx, ns, first)
				if err != nil || !proto.Equal(old, cb) {
					return fmt.Errorf("intermediate callback changed %v: %v", old, err)
				}
				return nil
			}
			// Close-only history rewrites a retrying timeout as ContinuedAsNew.
			events := env.Client.GetWorkflowHistory(ctx, block.WorkflowId, block.RunId, true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			end, err := events.Next()
			for err == nil && end.GetWorkflowExecutionTimedOutEventAttributes() == nil && events.HasNext() {
				end, err = events.Next()
			}
			timed := end.GetWorkflowExecutionTimedOutEventAttributes()
			terminal = timed.GetNewExecutionRunId()
			if err != nil || timed.GetRetryState() != enumspb.RETRY_STATE_IN_PROGRESS || terminal == "" || terminal == block.RunId || end.GetEventTime().AsTime().Before(deadline.Add(-time.Millisecond)) {
				return fmt.Errorf("intermediate timeout %v: %v", end, err)
			}
			w = env.Client.GetWorkflow(ctx, block.WorkflowId, terminal)
			next, err := env.Client.GetWorkflowHistory(ctx, block.WorkflowId, terminal, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
			a := next.GetWorkflowExecutionStartedEventAttributes()
			if err != nil || a.GetAttempt() != 2 || a.GetContinuedExecutionRunId() != block.RunId || a.GetInitiator() != enumspb.CONTINUE_AS_NEW_INITIATOR_RETRY || a.GetWorkflowRunTimeout().AsDuration() != drainRunTimeout || len(a.GetCompletionCallbacks()) != 1 {
				return fmt.Errorf("retry start %v: %v", next, err)
			}
			deadline = next.GetEventTime().AsTime().Add(a.GetFirstWorkflowTaskBackoff().AsDuration() + drainRunTimeout)
			retryState = enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED
			for _, delay := range []time.Duration{0, 5 * time.Second} {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(delay):
				}
				if err := checkPrevious(); err != nil {
					return err
				}
				pending, err := drainCallback(ctx, ns, w)
				if err != nil || pending.GetStatus() != callbackpb.CALLBACK_STATUS_STANDBY || pending.GetAttempt() != 0 || !proto.Equal(pending.GetCallback(), cb.GetCallback()) || !time.Now().Before(deadline) {
					return fmt.Errorf("retry callback %v: %v", pending, err)
				}
				_, inv, last, err := schedulerCallbackRows(ctx, ns, id)
				if err != nil || !proto.Equal(inv, i) || !proto.Equal(last, prior) {
					return fmt.Errorf("premature scheduler completion %v %v: %v", inv, last, err)
				}
				if err := schedulerTargetCount(ctx, ns, id, 0); err != nil {
					return err
				}
				fmt.Printf("intermediate timeout first=%s retry=%s standby callbacks targets=0 delay=%s\n", block.RunId, terminal, delay)
			}
		}
		// The retry flag selects an intermediate timeout. The timeout flag
		// independently selects the terminal outcome of the successor.
		if retry && os.Getenv("SCHEDULER_TIMEOUT_BLOCKER") != "true" {
			outcome = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
			success = &commonpb.Payload{Data: []byte("retry-success-" + terminal)}
			completeCtx, cancel := context.WithDeadline(ctx, deadline)
			defer cancel()
			if err := blocker.sendCommands(completeCtx, terminal, &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
						Result: &commonpb.Payloads{Payloads: []*commonpb.Payload{success}},
					},
				},
			}); err != nil {
				return fmt.Errorf("complete retry %s: %w", terminal, err)
			}
		} else {
			deliveryWait += time.Until(deadline)
			failure = &failurepb.Failure{Message: "operation exceeded internal timeout", FailureInfo: &failurepb.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{}}}
			fmt.Printf("reverse timeout standby run=%s deadline=%s\n", terminal, deadline.UTC().Format(time.RFC3339Nano))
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
	var delivered *callbackpb.CallbackState
	attempts := int32(1)
	var backoff *callbackpb.CallbackState
	handback := os.Getenv("SCHEDULER_BACKOFF_HANDBACK") == "true"
	var heldRun string
	var recoveryStart time.Time
	if os.Getenv("SCHEDULER_CALLBACK_FAULT") == "true" {
		if success == nil {
			return fmt.Errorf("callback fault requires a successful retry")
		}
		attempts = 2
	}
	targetID := func(n int) string {
		// Pinned V1 defaults to the version before MigrationHandoffFixes.
		return id + "-target-" + i.BufferedStarts[n+1].NominalTime.AsTime().UTC().Truncate(time.Second).Format(time.RFC3339)
	}
	if handback {
		if attempts != 2 {
			return fmt.Errorf("backoff handback requires the first delivery fault")
		}
		if err := eventually(ctx, deliveryWait, func() error {
			cb, err := drainCallback(ctx, ns, w)
			if err != nil || cb.GetStatus() != callbackpb.CALLBACK_STATUS_BACKING_OFF || cb.GetAttempt() != 1 || cb.LastAttemptFailure == nil || cb.NextAttemptScheduleTime == nil {
				return fmt.Errorf("waiting for persisted first backoff, status %v: %v", cb.GetStatus(), err)
			}
			backoff = cb
			return nil
		}); err != nil {
			return err
		}
		due := backoff.NextAttemptScheduleTime.AsTime()
		swapCtx, cancel := context.WithDeadline(ctx, due)
		defer cancel()
		if err := awaitWatcher(swapCtx, env, wid, targetID(0)); err != nil {
			return err
		}
		var err error
		heldRun, err = legacyOwner(swapCtx, ns, targetID(0))
		if err != nil || heldRun == "" {
			return fmt.Errorf("missing first target before handback: %v", err)
		}
		checkPending := func(readCtx context.Context) error {
			cb, err := drainCallback(readCtx, ns, w)
			if err != nil || !proto.Equal(cb, backoff) {
				return fmt.Errorf("backoff changed across replacement: %v", err)
			}
			if err := verifyInvoker(readCtx, ns, id, i); err != nil {
				return err
			}
			return schedulerTargetCount(readCtx, ns, id, 1)
		}
		if err := checkPending(swapCtx); err != nil {
			return err
		}
		fmt.Printf("backoff before replacement run=%s target=%s now=%s due=%s\n", terminal, heldRun, time.Now().UTC(), due)
		if os.Getenv("SCHEDULER_BACKOFF_OVERDUE") == "true" {
			// Straddle the persisted deadline without a long outage for V1's
			// independent WatchWorkflow activity and its heartbeat RPCs.
			late := time.Second
			if longOutage {
				late = 5 * time.Second
			} else {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(time.Until(due.Add(-3 * time.Second))):
				}
			}
			wakeAt = due.Add(late)
			var initial *persistencepb.ActivityInfo
			if align {
				// Freeze the existing stop-to-wake budget before any phase work.
				originalStop = time.Now()
				budget := wakeAt.Sub(originalStop)
				initial = traceWatcher(swapCtx, wid, "before-stop")
				if initial.GetAttempt() != 1 || initial.GetLastHeartbeatUpdateTime() == nil || initial.GetHeartbeatTimeout().AsDuration() != 65*time.Second {
					return fmt.Errorf("missing pre-outage watcher heartbeat")
				}
				phase := initial.LastHeartbeatUpdateTime.AsTime().Add(time.Second)
				if !time.Now().Before(phase) || !phase.Before(due) {
					return fmt.Errorf("missed pre-outage phase %s before callback %s", phase, due)
				}
				select {
				case <-swapCtx.Done():
					return swapCtx.Err()
				case <-time.After(time.Until(phase)):
				}
				requestedStop = time.Now()
				if skew := requestedStop.Sub(phase); skew < 0 || skew > 100*time.Millisecond {
					return fmt.Errorf("pre-outage phase skew %s", skew)
				}
				wakeAt = requestedStop.Add(budget)
			}
			if err := env.Cluster.StopService("history"); err != nil {
				return err
			}
			stopped := time.Now().UTC()
			stoppedAt = stopped
			if !stopped.Before(due) {
				return fmt.Errorf("History still running at callback deadline %s", due)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Until(wakeAt)):
			}
			if longOutage {
				watcher = traceWatcher(ctx, wid, "offline")
				if watcher.GetAttempt() != 1 || watcher.GetLastHeartbeatUpdateTime() == nil || watcher.GetHeartbeatTimeout().AsDuration() != 65*time.Second {
					return fmt.Errorf("missing original V1 watcher heartbeat")
				}
				heartbeat = watcher.LastHeartbeatUpdateTime.AsTime()
				if align && (initial.ScheduledEventId != watcher.ScheduledEventId || !heartbeat.Equal(initial.LastHeartbeatUpdateTime.AsTime())) {
					return fmt.Errorf("watcher event or heartbeat changed during phase alignment")
				}
			}
			// Inspect PostgreSQL before a new owner can consume the overdue timer.
			if err := checkPending(ctx); err != nil {
				return err
			}
			recoveryStart = time.Now().UTC()
			fmt.Printf("overdue callback stopped=%s due=%s launch=%s owner=%s\n", stopped, due, recoveryStart, replacement)
			if os.Getenv("SCHEDULER_TARGET_START_FAULT") == "true" {
				run, err := uuid.Parse(heldRun)
				if err != nil {
					return err
				}
				if err := env.Cluster.RecoverFaultingHistory(ctx, replacement, targetID(0), run.String()); err != nil {
					return err
				}
			} else if err := env.Cluster.RecoverHistory(ctx, replacement); err != nil {
				return err
			}
		} else {
			if err := env.Cluster.SwapHistory(swapCtx, replacement); err != nil {
				return err
			}
			if err := checkPending(swapCtx); err != nil {
				return err
			}
			if !time.Now().Before(due) {
				return fmt.Errorf("replacement missed callback deadline %s", due)
			}
			fmt.Printf("backoff preserved under %s now=%s due=%s\n", replacement, time.Now().UTC(), due)
		}
	}
	if err := eventually(ctx, deliveryWait, func() error {
		cb, err := drainCallback(ctx, ns, w)
		if err != nil || cb.GetLastAttemptCompleteTime() == nil {
			return fmt.Errorf("waiting for delivery %v %v", cb, err)
		}
		// Rescheduling retains the failed attempt timestamp until delivery finishes.
		if attempts == 2 && cb.GetStatus() == callbackpb.CALLBACK_STATUS_SCHEDULED && cb.Attempt == 1 {
			return fmt.Errorf("waiting for scheduled callback retry")
		}
		if attempts == 2 && cb.GetStatus() == callbackpb.CALLBACK_STATUS_BACKING_OFF {
			if backoff == nil {
				backoff = cb
				fmt.Printf("scheduler callback backoff attempt=%d failed=%v due=%v\n", cb.Attempt, cb.LastAttemptCompleteTime, cb.NextAttemptScheduleTime)
			}
			return fmt.Errorf("waiting for callback recovery after attempt %d", cb.Attempt)
		}
		delivered = cb
		fmt.Printf("reverse callback status=%s attempt=%d failure=%v\n", cb.Status, cb.Attempt, cb.LastAttemptFailure)
		return nil
	}); err != nil {
		return err
	}
	readCtx := ctx
	if longOutage {
		readCtx = context.WithValue(ctx, blockerRead{}, terminal)
		blockerBegin = time.Now()
	}
	closeEvent, err := env.Client.GetWorkflowHistory(readCtx, block.WorkflowId, terminal, false, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT).Next()
	if longOutage {
		blockerEnd = time.Now()
		fmt.Printf("blocker-return run=%s at=%s err=%v\n", terminal, blockerEnd.UTC().Format(time.RFC3339Nano), err)
	}
	if err != nil || closeEvent.GetEventTime() == nil {
		return fmt.Errorf("blocker completion %v %v", closeEvent, err)
	}
	switch outcome {
	case enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		timed := closeEvent.GetWorkflowExecutionTimedOutEventAttributes()
		if timed == nil || timed.GetRetryState() != retryState || timed.GetNewExecutionRunId() != "" || closeEvent.EventTime.AsTime().Before(deadline.Add(-time.Millisecond)) {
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
	if success != nil {
		completed := closeEvent.GetWorkflowExecutionCompletedEventAttributes()
		if completed.GetNewExecutionRunId() != "" || !closeEvent.EventTime.AsTime().Before(deadline) || !proto.Equal(completed.GetResult(), &commonpb.Payloads{Payloads: []*commonpb.Payload{success}}) {
			return fmt.Errorf("unexpected retry completion %v", closeEvent)
		}
		if err := verifySuccess(delivered, attempts); err != nil {
			return err
		}
		if attempts == 2 {
			if backoff.GetAttempt() != 1 || backoff.LastAttemptFailure == nil || backoff.NextAttemptScheduleTime == nil ||
				backoff.LastAttemptCompleteTime.AsTime().Before(closeEvent.EventTime.AsTime()) ||
				!backoff.NextAttemptScheduleTime.AsTime().After(backoff.LastAttemptCompleteTime.AsTime()) ||
				delivered.LastAttemptCompleteTime.AsTime().Before(backoff.NextAttemptScheduleTime.AsTime()) ||
				delivered.LastAttemptCompleteTime.AsTime().Before(recoveryStart) ||
				backoff.RequestId != delivered.RequestId || !proto.Equal(backoff.Callback, delivered.Callback) {
				return fmt.Errorf("invalid callback recovery for %s, first attempt %d", terminal, backoff.GetAttempt())
			}
			fmt.Printf("scheduler callback recovered run=%s delivered=%v\n", terminal, delivered.LastAttemptCompleteTime.AsTime())
		}
		fmt.Printf("retry success run=%s closed=%s deadline=%s\n", terminal, closeEvent.EventTime.AsTime(), deadline)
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
	checkResult := func() error {
		if failure == nil && success == nil {
			return nil
		}
		_, _, last, err := schedulerCallbackRows(ctx, ns, id)
		if err != nil || !proto.Equal(last, &schedulerpb.LastCompletionResult{Failure: failure, Success: success}) {
			return fmt.Errorf("retained blocker result: %v %v", last, err)
		}
		return nil
	}
	if err := checkResult(); err != nil {
		return err
	}
	fmt.Printf("reverse recorded blocker=%s outcome=%s closed=%v deferred=2\n", done.RunId, outcome, done.Completed.CloseTime)

	var missed error
	for n := range i.BufferedStarts[1:] {
		target := targetID(n)
		var rid string
		lookupCtx := ctx
		lookup := func() error {
			var err error
			rid, err = legacyOwner(lookupCtx, ns, target)
			if err != nil || rid == "" {
				return fmt.Errorf("waiting for deferred %s %v", target, err)
			}
			observed = time.Now()
			return nil
		}
		var lookupErr error
		if longOutage && n == 1 {
			if watcher == nil {
				return fmt.Errorf("long outage requires an overdue callback with a persisted watcher")
			}
			waitStart = time.Now()
			// eventually checks its timer only after a failed call. Bound the
			// SQL read too, and reject a late success even if cancellation races it.
			var cancel context.CancelFunc
			lookupCtx, cancel = context.WithDeadline(ctx, waitStart.Add(30*time.Second))
			lookupErr = eventually(lookupCtx, 30*time.Second, lookup)
			strictElapsed = observed.Sub(waitStart)
			if lookupErr != nil {
				strictElapsed = time.Since(waitStart)
			} else if strictElapsed > 30*time.Second {
				lookupErr = fmt.Errorf("deferred target observed after %s, limit 30s", strictElapsed)
			}
			cancel()
			lookupCtx = ctx
		} else {
			lookupErr = eventually(ctx, 30*time.Second, lookup)
		}
		if lookupErr != nil {
			if !longOutage || n != 1 {
				return lookupErr
			}
			// Keep the failed assertion even if the watcher later recovers.
			missed = fmt.Errorf("strict target two lookup at %s: %w", strictElapsed, lookupErr)
			traceWatcher(ctx, wid, "missed-30s")
			if eventually(ctx, 30*time.Second, lookup) != nil {
				traceWatcher(ctx, wid, "still-missing")
				return missed
			}
		}
		if longOutage && n == 1 {
			events := env.Client.GetWorkflowHistory(ctx, wid, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for events.HasNext() {
				e, err := events.Next()
				if err != nil {
					return err
				}
				if a := e.GetActivityTaskStartedEventAttributes(); a != nil && a.ScheduledEventId == watcher.ScheduledEventId {
					if !restarted.IsZero() || a.Attempt != 2 || a.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType() != enumspb.TIMEOUT_TYPE_HEARTBEAT {
						return fmt.Errorf("unexpected recovery of watcher %d on attempt %d", a.ScheduledEventId, a.Attempt)
					}
					restarted = e.EventTime.AsTime()
					fmt.Printf("watcher history event=%d started=%v attempt=%d failure=%s timeout=%v\n", a.ScheduledEventId, e.EventTime.AsTime(), a.Attempt, a.GetLastFailure().GetMessage(), a.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType())
				}
			}
		}
		if err := schedulerTargetCount(ctx, ns, id, n+1); err != nil {
			return err
		}
		if n == 0 && handback && rid != heldRun {
			return fmt.Errorf("first target changed from %s to %s", heldRun, rid)
		}
		if n == 0 && !handback {
			if err := awaitWatcher(ctx, env, wid, target); err != nil {
				return err
			}
			if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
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
		if checkPrevious != nil {
			first, err := env.Client.GetWorkflowHistory(ctx, target, run.String(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
			if err != nil || first.GetWorkflowExecutionStartedEventAttributes() == nil || first.GetEventTime().AsTime().Before(closeEvent.EventTime.AsTime()) {
				return fmt.Errorf("deferred target %s started before terminal close or missing start: %v %v", target, first, err)
			}
			fmt.Printf("retry terminal close=%s target=%d started=%s\n", closeEvent.EventTime.AsTime(), n+1, first.GetEventTime().AsTime())
			if longOutage && n == 1 {
				second = first.EventTime.AsTime()
			}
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
	if success != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(deadline.Add(5 * time.Second))):
		}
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
	if err := checkResult(); err != nil {
		return err
	}
	if err := verifySuccess(cb, attempts); err != nil {
		return err
	}
	if success != nil && !proto.Equal(cb, delivered) {
		return fmt.Errorf("retry delivery changed across handback and deadline: %v", cb)
	}
	if checkPrevious != nil {
		if cb.LastAttemptCompleteTime.AsTime().Before(closeEvent.EventTime.AsTime()) {
			return fmt.Errorf("callback completed before retry closed: %v", cb)
		}
		if err := checkPrevious(); err != nil {
			return err
		}
	}
	fmt.Printf("reverse drain schedule=%s blocker=%s callbacks=1 targets=2 completed=2\n", id, outcome)
	if longOutage {
		if watcher == nil || restarted.Before(heartbeat.Add(watcher.GetHeartbeatTimeout().AsDuration())) || second.Before(restarted) {
			return fmt.Errorf("invalid watcher sequence heartbeat=%v retry=%v target=%v", heartbeat, restarted, second)
		}
		row := fmt.Sprintf("%d %d %d %d %d %t\n", heartbeat.UnixNano(), watcher.GetHeartbeatTimeout().AsDuration().Nanoseconds(), waitStart.UnixNano(), restarted.UnixNano(), second.UnixNano(), missed == nil)
		path := filepath.Join(os.Getenv("RESULTS"), os.Getenv("DBNAME")+"-watcher.txt")
		if err := os.WriteFile(path, []byte(row), 0600); err != nil {
			return err
		}
		timing := fmt.Sprintf("%d %d %d %d %d %d %s %s\n", backoff.NextAttemptScheduleTime.AsTime().UnixNano(), recoveryStart.UnixNano(), blockerBegin.UnixNano(), blockerEnd.UnixNano(), strictElapsed.Nanoseconds(), observed.UnixNano(), uuid.MustParse(heldRun), terminal)
		if err := os.WriteFile(path+".timing", []byte(timing), 0600); err != nil {
			return errors.Join(missed, err)
		}
		if align {
			phase := fmt.Sprintf("%d %d %d %d\n", originalStop.UnixNano(), requestedStop.UnixNano(), stoppedAt.UnixNano(), wakeAt.UnixNano())
			if err := os.WriteFile(path+".phase", []byte(phase), 0600); err != nil {
				return errors.Join(missed, err)
			}
		}
	}
	if os.Getenv("SCHEDULER_TARGET_START_FAULT") == "true" {
		first := resetWorkflow{env: env, id: targetID(0), queue: "sentinel-test"}
		return errors.Join(missed, first.verifyRecoveredStart(ctx, uuid.MustParse(heldRun).String()))
	}
	return missed
}

func (w resetWorkflow) verifyRecoveredStart(ctx context.Context, run string) error {
	events, err := w.history(ctx, run)
	if err != nil {
		return err
	}
	if len(events) != 5 || events[0].GetWorkflowExecutionStartedEventAttributes() == nil ||
		events[1].GetWorkflowTaskScheduledEventAttributes() == nil || events[1].GetEventId() != 2 ||
		events[2].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 2 ||
		events[3].GetWorkflowTaskCompletedEventAttributes().GetScheduledEventId() != 2 ||
		events[3].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != events[2].GetEventId() ||
		events[4].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != events[3].GetEventId() {
		return fmt.Errorf("unexpected recovered target history %s: %v", run, events)
	}
	fmt.Printf("verified recovered target run=%s events=5 starts=1 completions=1\n", run)
	return nil
}
