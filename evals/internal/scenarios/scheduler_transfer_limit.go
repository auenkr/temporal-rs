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
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	tokenpb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func SchedulerTransferLimit(original string) Scenario {
	return schedulerScenario(original, "scheduler_transfer_limit")
}

// A terminal rejection has no target. With lost responses the target is
// running and its callback must stay idle until a worker closes the run.
func checkTransferLimit(ctx context.Context, env *Env, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, seed *schedulerpb.CreateFromMigrationStateRequest, terminal bool, outcome string) error {
	ns, id := seed.NamespaceId, seed.State.SchedulerState.ScheduleId
	s := seed.State.SchedulerState.Schedule
	s.State = &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: 1}
	s.Action.GetStartWorkflow().WorkflowType.Name = "completeWorkflow"
	status := enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	switch outcome {
	case "failure":
		status = enumspb.WORKFLOW_EXECUTION_STATUS_FAILED
	case "cancellation", "external_cancel":
		status = enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED
	case "timeout":
		status = enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT
		s.Action.GetStartWorkflow().WorkflowRunTimeout = durationpb.New(exhaustedRunTimeout)
		s.Action.GetStartWorkflow().WorkflowExecutionTimeout = durationpb.New(time.Hour)
	case "success":
	default:
		return fmt.Errorf("unknown exhausted outcome %q", outcome)
	}
	if !terminal {
		input, err := converter.GetDefaultDataConverter().ToPayloads(id)
		if err != nil {
			return err
		}
		s.Action.GetStartWorkflow().Input = input
	}
	env.Cluster.LoseStartResponse = !terminal
	defer func() { env.Cluster.LoseStartResponse = false }()

	var pending *schedulespb.BufferedStart
	var root, target string
	var saved *callbackpb.CallbackState
	var delivered *callbackpb.CallbackState
	closed := false
	check := func(attempt int64, takeover bool) error {
		ref, inv, last, err := schedulerCallbackRows(ctx, ns, id)
		if err != nil {
			return err
		}
		var key persistencepb.ChasmComponentRef
		if err := proto.Unmarshal(ref, &key); err != nil {
			return err
		}
		if root == "" {
			root = key.RunId
		}
		if root == "" || root != key.RunId || last.Success != nil || last.Failure != nil {
			return fmt.Errorf("changed scheduler run or callback result: %v %v", &key, last)
		}
		var b *schedulespb.BufferedStart
		if attempt != 0 {
			if len(inv.BufferedStarts) != 1 {
				return fmt.Errorf("expected pending attempt %d: %v", attempt, inv)
			}
			b = inv.BufferedStarts[0]
			if b.Attempt != attempt || b.RequestId == "" || b.RunId != "" || b.HasCallback || b.StartTime != nil || b.Completed != nil || b.BackoffTime == nil {
				return fmt.Errorf("waiting for attempt %d: %v", attempt, b)
			}
			if takeover && (!proto.Equal(pending, b) || !time.Now().Before(b.BackoffTime.AsTime())) {
				return fmt.Errorf("lost pending backoff at takeover: %v", b)
			}
			if pending != nil && !takeover && (pending.RequestId != b.RequestId || pending.WorkflowId != b.WorkflowId ||
				inv.LastProcessedTime.AsTime().Before(pending.BackoffTime.AsTime())) {
				return fmt.Errorf("changed request or early retry: %v", b)
			}
			delay := b.BackoffTime.AsTime().Sub(inv.LastProcessedTime.AsTime())
			if delay < 10400*time.Millisecond || delay > 15*time.Second {
				return fmt.Errorf("unexpected capped retry delay %s", delay)
			}
		} else if len(inv.BufferedStarts) != 0 || inv.LastProcessedTime.AsTime().Before(pending.BackoffTime.AsTime()) {
			return fmt.Errorf("waiting for durable retirement: %v", inv)
		}
		if err := checkTransferRetryTimer(ctx, ns, id, b); err != nil {
			return err
		}
		_, state, err := schedulerRoot(ctx, ns, id, true)
		if err != nil {
			return err
		}
		if state == nil || state.GetInfo().GetActionCount() != 0 || state.GetSchedule().GetState().GetRemainingActions() != 0 ||
			len(state.GetInfo().GetRecentActions()) != 0 || len(state.GetInfo().GetRunningWorkflows()) != 0 {
			return fmt.Errorf("unexpected action accounting: %v", state)
		}
		identity := pending
		if b != nil {
			identity = b
		}
		calls, err := env.Cluster.SchedulerStartCalls(identity.RequestId, identity.WorkflowId, terminal)
		if err != nil {
			return err
		}
		wantCalls, targets := 10, 1
		if b != nil {
			wantCalls = int(attempt - 1)
		}
		if terminal {
			wantCalls, targets = 0, 0
			if b == nil {
				wantCalls = 1
			}
		}
		if calls != wantCalls {
			return fmt.Errorf("got %d start RPCs, expected %d", calls, wantCalls)
		}
		if err := schedulerTargetCount(ctx, ns, id, targets); err != nil {
			return err
		}
		if !terminal {
			desc, err := env.Client.DescribeWorkflowExecution(ctx, identity.WorkflowId, "")
			if err != nil {
				return err
			}
			actual := desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()
			if target == "" {
				target = actual
			}
			if target == "" || target != actual {
				return fmt.Errorf("target changed from %s to %s", target, actual)
			}
			if closed {
				if actual := desc.GetWorkflowExecutionInfo().GetStatus(); actual != status {
					return fmt.Errorf("target %s status %s, expected %s", target, actual, status)
				}
				cb, err := drainCallback(ctx, ns, env.Client.GetWorkflow(ctx, identity.WorkflowId, target))
				if err != nil {
					return err
				}
				if err := verifySuccess(cb, 1); err != nil {
					return err
				}
				if cb.RequestId != identity.RequestId || !proto.Equal(saved.Callback, cb.Callback) || !proto.Equal(saved.RegistrationTime, cb.RegistrationTime) ||
					delivered != nil && !proto.Equal(delivered, cb) {
					return fmt.Errorf("changed callback after exhaustion: %v", cb)
				}
				if err := checkNoCallbackTasks(ctx, target); err != nil {
					return err
				}
				delivered = cb
			} else if desc.GetWorkflowExecutionInfo().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
				return fmt.Errorf("target %s closed before transfer retirement and takeover", target)
			} else if err := checkTimerRegistration(ctx, env, ref, &schedulespb.BufferedStart{RequestId: identity.RequestId, WorkflowId: identity.WorkflowId, RunId: target}, &saved); err != nil {
				return err
			}
		}
		if b != nil {
			pending = b
		}
		fmt.Printf("scheduler transfer terminal=%t request=%s pending=%d takeover=%t calls=%d targets=%d actions=0 budget=0\n", terminal, identity.RequestId, attempt, takeover, calls, targets)
		return nil
	}

	for phase, owner := range []string{cluster.Go, original, original, cluster.Go} {
		err := run(owner, func(c schedulerpb.SchedulerServiceClient) error {
			if phase == 0 {
				if _, err := c.CreateFromMigrationState(ctx, seed); err != nil {
					return err
				}
				if err := eventually(ctx, 30*time.Second, func() error { return check(2, false) }); err != nil {
					return err
				}
				_, err := c.PatchSchedule(ctx, &schedulerpb.PatchScheduleRequest{NamespaceId: ns, FrontendRequest: &workflowservice.PatchScheduleRequest{
					Namespace: env.Namespace, ScheduleId: id, RequestId: uuid.NewString(), Patch: &schedulepb.SchedulePatch{Pause: "pending failure handoff"},
				}})
				return err
			}
			if phase == 3 || terminal && phase == 2 {
				return check(0, true)
			}
			if err := check(pending.Attempt, true); err != nil {
				return err
			}
			if !terminal {
				limit := int64(6)
				if phase == 2 {
					limit = 11
				}
				for attempt := pending.Attempt + 1; attempt <= limit; attempt++ {
					if err := eventually(ctx, 24*time.Second, func() error { return check(attempt, false) }); err != nil {
						return err
					}
				}
				if phase == 1 {
					return nil
				}
			}
			return eventually(ctx, 24*time.Second, func() error { return check(0, false) })
		})
		if err != nil {
			return fmt.Errorf("phase %d (%s): %w", phase, owner, err)
		}
	}
	if terminal {
		return nil
	}

	env.Cluster.LoseStartResponse = false
	w := resetWorkflow{env: env, id: pending.WorkflowId, queue: s.Action.GetStartWorkflow().TaskQueue.Name}
	if outcome == "external_cancel" {
		if err := run(original, func(_ schedulerpb.SchedulerServiceClient) error {
			if err := check(0, true); err != nil {
				return err
			}
			_, err := env.Client.WorkflowService().RequestCancelWorkflowExecution(ctx, &workflowservice.RequestCancelWorkflowExecutionRequest{
				Namespace: env.Namespace, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: w.id, RunId: target},
				Identity: "exhausted-client", RequestId: uuid.NewString(), Reason: "after retirement",
			})
			if err != nil {
				return err
			}
			return check(0, true)
		}); err != nil {
			return fmt.Errorf("external cancellation request: %w", err)
		}
	}
	for phase, owner := range []string{original, original, cluster.Go} {
		err := run(owner, func(c schedulerpb.SchedulerServiceClient) error {
			if err := check(0, true); err != nil {
				return err
			}
			if phase == 0 {
				if outcome == "external_cancel" {
					events, err := w.history(ctx, target)
					if err != nil {
						return err
					}
					requests := 0
					for _, event := range events {
						if a := event.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
							if a.GetIdentity() != "exhausted-client" || a.GetCause() != "after retirement" {
								return fmt.Errorf("unexpected cancellation request: %v", a)
							}
							requests++
						}
					}
					if requests != 1 {
						return fmt.Errorf("target %s has %d cancellation requests after restart", target, requests)
					}
				}
				if err := closeExhaustedTarget(ctx, w, target, id, status); err != nil {
					return err
				}
				closed = true
				if err := eventually(ctx, 35*time.Second, func() error { return check(0, false) }); err != nil {
					return err
				}
			}
			if err := replayExhaustedCompletion(ctx, saved); err != nil {
				return err
			}
			if err := check(0, true); err != nil {
				return err
			}
			if phase == 2 {
				desc, err := c.DescribeSchedule(ctx, &schedulerpb.DescribeScheduleRequest{NamespaceId: ns, FrontendRequest: &workflowservice.DescribeScheduleRequest{Namespace: env.Namespace, ScheduleId: id}})
				if err != nil {
					return err
				}
				info := desc.GetFrontendResponse().GetInfo()
				state := desc.GetFrontendResponse().GetSchedule().GetState()
				if info == nil || !state.GetPaused() || state.GetRemainingActions() != 0 || info.GetActionCount() != 0 || len(info.GetRecentActions()) != 0 || len(info.GetRunningWorkflows()) != 0 {
					return fmt.Errorf("exhausted action reappeared on Go takeover: %v", desc)
				}
			}
			fmt.Printf("scheduler exhausted close owner=%s phase=%d target=%s request=%s delivered=%v attempts=1 receiver=empty outcome=%s\n", owner, phase, target, pending.RequestId, delivered.LastAttemptCompleteTime.AsTime(), outcome)
			return nil
		})
		if err != nil {
			return fmt.Errorf("closure phase %d (%s): %w", phase, owner, err)
		}
	}
	return nil
}

// Leave time for all ten 13s backoffs and the final History swaps. The
// timeout case must close naturally under the new owner, without a worker.
const exhaustedRunTimeout = 3 * time.Minute

func closeExhaustedTarget(ctx context.Context, w resetWorkflow, target, schedule string, status enumspb.WorkflowExecutionStatus) error {
	var failure *failurepb.Failure
	var details *commonpb.Payloads
	var deadline time.Time
	switch status {
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		executor := worker.New(w.env.Client, w.queue, worker.Options{})
		executor.RegisterWorkflow(completeWorkflow)
		if err := executor.Start(); err != nil {
			return err
		}
		defer executor.Stop()
		return wantResult(ctx, w.env.Client.GetWorkflow(ctx, w.id, target), "completed:"+schedule)
	case enumspb.WORKFLOW_EXECUTION_STATUS_FAILED:
		failure = &failurepb.Failure{Message: "exhausted " + target, FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "ExhaustedTarget", NonRetryable: true},
		}}
		if err := w.sendCommands(ctx, target, &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_FailWorkflowExecutionCommandAttributes{
				FailWorkflowExecutionCommandAttributes: &commandpb.FailWorkflowExecutionCommandAttributes{Failure: failure},
			},
		}); err != nil {
			return err
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED:
		var err error
		details, err = converter.GetDefaultDataConverter().ToPayloads("canceled after exhaustion", target)
		if err != nil {
			return err
		}
		if err := w.sendCommands(ctx, target, &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CancelWorkflowExecutionCommandAttributes{
				CancelWorkflowExecutionCommandAttributes: &commandpb.CancelWorkflowExecutionCommandAttributes{Details: details},
			},
		}); err != nil {
			return err
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		start, err := w.env.Client.GetWorkflowHistory(ctx, w.id, target, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
		if err != nil {
			return err
		}
		attrs := start.GetWorkflowExecutionStartedEventAttributes()
		deadline = start.GetEventTime().AsTime().Add(exhaustedRunTimeout)
		if attrs.GetWorkflowRunTimeout().AsDuration() != exhaustedRunTimeout || attrs.GetRetryPolicy() != nil || !time.Now().Before(deadline) {
			return fmt.Errorf("unexpected run timeout policy or missed deadline %v", deadline)
		}
	}
	event, err := w.env.Client.GetWorkflowHistory(ctx, w.id, target, true, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT).Next()
	if err != nil {
		return err
	}
	switch status {
	case enumspb.WORKFLOW_EXECUTION_STATUS_FAILED:
		if !proto.Equal(event.GetWorkflowExecutionFailedEventAttributes().GetFailure(), failure) {
			return fmt.Errorf("wrong target failure: %v", event)
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED:
		if !proto.Equal(event.GetWorkflowExecutionCanceledEventAttributes().GetDetails(), details) {
			return fmt.Errorf("wrong target cancellation: %v", event)
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		timeout := event.GetWorkflowExecutionTimedOutEventAttributes()
		if timeout == nil || timeout.GetNewExecutionRunId() != "" || timeout.GetRetryState() != enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET || event.GetEventTime().AsTime().Before(deadline.Add(-time.Millisecond)) {
			return fmt.Errorf("wrong target timeout: %v", event)
		}
	}
	fmt.Printf("scheduler exhausted target=%s close=%s at=%v\n", target, event.GetEventType(), event.GetEventTime().AsTime())
	return nil
}

// Use the original registration to replay a conflicting result. An absent
// buffered request must remain absent even when the token is still valid.
func replayExhaustedCompletion(ctx context.Context, saved *callbackpb.CallbackState) error {
	return replayCompletion(ctx, saved, saved.RequestId)
}

// A retry successor registers the inherited callback under its own request ID,
// but the token still names the request of the scheduler.
func replayCompletion(ctx context.Context, saved *callbackpb.CallbackState, want string) error {
	raw, request, err := chasm.UnpackNexusCallbackToken(saved.GetCallback().GetNexus().GetHeader()["temporal-callback-token"])
	if err != nil || request != want {
		return fmt.Errorf("invalid exhausted callback token for %q, want %q: %v", request, want, err)
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	_, err = historyservice.NewHistoryServiceClient(conn).CompleteNexusOperationChasm(ctx, &historyservice.CompleteNexusOperationChasmRequest{
		Completion: &tokenpb.NexusOperationCompletion{ComponentRef: raw, RequestId: request},
		CloseTime:  timestamppb.Now(),
		Outcome:    &historyservice.CompleteNexusOperationChasmRequest_Success{Success: &commonpb.Payload{Data: []byte("late")}},
	})
	return err
}
