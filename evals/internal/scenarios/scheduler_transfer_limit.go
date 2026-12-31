package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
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
	"google.golang.org/protobuf/types/known/timestamppb"
)

func SchedulerTransferLimit(original string) Scenario {
	return schedulerScenario(original, "scheduler_transfer_limit")
}

// A terminal rejection has no target. With lost responses the target is
// running and its callback must stay idle until a worker closes the run.
func checkTransferLimit(ctx context.Context, env *Env, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, seed *schedulerpb.CreateFromMigrationStateRequest, terminal bool) error {
	ns, id := seed.NamespaceId, seed.State.SchedulerState.ScheduleId
	s := seed.State.SchedulerState.Schedule
	s.State = &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: 1}
	s.Action.GetStartWorkflow().WorkflowType.Name = "completeWorkflow"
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
				if desc.GetWorkflowExecutionInfo().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
					return fmt.Errorf("target %s has not completed", target)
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
	for phase, owner := range []string{original, original, cluster.Go} {
		err := run(owner, func(c schedulerpb.SchedulerServiceClient) error {
			if err := check(0, true); err != nil {
				return err
			}
			if phase == 0 {
				w := worker.New(env.Client, s.Action.GetStartWorkflow().TaskQueue.Name, worker.Options{})
				w.RegisterWorkflow(completeWorkflow)
				if err := w.Start(); err != nil {
					return err
				}
				defer w.Stop()
				if err := wantResult(ctx, env.Client.GetWorkflow(ctx, pending.WorkflowId, target), "completed:"+id); err != nil {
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
			fmt.Printf("scheduler exhausted close owner=%s phase=%d target=%s request=%s delivered=%v attempts=1 receiver=empty\n", owner, phase, target, pending.RequestId, delivered.LastAttemptCompleteTime.AsTime())
			return nil
		})
		if err != nil {
			return fmt.Errorf("closure phase %d (%s): %w", phase, owner, err)
		}
	}
	return nil
}

// Use the original registration to replay a conflicting result. An absent
// buffered request must remain absent even when the token is still valid.
func replayExhaustedCompletion(ctx context.Context, saved *callbackpb.CallbackState) error {
	raw, request, err := chasm.UnpackNexusCallbackToken(saved.GetCallback().GetNexus().GetHeader()["temporal-callback-token"])
	if err != nil || request != saved.RequestId {
		return fmt.Errorf("invalid exhausted callback token: %v", err)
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
