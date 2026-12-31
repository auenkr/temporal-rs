package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/protobuf/proto"
)

func SchedulerTransferLimit(original string) Scenario {
	return schedulerScenario(original, "scheduler_transfer_limit")
}

// A terminal rejection has no target. With lost responses the target is
// running, but its callback must stay idle even after the Invoker gives up.
func checkTransferLimit(ctx context.Context, env *Env, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, seed *schedulerpb.CreateFromMigrationStateRequest, terminal bool) error {
	ns, id := seed.NamespaceId, seed.State.SchedulerState.ScheduleId
	s := seed.State.SchedulerState.Schedule
	s.State = &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: 1}
	s.Action.GetStartWorkflow().WorkflowType.Name = "completeWorkflow"
	env.Cluster.LoseStartResponse = !terminal
	defer func() { env.Cluster.LoseStartResponse = false }()

	var pending *schedulespb.BufferedStart
	var root, target string
	var saved *callbackpb.CallbackState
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
		if state == nil || state.GetInfo().GetActionCount() != 0 || state.GetSchedule().GetState().GetRemainingActions() != 0 {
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
			execution := &schedulespb.BufferedStart{RequestId: identity.RequestId, WorkflowId: identity.WorkflowId, RunId: target}
			if err := checkTimerRegistration(ctx, env, ref, execution, &saved); err != nil {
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
	return nil
}
