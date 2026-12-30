package scenarios

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func SchedulerPendingHourly(original string) Scenario {
	return schedulerScenario(original, "scheduler_pending_hourly")
}

func SchedulerBufferOne(original string) []Scenario {
	return []Scenario{
		schedulerScenario(original, "scheduler_buffer_one"),
		schedulerScenario(original, "scheduler_selected_arrivals"),
		schedulerScenario(original, "scheduler_pending_open_slot"),
	}
}
func SchedulerMixed(original string) []Scenario {
	return []Scenario{
		schedulerScenario(original, "scheduler_mixed_skip"),
		schedulerScenario(original, "scheduler_mixed_buffer"),
		schedulerScenario(original, "scheduler_selected_skip"),
		schedulerScenario(original, "scheduler_selected_buffer"),
		schedulerScenario(original, "scheduler_unblocked_buffer"),
	}
}
func SchedulerPublic(original string) []Scenario {
	return []Scenario{schedulerScenario(original, "scheduler_public"), schedulerScenario(original, "scheduler_collision")}
}
func collisionWorkflow(ctx workflow.Context, input string) (string, error) {
	result, err := bufferedWorkflow(ctx, input)
	return result + ":" + workflow.GetInfo(ctx).WorkflowExecution.RunID, err
}
func bufferedWorkflow(ctx workflow.Context, input string) (string, error) {
	return input + ":" + workflow.GetInfo(ctx).WorkflowExecution.ID, nil
}

// Carry ordered manual triggers through migration with the target worker stopped.
func checkBufferOne(ctx context.Context, env *Env, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, seed *schedulerpb.CreateFromMigrationStateRequest, describe *schedulerpb.DescribeScheduleRequest, owner, recovery, name string) error {
	s := seed.State.SchedulerState
	ns, id := seed.NamespaceId, s.ScheduleId
	buffer, skip := enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE, enumspb.SCHEDULE_OVERLAP_POLICY_SKIP
	policies := []enumspb.ScheduleOverlapPolicy{buffer, buffer, buffer}
	deferredIndex := 1
	switch name {
	case "scheduler_pending_open_slot":
		policies = []enumspb.ScheduleOverlapPolicy{buffer, skip, buffer, buffer}
		deferredIndex = 2
	case "scheduler_selected_arrivals":
		policies = []enumspb.ScheduleOverlapPolicy{skip, buffer, skip, buffer}
	case "scheduler_selected_skip", "scheduler_pending_update", "scheduler_pending_resume", "scheduler_pending_budget":
		policies = []enumspb.ScheduleOverlapPolicy{skip, buffer}
	case "scheduler_selected_buffer", "scheduler_pending_hourly":
		policies = []enumspb.ScheduleOverlapPolicy{buffer, buffer}
	case "scheduler_unblocked_buffer":
		policies = []enumspb.ScheduleOverlapPolicy{buffer, skip, buffer, buffer}
		deferredIndex = 2
	case "scheduler_collision":
		policies = []enumspb.ScheduleOverlapPolicy{skip, buffer, skip, skip, buffer}
	case "scheduler_mixed_skip", "scheduler_patch", "scheduler_pending_patch", "scheduler_public", "scheduler_public_trace":
		// A SKIP trigger can lead, but the next SKIP cannot occupy the deferred slot.
		policies = []enumspb.ScheduleOverlapPolicy{skip, skip, buffer, skip, buffer}
		deferredIndex = 2
	case "scheduler_mixed_buffer":
		// Neither later SKIP nor BUFFER_ONE can displace the first waiting trigger.
		policies = []enumspb.ScheduleOverlapPolicy{buffer, skip, skip, buffer, buffer, skip}
		deferredIndex = 3
	}
	skipped := int64(len(policies) - 2)
	s.Schedule.Policies.OverlapPolicy = buffer
	if name == "scheduler_selected_skip" {
		s.Schedule.Policies.OverlapPolicy = skip
	}
	target := s.Schedule.Action.GetStartWorkflow()
	target.WorkflowType.Name = "completeWorkflow"
	dc := converter.GetDefaultDataConverter()
	input, err := dc.ToPayloads(id)
	if err != nil {
		return err
	}
	target.Input = input
	collision := name == "scheduler_collision"
	stable := name == "scheduler_public_trace"
	public := stable || collision || name == "scheduler_public"
	pendingPatch := name == "scheduler_pending_patch"
	live := public || name == "scheduler_patch" || pendingPatch
	send := func(c schedulerpb.SchedulerServiceClient, req *schedulerpb.PatchScheduleRequest) error {
		if public {
			// The Frontend channel can still be reconnecting after a History swap.
			deadline := time.Now().Add(8 * time.Second)
			for {
				_, err := env.Client.WorkflowService().PatchSchedule(ctx, req.FrontendRequest)
				if err == nil || !strings.Contains(err.Error(), "connection refused") || time.Now().After(deadline) {
					return err
				}
				fmt.Printf("retry patch %s after History swap: %v\n", req.FrontendRequest.RequestId, err)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(200 * time.Millisecond):
				}
			}
		}
		return sendTrigger(ctx, c, req)
	}
	var patches []*schedulerpb.PatchScheduleRequest
	var token int64
	var batch []*schedulespb.BufferedStart
	now := time.Now().UTC().Truncate(time.Second)
	hourly := name == "scheduler_pending_hourly"
	if hourly {
		s.Schedule.State.Paused = false
		s.Schedule.State.LimitedActions = true
		s.Schedule.State.RemainingActions = 2
		seed.State.GeneratorState.LastProcessedTime = timestamppb.New(now.Truncate(time.Hour).Add(-time.Hour - time.Second))
	}
	for n, policy := range policies {
		t := now.Add(time.Duration(n-len(policies)) * time.Second)
		if hourly {
			t = now.Truncate(time.Hour).Add(time.Duration(n-1) * time.Hour)
			key := fmt.Appendf(nil, "%q-%q-%d-%d-%d", ns, id, s.ConflictToken, t.UnixMilli(), t.UnixMilli())
			at := timestamppb.New(t)
			batch = append(batch, &schedulespb.BufferedStart{OverlapPolicy: policy, ActualTime: at, NominalTime: at, RequestId: "sched-auto-" + uuid.NewSHA1(uuid.Nil, key).String(), WorkflowId: target.WorkflowId + "-" + t.Format(time.RFC3339)})
			continue
		}
		at := timestamppb.New(t)
		batch = append(batch, &schedulespb.BufferedStart{Manual: true, OverlapPolicy: policy, ActualTime: at, NominalTime: at, DesiredTime: at, RequestId: "sched-buffer-" + uuid.NewString(), WorkflowId: target.WorkflowId + "-" + t.Format(time.RFC3339)})
	}
	openSlot := name == "scheduler_pending_open_slot"
	arrivals := openSlot || name == "scheduler_selected_arrivals"
	budget := name == "scheduler_pending_budget"
	resume := name == "scheduler_pending_resume" || budget
	if resume {
		s.Schedule.State.LimitedActions = true
		s.Schedule.State.RemainingActions = 0
		if budget {
			s.Schedule.State.RemainingActions = 2
			if time.Until(now.Truncate(time.Hour).Add(time.Hour)) < 10*time.Minute {
				s.Schedule.Spec.Interval[0].Phase = durationpb.New(30 * time.Minute)
			}
		}
	}
	selected := arrivals || name == "scheduler_selected_skip" || name == "scheduler_selected_buffer" || name == "scheduler_pending_update" || resume
	if selected {
		batch[0].Attempt = 1
		if !openSlot {
			batch[1].Attempt = -1
		}
		seed.State.InvokerState.LastProcessedTime = timestamppb.New(now)
	}
	if name == "scheduler_unblocked_buffer" {
		batch[0].Attempt = -1
	}
	if pendingPatch {
		batch[0].Attempt = 1
		seed.State.InvokerState.LastProcessedTime = timestamppb.New(now)
		seed.State.InvokerState.BufferedStarts = batch[:1]
	} else if !live && !hourly {
		seed.State.InvokerState.BufferedStarts = batch
	}
	starts := []*schedulespb.BufferedStart{batch[0], batch[deferredIndex]}
	if openSlot {
		starts[1] = proto.Clone(starts[1]).(*schedulespb.BufferedStart)
		starts[1].Attempt = -1
	}
	counts := func(actions int64) error {
		_, root, err := schedulerRoot(ctx, ns, id, true)
		if err != nil {
			return err
		}
		if live && root.GetConflictToken() != token {
			return fmt.Errorf("patch token %d want %d", root.GetConflictToken(), token)
		}
		if hourly {
			charged := max(actions, 1)
			state := root.GetSchedule().GetState()
			if state.GetPaused() || !state.GetLimitedActions() || state.GetRemainingActions() != 2-charged || root.GetConflictToken() != s.ConflictToken+charged {
				return fmt.Errorf("hourly actions=%d selected=%d state=%v token=%d", actions, charged, state, root.GetConflictToken())
			}
		}
		if root.GetInfo().GetActionCount() != actions || root.GetInfo().GetOverlapSkipped() != skipped {
			return fmt.Errorf("persisted counts want actions=%d skipped=%d got %v", actions, skipped, root.GetInfo())
		}
		if budget {
			state := root.GetSchedule().GetState()
			if !state.GetLimitedActions() || state.GetRemainingActions() != 2 || (actions > 0 && state.GetPaused()) {
				return fmt.Errorf("unexpected automatic action budget: %v", state)
			}
			if !state.GetPaused() {
				phase := s.Schedule.Spec.Interval[0].GetPhase().AsDuration()
				_, err := checkGeneratorRow(ctx, ns, id, time.Hour, phase, 2, root.GetInfo().GetUpdateTime())
				return err
			}
		}
		return nil
	}
	var first, second string
	var replayUpdate func(schedulerpb.SchedulerServiceClient) error
	var done *schedulerpb.InvokerState
	env.Cluster.HoldSchedulerReply = !stable
	defer func() { env.Cluster.HoldSchedulerReply = false }()
	err = run(owner, func(c schedulerpb.SchedulerServiceClient) error {
		if _, err := c.CreateFromMigrationState(ctx, seed); err != nil {
			return err
		}
		if live {
			_, root, err := schedulerRoot(ctx, ns, id, true)
			if err != nil {
				return err
			}
			token = root.GetConflictToken()
			for n, policy := range policies {
				if pendingPatch && n == 0 {
					if err := eventually(ctx, 40*time.Second, func() error {
						_, inv, _, err := schedulerCallbackRows(ctx, ns, id)
						if err != nil {
							return err
						}
						if len(inv.GetBufferedStarts()) != 1 || !proto.Equal(inv.BufferedStarts[0], starts[0]) || !inv.GetLastProcessedTime().AsTime().Equal(now) {
							return fmt.Errorf("imported leader changed before patches: %v", inv)
						}
						desc, err := env.Client.DescribeWorkflowExecution(ctx, starts[0].WorkflowId, "")
						if err != nil {
							return err
						}
						first = desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()
						if first == "" || !env.Cluster.SchedulerReplyHeld(starts[0].RequestId, starts[0].WorkflowId, first) {
							return fmt.Errorf("waiting for imported leader reply")
						}
						return singleSchedulerTarget(ctx, ns, id)
					}); err != nil {
						return err
					}
					continue
				}
				// Align the first pair to a fresh second for the collision control.
				if collision && n == 0 {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(time.Until(time.Now().Truncate(time.Second).Add(time.Second))):
					}
				}
				if !collision && n == deferredIndex {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(time.Second):
					}
				}
				req := triggerRequest(env, ns, id, policy)
				patches = append(patches, req)
				if err := send(c, req); err != nil {
					return fmt.Errorf("trigger %d: %w", n, err)
				}
				token++
				if err := send(c, req); err != nil {
					return fmt.Errorf("repeat trigger %d: %w", n, err)
				}
				if err := eventually(ctx, 10*time.Second, func() error {
					_, i, _, err := schedulerCallbackRows(ctx, ns, id)
					if err != nil {
						return err
					}
					retained := 1
					if n >= deferredIndex {
						retained++
					}
					if len(i.BufferedStarts) != retained {
						return fmt.Errorf("trigger %d: %v", n, i)
					}
					for k, b := range i.BufferedStarts {
						if k == 0 && n == 0 || k == 1 && n == deferredIndex {
							if err := verifyTrigger(b, ns, id, token, policies[n]); err != nil {
								return err
							}
							starts[k] = b
						}
						if b.RequestId != starts[k].RequestId || b.Attempt != []int64{1, -1}[k] {
							return fmt.Errorf("trigger %d ordering %v", n, i)
						}
					}
					_, root, err := schedulerRoot(ctx, ns, id, true)
					if err != nil {
						return err
					}
					var actions int64
					if stable {
						first = i.BufferedStarts[0].RunId
						if first == "" {
							return fmt.Errorf("waiting for first start acknowledgment")
						}
						actions = 1
					}
					if root.GetConflictToken() != token || root.GetInfo().GetOverlapSkipped() != int64(n+1-retained) || root.GetInfo().GetActionCount() != actions {
						return fmt.Errorf("trigger %d counts %v", n, root)
					}
					return nil
				}); err != nil {
					return err
				}
			}
		}
		if live && (starts[0].WorkflowId == starts[1].WorkflowId) != collision {
			return fmt.Errorf("unexpected target IDs %s %s", starts[0].WorkflowId, starts[1].WorkflowId)
		}
		if stable {
			return singleSchedulerTarget(ctx, ns, id)
		}
		var pending, waiting *schedulespb.BufferedStart
		if err := eventually(ctx, 40*time.Second, func() error {
			_, i, _, err := schedulerCallbackRows(ctx, ns, id)
			if err != nil {
				return err
			}
			if len(i.BufferedStarts) != 2 {
				return fmt.Errorf("want two retained: %v", i)
			}
			a, b := i.BufferedStarts[0], i.BufferedStarts[1]
			if hourly {
				for index, actual := range i.BufferedStarts {
					expected := starts[index]
					if actual.Manual || actual.WorkflowId != expected.WorkflowId || !proto.Equal(actual.NominalTime, expected.NominalTime) || !proto.Equal(actual.ActualTime, expected.ActualTime) {
						return fmt.Errorf("hourly identity %v want %v", actual, expected)
					}
				}
			}
			if (selected || pendingPatch) && (!proto.Equal(a, starts[0]) || !proto.Equal(b, starts[1])) {
				return fmt.Errorf("selected batch changed before acknowledgment: %v", i)
			}
			if selected {
				mark := i.GetLastProcessedTime().AsTime()
				if (arrivals && !mark.After(now)) || (!arrivals && !mark.Equal(now)) {
					return fmt.Errorf("unexpected processing mark %v after import at %v (arrivals=%t)", mark, now, arrivals)
				}
			}
			if a.RequestId != starts[0].RequestId || a.Attempt != 1 || a.RunId != "" || b.RequestId != starts[1].RequestId || b.Attempt != -1 || b.RunId != "" {
				return fmt.Errorf("selection %v", i)
			}
			d, err := env.Client.DescribeWorkflowExecution(ctx, a.WorkflowId, "")
			if err != nil {
				return err
			}
			if pendingPatch && first != d.GetWorkflowExecutionInfo().GetExecution().GetRunId() {
				return fmt.Errorf("patch replaced imported run %s", first)
			}
			first = d.GetWorkflowExecutionInfo().GetExecution().GetRunId()
			if first == "" || !env.Cluster.SchedulerReplyHeld(a.RequestId, a.WorkflowId, first) {
				return fmt.Errorf("waiting for first reply %v", i)
			}
			if a.OverlapPolicy != starts[0].OverlapPolicy || b.OverlapPolicy != starts[1].OverlapPolicy {
				return fmt.Errorf("wrong retained policies %v", i)
			}
			if err := counts(0); err != nil {
				return err
			}
			pending, waiting = a, b
			return singleSchedulerTarget(ctx, ns, id)
		}); err != nil {
			return err
		}
		if err := pendingSchedulerTask(ctx, ns, id, true); err != nil {
			return err
		}
		if name == "scheduler_pending_update" || resume {
			states := []bool{true}
			if resume {
				states = []bool{false, true, false}
			}
			for _, paused := range states {
				var updateErr error
				replayUpdate, updateErr = updatePendingState(ctx, c, env.Namespace, ns, id, paused)
				if updateErr != nil {
					return updateErr
				}
				_, inv, _, err := schedulerCallbackRows(ctx, ns, id)
				if err != nil {
					return err
				}
				if len(inv.GetBufferedStarts()) != 2 || !proto.Equal(inv.BufferedStarts[0], pending) || !proto.Equal(inv.BufferedStarts[1], waiting) || !inv.GetLastProcessedTime().AsTime().Equal(now) {
					return fmt.Errorf("pending starts changed after paused=%t: %v", paused, inv)
				}
			}
		}
		if err := replaceSchedulerOwner(ctx, env, ns, id, pending, first, owner, recovery, waiting); err != nil {
			return err
		}
		if err := counts(0); err != nil {
			return err
		}
		if err := env.Cluster.ReleaseSchedulerReply(); err != nil {
			return err
		}
		return eventually(ctx, 40*time.Second, func() error {
			_, i, _, err := schedulerCallbackRows(ctx, ns, id)
			if err != nil {
				return err
			}
			if len(i.BufferedStarts) != 2 || i.BufferedStarts[0].RunId != first || !proto.Equal(i.BufferedStarts[1], waiting) {
				return fmt.Errorf("waiting for first acknowledgment %v", i)
			}
			return singleSchedulerTarget(ctx, ns, id)
		})
	})
	if err != nil {
		return err
	}
	env.Cluster.HoldSchedulerReply = false
	result := func(n int, runID string) string {
		value := id + ":" + starts[n].WorkflowId
		if collision {
			value += ":" + runID
		}
		return value
	}
	owners := []string{recovery, recovery, cluster.Go}
	if stable {
		owners = owners[:2]
	}
	for phase, impl := range owners {
		err = run(impl, func(c schedulerpb.SchedulerServiceClient) error {
			if replayUpdate != nil {
				if err := replayUpdate(c); err != nil {
					return err
				}
			}
			if live {
				for _, req := range patches {
					if err := send(c, req); err != nil {
						return fmt.Errorf("replay after handoff: %w", err)
					}
				}
				if phase == 0 {
					if err := counts(1); err != nil {
						return err
					}
					for _, policy := range []enumspb.ScheduleOverlapPolicy{skip, buffer} {
						req := triggerRequest(env, ns, id, policy)
						if err := send(c, req); err != nil {
							return err
						}
						patches = append(patches, req)
						token++
						skipped++
					}
					if err := eventually(ctx, 10*time.Second, func() error { return counts(1) }); err != nil {
						return err
					}
				}
			}
			if phase == 0 {
				if err := counts(1); err != nil {
					return err
				}
				if err := singleSchedulerTarget(ctx, ns, id); err != nil {
					return err
				}
				w := worker.New(env.Client, target.TaskQueue.Name, worker.Options{})
				wf := bufferedWorkflow
				if collision {
					wf = collisionWorkflow
				}
				w.RegisterWorkflowWithOptions(wf, workflow.RegisterOptions{Name: "completeWorkflow"})
				if err := w.Start(); err != nil {
					return err
				}
				defer w.Stop()
				if err := wantResult(ctx, env.Client.GetWorkflow(ctx, starts[0].WorkflowId, first), result(0, first)); err != nil {
					return err
				}
			}
			if err := eventually(ctx, 45*time.Second, func() error {
				_, i, last, err := schedulerCallbackRows(ctx, ns, id)
				if err != nil {
					return err
				}
				if len(i.BufferedStarts) != 2 {
					return fmt.Errorf("waiting for two actions %v", i)
				}
				want, err := dc.ToPayload(result(1, i.GetBufferedStarts()[1].GetRunId()))
				if err != nil {
					return err
				}
				if len(i.BufferedStarts) != 2 || !proto.Equal(last.Success, want) || last.Failure != nil {
					return fmt.Errorf("completion %v last %v", i, last)
				}
				a, b := i.BufferedStarts[0], i.BufferedStarts[1]
				if a.RunId != first || b.RunId == "" || b.RunId == first || a.RequestId != starts[0].RequestId || b.RequestId != starts[1].RequestId || !proto.Equal(b.DesiredTime, a.GetCompleted().GetCloseTime()) || a.GetCompleted().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED || b.GetCompleted().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED || !a.HasCallback || !b.HasCallback {
					return fmt.Errorf("order %v", i)
				}
				if done != nil && (!proto.Equal(done.BufferedStarts[0], a) || !proto.Equal(done.BufferedStarts[1], b)) {
					return fmt.Errorf("changed completed action %v", i)
				}
				if err := counts(2); err != nil {
					return err
				}
				done = i
				second = b.RunId
				return schedulerTargetCount(ctx, ns, id, 2)
			}); err != nil {
				return err
			}
			for n, rid := range []string{first, second} {
				it := env.Client.GetWorkflowHistory(ctx, starts[n].WorkflowId, rid, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				event, err := it.Next()
				if err != nil {
					return err
				}
				attrs := event.GetWorkflowExecutionStartedEventAttributes()
				var last *commonpb.Payloads
				if n == 1 {
					last, err = dc.ToPayloads(result(0, first))
					if err != nil {
						return err
					}
				}
				if !proto.Equal(attrs.GetInput(), input) || !proto.Equal(attrs.GetLastCompletionResult(), last) {
					return fmt.Errorf("unexpected history %d %v", n, attrs)
				}
			}
			if phase == 2 {
				d, err := c.DescribeSchedule(ctx, describe)
				if err != nil {
					return err
				}
				info := d.GetFrontendResponse().GetInfo()
				if hourly && len(info.GetFutureActionTimes()) != 0 {
					return fmt.Errorf("exhausted hourly schedule has future actions: %v", info)
				}
				if budget && len(info.GetFutureActionTimes()) != 2 {
					return fmt.Errorf("Go expected two future actions, got %v", info)
				}
				if info.GetActionCount() != 2 || info.GetOverlapSkipped() != skipped || info.GetBufferSize() != 0 || len(info.GetRunningWorkflows()) != 0 || len(info.GetRecentActions()) != 2 || info.RecentActions[0].GetStartWorkflowResult().GetRunId() != first || info.RecentActions[1].GetStartWorkflowResult().GetRunId() != second {
					return fmt.Errorf("Go counts/order %v", info)
				}
			}
			fmt.Printf("scheduler buffer batch=%s skipped=%d deferredIndex=%d from=%s to=%s phase=%d first=%s second=%s executions=2 ordered=true payloads=true\n", name, skipped, deferredIndex, owner, recovery, phase, first, second)
			return nil
		})
		if err != nil {
			return fmt.Errorf("phase %d: %w", phase, err)
		}
	}
	return nil
}
