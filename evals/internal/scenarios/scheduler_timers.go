package scenarios

import (
	"context"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const timerInterval = 20 * time.Second

func checkTimerRegistration(ctx context.Context, env *Env, ref []byte, start *schedulespb.BufferedStart, saved **callbackpb.CallbackState) error {
	var root persistencepb.ChasmComponentRef
	if err := proto.Unmarshal(ref, &root); err != nil {
		return err
	}
	run := env.Client.GetWorkflow(ctx, start.WorkflowId, start.RunId)
	cb, err := drainCallback(ctx, root.NamespaceId, run)
	if err != nil {
		return err
	}
	nexus := cb.GetCallback().GetNexus()
	raw, request, err := chasm.UnpackNexusCallbackToken(nexus.GetHeader()["temporal-callback-token"])
	var target persistencepb.ChasmComponentRef
	if err != nil || proto.Unmarshal(raw, &target) != nil || nexus.GetUrl() != chasm.NexusCompletionHandlerURL ||
		target.NamespaceId != root.NamespaceId || target.BusinessId != root.BusinessId || target.RunId == "" || target.RunId != root.RunId ||
		target.ArchetypeId != root.ArchetypeId || len(target.ComponentPath) != 0 || request != start.RequestId || cb.RequestId != request || cb.RegistrationTime == nil {
		return fmt.Errorf("wrong scheduler callback for %s: %v", start.RunId, target.String())
	}
	if *saved != nil && (!proto.Equal((*saved).Callback, cb.Callback) || !proto.Equal((*saved).RegistrationTime, cb.RegistrationTime)) {
		return fmt.Errorf("registration changed for %s", start.RunId)
	}
	if start.Completed == nil {
		if cb.GetStatus() != callbackpb.CALLBACK_STATUS_STANDBY || cb.Attempt != 0 {
			return fmt.Errorf("expected standby callback: %v", cb)
		}
		if *saved == nil {
			*saved = cb
		}
	} else if err := verifySuccess(cb, 1); err != nil {
		return err
	}
	fmt.Printf("scheduler registration target=%s root=%s request=%s registered=%v attempts=%d count=1\n", start.RunId, root.RunId, request, cb.RegistrationTime.AsTime(), cb.Attempt)
	return nil
}

func replayTimerRegistration(ctx context.Context, env *Env, id string, target *workflowpb.NewWorkflowExecutionInfo, start *schedulespb.BufferedStart, saved *callbackpb.CallbackState, replayOnly bool) error {
	raw, key, err := chasm.UnpackNexusCallbackToken(saved.GetCallback().GetNexus().GetHeader()["temporal-callback-token"])
	if err != nil || key != start.RequestId {
		return fmt.Errorf("invalid saved scheduler token: %v", err)
	}
	send := func(workflowID, requestID string, ref []byte) (*workflowservice.StartWorkflowExecutionResponse, error) {
		callback, err := chasm.GenerateNexusCallback(ref, requestID, true)
		if err != nil {
			return nil, err
		}
		return env.Client.WorkflowService().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
			Namespace: env.Namespace, WorkflowId: workflowID, RequestId: requestID,
			Identity:     "temporal-scheduler-" + env.Namespace + "-" + id,
			WorkflowType: target.WorkflowType, TaskQueue: target.TaskQueue, Input: target.Input,
			WorkflowIdReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
			CompletionCallbacks:   []*commonpb.Callback{callback},
		})
	}
	var unrelated persistencepb.ChasmComponentRef
	if err := proto.Unmarshal(raw, &unrelated); err != nil {
		return err
	}
	if replayOnly {
		unrelated.RunId = uuid.NewString()
		stale, err := proto.Marshal(&unrelated)
		if err != nil {
			return err
		}
		_, err = send(start.WorkflowId, start.RequestId, stale)
		if rejection := serviceerror.ToStatus(err); rejection.Code() != codes.InvalidArgument || rejection.Message() != "scheduler registration mismatch" {
			return fmt.Errorf("expected stale scheduler run rejection: %v", err)
		}
		_, err = send(start.WorkflowId+"-missing", start.RequestId, raw)
		rejection := serviceerror.ToStatus(err)
		if os.Getenv("SCHEDULER_FIRST_GRANT") == "1" {
			if rejection.Code() != codes.InvalidArgument || rejection.Message() != "scheduler grant mismatch" {
				return fmt.Errorf("expected unrelated target grant rejection: %v", err)
			}
		} else if rejection.Code() != codes.NotFound {
			return fmt.Errorf("expected missing replay target rejection: %v", err)
		}
		fmt.Printf("scheduler replay rejected stale generation and missing target for %s\n", start.RequestId)
	}
	unrelated.NamespaceId = uuid.NewString()
	foreign, err := proto.Marshal(&unrelated)
	if err != nil {
		return err
	}
	_, err = send(start.WorkflowId+"-foreign", "sched-auto-"+uuid.NewString(), foreign)
	if rejection := serviceerror.ToStatus(err); rejection.Code() != codes.InvalidArgument || rejection.Message() != "internal callback must target the same namespace" {
		return fmt.Errorf("expected cross-namespace callback rejection: %v", err)
	}
	replay, err := send(start.WorkflowId, start.RequestId, raw)
	if err != nil || replay.GetRunId() != start.RunId {
		return fmt.Errorf("expected registration replay on %s: %v %v", start.RunId, replay, err)
	}
	fmt.Printf("scheduler registration replay run=%s request=%s foreign=InvalidArgument\n", start.RunId, start.RequestId)
	return nil
}

func SchedulerTimerSkip(original string) Scenario {
	return schedulerScenario(original, "scheduler_timer_skip")
}

func SchedulerPendingTimers(original string) Scenario {
	return schedulerScenario(original, "scheduler_pending_timers")
}

func SchedulerTimerRestart(original string) Scenario {
	return schedulerScenario(original, "scheduler_timer_restart")
}

func SchedulerTimerOverlap(original string) Scenario {
	return schedulerScenario(original, "scheduler_timer_overlap")
}

func SchedulerTimerFull(original string) Scenario {
	return schedulerScenario(original, "scheduler_timer_full")
}

func SchedulerTimerQueued(original string) Scenario {
	return schedulerScenario(original, "scheduler_timer_queued")
}

func SchedulerTimerAll(original string) Scenario {
	return schedulerScenario(original, "scheduler_timer_all")
}

func SchedulerTimerAllLimited(original string) Scenario {
	return schedulerScenario(original, "scheduler_timer_all_limited")
}

func SchedulerTimerAllMixed(original string) Scenario {
	return schedulerScenario(original, "scheduler_timer_all_mixed")
}

func checkSchedulerTimers(ctx context.Context, env *Env, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, seed *schedulerpb.CreateFromMigrationStateRequest, owners [2]string, name string) error {
	handoffTick, releaseTick := 1, 2
	pendingCancel := name == "scheduler_timer_cancel_restart" || name == "scheduler_timer_cancel_pending"
	if name == "scheduler_timer_queued" || pendingCancel {
		handoffTick = 2
	}
	if name == "scheduler_timer_full" || name == "scheduler_timer_queued" {
		releaseTick = 4
	}
	budget, policy := 2, enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE
	if name == "scheduler_timer_all" || name == "scheduler_timer_all_limited" || name == "scheduler_timer_all_mixed" {
		handoffTick, releaseTick = 3, 4
		policy = enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL
		if name == "scheduler_timer_all" {
			budget = 4
		}
	}
	cancelOther := name == "scheduler_timer_cancel" || pendingCancel
	if cancelOther {
		policy = enumspb.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER
	}
	restartTermination := name == "scheduler_timer_terminate_restart"
	terminateOther := name == "scheduler_timer_terminate" || restartTermination
	if terminateOther {
		policy = enumspb.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER
	}
	overlap := terminateOther || cancelOther || name == "scheduler_timer_overlap" || releaseTick > 2
	skipOverlap := name == "scheduler_timer_skip"
	lastTick := releaseTick + 1
	if skipOverlap {
		policy = enumspb.SCHEDULE_OVERLAP_POLICY_SKIP
		lastTick++
	}
	capacity := budget
	if policy == enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL {
		capacity = releaseTick
	}
	skips := func(tick int) int64 {
		if skipOverlap && tick >= 2 {
			return 1
		}
		return int64(max(0, min(tick, releaseTick)-capacity))
	}
	selected := func(tick int) int {
		if skipOverlap && tick >= 2 {
			tick--
		}
		return min(tick, budget)
	}
	s := seed.State.SchedulerState
	ns, id := seed.NamespaceId, s.ScheduleId
	s.Schedule.State.Paused = false
	s.Schedule.State.LimitedActions = true
	s.Schedule.State.RemainingActions = int64(budget)
	s.Schedule.Policies.OverlapPolicy = policy
	target := s.Schedule.Action.GetStartWorkflow()
	target.WorkflowType.Name = "completeWorkflow"
	input, err := converter.GetDefaultDataConverter().ToPayloads(id)
	if err != nil {
		return err
	}
	target.Input = input
	w := worker.New(env.Client, target.TaskQueue.Name, worker.Options{})
	wf := bufferedWorkflow
	if cancelOther {
		wf = cancelTimerWorkflow
	}
	w.RegisterWorkflowWithOptions(wf, workflow.RegisterOptions{Name: "completeWorkflow"})
	blocked := overlap || skipOverlap
	if !blocked {
		if err := w.Start(); err != nil {
			return err
		}
		defer w.Stop()
	}
	var first time.Time
	runs := make([]string, budget)
	waiters := make([]*schedulespb.BufferedStart, 0, capacity-1)
	armed := func(at time.Time) error {
		generator, meta, err := readGenerator(ctx, ns, id)
		if err != nil {
			return err
		}
		for _, task := range meta.GetComponentAttributes().GetPureTasks() {
			if task.GetScheduledTime().AsTime().Equal(at) && generator.GetLastProcessedTaskTime().AsTime().Before(at) && time.Now().Before(at) {
				return nil
			}
		}
		return fmt.Errorf("expected pending generator wake %v: %v", at, generator)
	}
	var registration *callbackpb.CallbackState
	var leader *schedulespb.BufferedStart
	check := func(tick int) error {
		generated := selected(tick)
		count := generated
		if blocked && !terminateOther && !skipOverlap {
			generated = min(tick, capacity)
			count = 1
		}
		generator, _, err := readGenerator(ctx, ns, id)
		if err != nil {
			return err
		}
		boundary := first.Add(time.Duration(tick-1) * timerInterval)
		if generator.GetLastProcessedTaskTime().AsTime().Before(boundary) || generator.GetLastProcessedTime().AsTime().Before(boundary) || len(generator.FutureActionTimes) != budget-count {
			return fmt.Errorf("waiting for tick %d at %v: %v", tick, boundary, generator)
		}
		_, root, err := schedulerRoot(ctx, ns, id, true)
		if err != nil {
			return err
		}
		state := root.GetSchedule().GetState()
		if state.GetPaused() || !state.GetLimitedActions() || state.GetRemainingActions() != int64(budget-count) || root.GetConflictToken() != s.ConflictToken+int64(count) || root.GetInfo().GetActionCount() != int64(count) || root.GetInfo().GetOverlapSkipped() != skips(tick) {
			return fmt.Errorf("tick %d unexpected scheduler state: %v", tick, root)
		}
		ref, inv, _, err := schedulerCallbackRows(ctx, ns, id)
		if err != nil {
			return err
		}
		if len(inv.BufferedStarts) != generated {
			return fmt.Errorf("tick %d unexpected invoker: %v", tick, inv)
		}
		if terminateOther && blocked && tick == 2 {
			if inv.BufferedStarts[0].Completed != nil || inv.BufferedStarts[1].Completed == nil {
				return fmt.Errorf("expected active replacement before retained leader: %v", inv)
			}
			slices.Reverse(inv.BufferedStarts)
		}
		for index, start := range inv.BufferedStarts {
			fire := first.Add(time.Duration(index) * timerInterval)
			if skipOverlap && index == 1 {
				fire = fire.Add(timerInterval)
			}
			key := fmt.Appendf(nil, "%q-%q-%d-%d-%d", ns, id, s.ConflictToken+int64(min(index, 1)), fire.UnixMilli(), fire.UnixMilli())
			if start.Manual || start.RequestId != "sched-auto-"+uuid.NewSHA1(uuid.Nil, key).String() || start.WorkflowId != target.WorkflowId+"-"+fire.Format(time.RFC3339) ||
				!start.ActualTime.AsTime().Equal(fire) || !start.NominalTime.AsTime().Equal(fire) || start.OverlapPolicy != policy {
				return fmt.Errorf("tick %d unexpected action %v", tick, start)
			}
			if blocked && !terminateOther && index > 0 {
				if start.Attempt != -1 || start.RunId != "" || start.StartTime != nil || start.HasCallback || start.Completed != nil {
					return fmt.Errorf("expected deferred timer: %v", start)
				}
				if len(waiters) == index-1 {
					waiters = append(waiters, proto.Clone(start).(*schedulespb.BufferedStart))
				} else if !proto.Equal(waiters[index-1], start) {
					return fmt.Errorf("deferred timer changed: %v -> %v", waiters[index-1], start)
				}
				continue
			}
			if overlap && !terminateOther && index > 0 && (index > len(waiters) || start.RequestId != waiters[index-1].RequestId) {
				return fmt.Errorf("tick %d selected request %s out of FIFO order at position %d", tick, start.RequestId, index)
			}
			if start.RunId == "" || runs[index] != "" && runs[index] != start.RunId || slices.Contains(runs[:index], start.RunId) {
				return fmt.Errorf("tick %d unexpected run %v", tick, start)
			}
			if terminateOther && tick >= 2 && index == 0 {
				if start.GetCompleted().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED {
					return fmt.Errorf("expected terminated leader: %v", start)
				}
			} else if blocked {
				if !start.HasCallback || start.StartTime == nil || start.Completed != nil {
					return fmt.Errorf("expected active leader: %v", start)
				}
			} else if cancelOther && index == 0 {
				if start.GetCompleted().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED {
					return fmt.Errorf("expected canceled leader: %v", start)
				}
			} else if start.GetCompleted().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
				return fmt.Errorf("waiting for completed timer: %v", start)
			} else if overlap && index > 0 && !proto.Equal(start.DesiredTime, inv.BufferedStarts[index-1].Completed.CloseTime) {
				return fmt.Errorf("timer was not released by leader completion: %v", inv)
			}
			runs[index] = start.RunId
		}
		if skipOverlap {
			if err := checkTimerRegistration(ctx, env, ref, inv.BufferedStarts[0], &registration); err != nil {
				return err
			}
			leader = inv.BufferedStarts[0]
		}
		if terminateOther && tick >= 2 {
			if err := checkTimerTermination(ctx, env, id, inv); err != nil {
				return err
			}
		}
		if cancelOther && tick >= 2 {
			if err := checkTimerCancellation(ctx, env, id, inv, blocked); err != nil {
				return err
			}
		}
		return schedulerTargetCount(ctx, ns, id, count)
	}
	release := func() error {
		if err := w.Start(); err != nil {
			return err
		}
		blocked = false
		return nil
	}
	for index, owner := range owners {
		err := run(owner, func(c schedulerpb.SchedulerServiceClient) error {
			if index == 0 {
				now := time.Now().UTC()
				first = now.Truncate(timerInterval).Add(timerInterval)
				if first.Sub(now) < 5*time.Second {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(time.Until(first)):
					}
					first = first.Add(timerInterval)
				}
				seed.State.GeneratorState.LastProcessedTime = timestamppb.Now()
				if _, err := c.CreateFromMigrationState(ctx, seed); err != nil {
					return err
				}
			} else if restartTermination {
				fmt.Printf("scheduler termination recovery owner=%s pid=%d leader=%s\n", owner, env.Cluster.PIDs()["history"], runs[0])
			} else if err := check(handoffTick); err != nil {
				return err
			} else if skipOverlap {
				if err := replayTimerRegistration(ctx, env, id, target, leader, registration, false); err != nil {
					return err
				}
				if err := check(handoffTick); err != nil {
					return fmt.Errorf("after registration replay: %w", err)
				}
			} else if len(waiters) > 0 {
				fmt.Printf("scheduler queued takeover owner=%s active=%s deferred=%d first=%s\n", owner, runs[0], len(waiters), waiters[0].RequestId)
				if handoffTick == releaseTick {
					if err := release(); err != nil {
						return err
					}
					defer w.Stop()
					if err := eventually(ctx, 15*time.Second, func() error { return check(releaseTick) }); err != nil {
						return err
					}
				}
			}
			for tick := index*handoffTick + 1; tick <= lastTick; tick++ {
				at := first.Add(time.Duration(tick-1) * timerInterval)
				if !restartTermination || tick != 2 {
					if err := eventually(ctx, 4*time.Second, func() error { return armed(at) }); err != nil {
						return err
					}
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(time.Until(at)):
					}
				}
				if err := eventually(ctx, 15*time.Second, func() error { return check(tick) }); err != nil {
					return err
				}
				if blocked && tick >= 2 {
					if skipOverlap {
						fmt.Printf("scheduler skip from=%s to=%s active=%s deferred=0 remaining=1 executions=1 tick=%d skipped=%d\n", owners[0], owners[1], runs[0], tick, skips(tick))
					} else if !terminateOther {
						fmt.Printf("scheduler timer overlap from=%s to=%s active=%s deferred=%d remaining=%d executions=1 tick=%d skipped=%d owner=%s waiter=%s\n", owners[0], owners[1], runs[0], len(waiters), budget-1, tick, skips(tick), owner, waiters[0].RequestId)
					}
					if index == 0 && tick == handoffTick {
						return armed(at.Add(timerInterval))
					}
					if tick < releaseTick {
						continue
					}
					if err := release(); err != nil {
						return err
					}
					defer w.Stop()
					if err := eventually(ctx, 15*time.Second, func() error { return check(tick) }); err != nil {
						return err
					}
					if capacity > budget {
						fmt.Printf("scheduler exhausted owner=%s queued=%d selected=%d discarded=%d skipped=%d first=%s\n", owner, len(waiters), budget-1, len(waiters)-(budget-1), skips(tick), waiters[0].RequestId)
					}
				}
				fmt.Printf("scheduler timers from=%s to=%s owner=%s tick=%d at=%s remaining=%d runs=%v\n", owners[0], owners[1], owner, tick, at.Format(time.RFC3339), budget-selected(tick), runs)
				if index == 0 && tick == handoffTick {
					if restartTermination {
						if err := armed(at.Add(timerInterval)); err != nil {
							return err
						}
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-time.After(time.Until(at.Add(timerInterval - 3*time.Second))):
						}
						return crashPendingTermination(ctx, env, ns, id, runs[0])
					}
					return armed(at.Add(timerInterval))
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}
