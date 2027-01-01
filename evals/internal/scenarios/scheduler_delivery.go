package scenarios

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/serviceerror"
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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Go may persist a transient start failure while the previous History owner
// shuts down. Only a later attempt with a retry deadline may differ.
func samePendingAction(previous, current *schedulespb.BufferedStart, owner string) bool {
	if owner == cluster.Go && current.Attempt > previous.Attempt && current.BackoffTime != nil && current.BackoffTime.AsTime().After(previous.GetBackoffTime().AsTime()) {
		previous = proto.Clone(previous).(*schedulespb.BufferedStart)
		previous.Attempt = current.Attempt
		previous.BackoffTime = current.BackoffTime
	}
	return proto.Equal(previous, current)
}

func checkRetryDispatch(events []*historypb.HistoryEvent, attempt int32) error {
	if len(events) < 3 || events[0].EventTime == nil || events[1].EventTime == nil || events[2].EventTime == nil {
		return fmt.Errorf("incomplete retry dispatch for attempt %d", attempt)
	}
	start := events[0].GetWorkflowExecutionStartedEventAttributes()
	delay := start.GetFirstWorkflowTaskBackoff().AsDuration()
	due := events[0].EventTime.AsTime().Add(delay)
	scheduled := events[1].EventTime.AsTime()
	started := events[2].EventTime.AsTime()
	timedOut := events[2].GetWorkflowExecutionTimedOutEventAttributes() != nil
	if start.GetAttempt() != attempt || delay != time.Second || events[1].GetWorkflowTaskScheduledEventAttributes() == nil ||
		(!timedOut && events[2].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != events[1].EventId) || scheduled.Before(due) || started.Before(scheduled) {
		return fmt.Errorf("invalid retry dispatch attempt=%d delay=%v due=%v scheduled=%v started=%v", attempt, delay, due, scheduled, started)
	}
	fmt.Printf("scheduler retry attempt=%d backoff=%v scheduled-after-due=%v\n", attempt, delay, scheduled.Sub(due))
	return nil
}

func SchedulerEarly(original string) Scenario {
	return schedulerScenario(original, "scheduler_early")
}

func SchedulerChain(original string) Scenario {
	return schedulerScenario(original, "scheduler_chain")
}

func SchedulerDeliveryRetry(original, name string) Scenario {
	return schedulerScenario(original, name)
}

func SchedulerDelivery(original string) Scenario {
	return schedulerScenario(original, "scheduler_delivery")
}

func SchedulerPendingDue(original string) Scenario {
	return schedulerScenario(original, "scheduler_pending_due")
}

// Rust recovers the pending invocation from History on each restart.
func checkSchedulerDelivery(ctx context.Context, env *Env, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, seed *schedulerpb.CreateFromMigrationStateRequest, describe *schedulerpb.DescribeScheduleRequest, recovery string) error {
	s := seed.State.SchedulerState
	ns, id := seed.NamespaceId, s.ScheduleId
	outage := strings.HasPrefix(id, "retry-delivery-")
	lostAck := outage && os.Getenv("EVALS_SCENARIO") == "scheduler_delivery_lost_ack"
	terminal := outage && os.Getenv("EVALS_SCENARIO") == "scheduler_delivery_terminal"
	repeated := outage && os.Getenv("EVALS_SCENARIO") == "scheduler_delivery_repeated"
	chain := recovery != "" && !outage
	reverse := strings.HasPrefix(id, "chain-reverse-")
	due := strings.HasPrefix(id, "chain-due-concurrent-")
	fire := time.Now().UTC().Truncate(time.Hour)
	checkDue := func(b *schedulespb.BufferedStart) error {
		_, root, err := schedulerRoot(ctx, ns, id, true)
		if err != nil {
			return err
		}
		state := root.GetSchedule().GetState()
		key := fmt.Appendf(nil, "%q-%q-%d-%d-%d", ns, id, s.ConflictToken, fire.UnixMilli(), fire.UnixMilli())
		if b.RequestId != "sched-auto-"+uuid.NewSHA1(uuid.Nil, key).String() || b.WorkflowId != id+"-target-"+fire.Format(time.RFC3339) ||
			!b.NominalTime.AsTime().Equal(fire) || !b.ActualTime.AsTime().Equal(fire) || state.GetPaused() || !state.GetLimitedActions() ||
			state.GetRemainingActions() != 0 || root.GetConflictToken() != s.ConflictToken+1 {
			return fmt.Errorf("unexpected hourly action %v state=%v token=%d", b, state, root.GetConflictToken())
		}
		return nil
	}
	early := strings.HasPrefix(id, "chain-reverse-early-") || strings.HasPrefix(id, "chain-early-")
	fence := strings.Contains(id, "-fence-")
	concurrent := strings.Contains(id, "-concurrent-")
	held := early || fence || concurrent
	pre := strings.HasPrefix(id, "chain-reverse-pre-") || strings.HasPrefix(id, "chain-pre-")
	if !chain {
		s.Schedule.State = &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: 1}
	}
	target := s.Schedule.Action.GetStartWorkflow()
	wantStatus := enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	var wantFailure *failurepb.Failure
	receipt, timeoutRetry := strings.CutPrefix(os.Getenv("SCHEDULER_RECEIPT_OUTCOME"), "timeout_")
	outcome, order, _ := strings.Cut(receipt, "-")
	rustContinuation := strings.HasSuffix(order, "-rustcan")
	order = strings.TrimSuffix(order, "-rustcan")
	timeoutExhaustion := timeoutRetry && outcome == "retry_timeout"
	retrying := outcome == "retry_success" || outcome == "retry_failure" || timeoutExhaustion
	var continuationTimeout *durationpb.Duration
	if timeoutExhaustion {
		continuationTimeout = durationpb.New(45 * time.Second)
	}
	resetChain := (outcome == "retry_failure" || (timeoutRetry && retrying)) && order == "retry-can-retry"
	mixedContinuation := resetChain || (outcome == "retry_success" && (order == "retry-can" || order == "can-retry"))
	if timeoutRetry {
		if !resetChain {
			return fmt.Errorf("invalid timeout retry chain %q", receipt)
		}
		target.WorkflowRunTimeout = durationpb.New(exhaustedRunTimeout)
	}
	if (rustContinuation && !mixedContinuation) || (order != "" && !mixedContinuation && (!retrying || (order != "go-rust" && order != "rust-go"))) {
		return fmt.Errorf("invalid scheduler retry order %q", order)
	}
	if retrying {
		target.RetryPolicy = &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumInterval: durationpb.New(time.Second), BackoffCoefficient: 1, MaximumAttempts: 3}
		if resetChain {
			target.RetryPolicy.MaximumAttempts = 2
		}
	}
	switch outcome {
	case "failure", "retry_failure":
		wantStatus = enumspb.WORKFLOW_EXECUTION_STATUS_FAILED
	case "cancellation":
		wantStatus = enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED
	case "timeout", "retry_timeout":
		wantStatus = enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT
		target.WorkflowRunTimeout = durationpb.New(exhaustedRunTimeout)
	}
	if !chain {
		target.TaskQueue.Name = "delivery-" + id
	}
	target.WorkflowType.Name = "completeWorkflow"
	dc := converter.GetDefaultDataConverter()
	input, err := dc.ToPayloads(id)
	if err != nil {
		return err
	}
	target.Input = input
	want, err := dc.ToPayload("completed:" + id)
	if err != nil {
		return err
	}
	var start *schedulespb.BufferedStart
	var beforeAck *schedulespb.BufferedStart
	failAttempt := func(blocker resetWorkflow, runID string, attempt int) (*failurepb.Failure, error) {
		failure := &failurepb.Failure{Message: fmt.Sprintf("retry %s attempt %d", id, attempt), FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "SchedulerRetry", Details: input},
		}}
		return failure, blocker.sendCommands(ctx, runID, &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_FailWorkflowExecutionCommandAttributes{
				FailWorkflowExecutionCommandAttributes: &commandpb.FailWorkflowExecutionCommandAttributes{Failure: failure},
			},
		})
	}
	complete := func(workflow, runID string) error {
		if wantStatus != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
			blocker := resetWorkflow{env: env, id: workflow, queue: target.TaskQueue.Name}
			if timeoutExhaustion {
				first, err := env.Client.GetWorkflowHistory(ctx, workflow, runID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
				attrs := first.GetWorkflowExecutionStartedEventAttributes()
				if err != nil || attrs.GetAttempt() != 2 || !proto.Equal(attrs.GetWorkflowRunTimeout(), continuationTimeout) || attrs.GetRetryPolicy().GetMaximumAttempts() != 2 {
					return fmt.Errorf("invalid final timeout start %v: %v", attrs, err)
				}
				deadline := first.EventTime.AsTime().Add(attrs.GetFirstWorkflowTaskBackoff().AsDuration() + continuationTimeout.AsDuration())
				if !time.Now().Before(deadline) {
					return fmt.Errorf("missed terminal timeout handoff: %v", deadline)
				}
				end, err := env.Client.GetWorkflowHistory(ctx, workflow, runID, true, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT).Next()
				link := end.GetWorkflowExecutionTimedOutEventAttributes()
				if err != nil || link.GetRetryState() != enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || link.GetNewExecutionRunId() != "" || end.GetEventTime().AsTime().Before(deadline.Add(-time.Millisecond)) {
					return fmt.Errorf("invalid exhausted timeout %v: %v", end, err)
				}
				fmt.Printf("scheduler timeout exhausted owner=%s run=%s attempt=2\n", original, runID)
			} else if retrying {
				failure, err := failAttempt(blocker, runID, int(target.RetryPolicy.MaximumAttempts))
				if err != nil {
					return err
				}
				events, err := blocker.history(ctx, runID)
				if err != nil || len(events) == 0 {
					return fmt.Errorf("missing exhausted history: %v", err)
				}
				closed := events[len(events)-1].GetWorkflowExecutionFailedEventAttributes()
				if closed.GetRetryState() != enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || closed.GetNewExecutionRunId() != "" || !proto.Equal(closed.GetFailure(), failure) {
					return fmt.Errorf("invalid exhausted retry: %v", closed)
				}
			} else if err := closeExhaustedTarget(ctx, blocker, runID, id, wantStatus); err != nil {
				return err
			}
			event, err := env.Client.GetWorkflowHistory(ctx, workflow, runID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT).Next()
			if err != nil {
				return err
			}
			switch wantStatus {
			case enumspb.WORKFLOW_EXECUTION_STATUS_FAILED:
				wantFailure = event.GetWorkflowExecutionFailedEventAttributes().GetFailure()
			case enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED:
				wantFailure = &failurepb.Failure{Message: "operation canceled", FailureInfo: &failurepb.Failure_CanceledFailureInfo{
					CanceledFailureInfo: &failurepb.CanceledFailureInfo{Details: event.GetWorkflowExecutionCanceledEventAttributes().GetDetails()},
				}}
			case enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
				wantFailure = &failurepb.Failure{Message: "operation exceeded internal timeout", FailureInfo: &failurepb.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{}}}
			}
			if wantFailure == nil {
				return fmt.Errorf("missing terminal failure for %s", runID)
			}
			want = nil
			return nil
		}
		w := worker.New(env.Client, target.TaskQueue.Name, worker.Options{})
		w.RegisterWorkflow(completeWorkflow)
		if err := w.Start(); err != nil {
			return err
		}
		defer w.Stop()
		return wantResult(ctx, env.Client.GetWorkflow(ctx, workflow, runID), "completed:"+id)
	}
	if strings.HasPrefix(id, "chain-reverse-retry-") {
		s.Schedule.State = &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: 1}
		start, err = checkTransferRetry(ctx, env, original, run, seed)
		if err != nil {
			return err
		}
	} else if chain {
		s.Schedule.State = &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: 1}
		if due {
			seed.State.GeneratorState.LastProcessedTime = timestamppb.New(fire.Add(-time.Second))
		} else if !reverse {
			seed.State.GeneratorState.LastProcessedTime = timestamppb.New(time.Now().UTC().Truncate(time.Hour).Add(-time.Hour))
		}
		var pending *schedulespb.BufferedStart
		var originalTransfer schedulerTask
		var observedAttempt int64
		var rid string
		for attempt := 0; attempt < 3; attempt++ {
			if attempt == 2 && originalTransfer != nil {
				env.Cluster.SchedulerQueueProbe = "hold:" + originalTransfer.GetRunId()
			}
			env.Cluster.BlockSchedulerDispatch = pre && attempt == 0
			env.Cluster.HoldSchedulerReply = held
			env.Cluster.DropSchedulerReply = !held && attempt < 2 && !env.Cluster.BlockSchedulerDispatch
			owner := original
			if reverse && attempt == 0 {
				owner = cluster.Go
			} else if attempt == 2 || pre && attempt == 1 {
				owner = recovery
			}
			err = run(owner, func(c schedulerpb.SchedulerServiceClient) error {
				if attempt == 0 {
					if _, err := c.CreateFromMigrationState(ctx, seed); err != nil {
						return err
					}
				}
				err := eventually(ctx, 35*time.Second, func() error {
					_, inv, _, err := schedulerCallbackRows(ctx, ns, id)
					if err != nil {
						return err
					}
					if len(inv.BufferedStarts) != 1 {
						return fmt.Errorf("waiting for one durable start: %v", inv)
					}
					b := inv.BufferedStarts[0]
					if !strings.HasPrefix(b.RequestId, "sched-auto-") || b.Completed != nil || b.Manual || b.Attempt < 1 || (!reverse && owner == cluster.Rust && b.Attempt != 1) {
						return fmt.Errorf("unexpected pending start %v", b)
					}
					desc, err := env.Client.DescribeWorkflowExecution(ctx, b.WorkflowId, "")
					if pre && attempt == 0 {
						var missing *serviceerror.NotFound
						if !errors.As(err, &missing) || !env.Cluster.SchedulerDispatchBlocked(b.RequestId, b.WorkflowId) || b.RunId != "" || b.HasCallback || b.StartTime != nil {
							return fmt.Errorf("waiting for blocked dispatch %v describe=%v", b, err)
						}
						pending = proto.Clone(b).(*schedulespb.BufferedStart)
						return nil
					}
					if err != nil {
						return err
					}
					current := desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()
					if current == "" || (rid != "" && current != rid) {
						return fmt.Errorf("changed run %q to %q", rid, current)
					}
					if held {
						if !env.Cluster.SchedulerReplyHeld(b.RequestId, b.WorkflowId, current) || b.RunId != "" || b.StartTime != nil || b.HasCallback {
							return fmt.Errorf("waiting for held reply %v", b)
						}
						pending = proto.Clone(b).(*schedulespb.BufferedStart)
						rid = current
						return singleSchedulerTarget(ctx, ns, id)
					}
					if pre && attempt == 1 && env.Cluster.SchedulerReplyDropped(b.RequestId, b.WorkflowId, current) {
						rid = current
					}
					if pending == nil && env.Cluster.SchedulerReplyDropped(b.RequestId, b.WorkflowId, current) {
						pending = proto.Clone(b).(*schedulespb.BufferedStart)
						rid = current
					}
					if attempt < 2 {
						if pending == nil || !samePendingAction(pending, b, owner) || b.RunId != "" || b.HasCallback || b.StartTime != nil || !env.Cluster.SchedulerReplyDropped(b.RequestId, b.WorkflowId, rid) {
							return fmt.Errorf("waiting for lost reply %d on pending start %v", attempt, b)
						}
					} else {
						if b.RunId != rid || !b.HasCallback || b.StartTime == nil || b.RequestId != pending.RequestId || b.WorkflowId != pending.WorkflowId {
							return fmt.Errorf("waiting for recovered invocation %v", b)
						}
						start = b
					}
					if err := singleSchedulerTarget(ctx, ns, id); err != nil {
						return err
					}
					if originalTransfer != nil {
						observedAttempt = b.Attempt
						info := originalTransfer.GetChasmTaskInfo()
						version := info.TaskVersionedTransition
						identity := fmt.Sprintf("%s %s %d %d %d %d", b.RequestId, originalTransfer.GetRunId(), originalTransfer.GetTaskId(), version.NamespaceFailoverVersion, version.TransitionCount, info.TaskVersionedTransitionOffset)
						if owner == cluster.Rust && !env.Cluster.SchedulerTransferObserved(identity, b.RequestId, originalTransfer.GetTaskId(), attempt == 2) {
							return fmt.Errorf("waiting for original transfer %s on attempt %d", identity, attempt)
						}
						if attempt == 2 {
							if err := checkRetiredTransfer(ctx, originalTransfer); err != nil {
								return err
							}
						}
						fmt.Printf("scheduler persisted transfer owner=%s retired=%t identity=%s\n", owner, attempt == 2, identity)
					}
					fmt.Printf("scheduler outbound owner=%s attempt=%d request=%s run=%s recorded=%t invokerAttempt=%d\n", owner, attempt, b.RequestId, rid, b.HasCallback, b.Attempt)
					return nil
				})
				if err != nil || attempt == 2 || !reverse && !((pre || held) && attempt == 0) {
					return err
				}
				if reverse && attempt == 0 {
					if _, err := c.PatchSchedule(ctx, &schedulerpb.PatchScheduleRequest{NamespaceId: ns, FrontendRequest: &workflowservice.PatchScheduleRequest{Namespace: env.Namespace, ScheduleId: id, RequestId: uuid.NewString(), Patch: &schedulepb.SchedulePatch{Pause: "pending transfer handoff"}}}); err != nil {
						return err
					}
				}
				if early && attempt == 0 {
					if err := complete(pending.WorkflowId, rid); err != nil {
						return err
					}
					if err := eventually(ctx, 40*time.Second, func() error {
						_, inv, last, err := schedulerCallbackRows(ctx, ns, id)
						if err != nil {
							return err
						}
						if len(inv.BufferedStarts) != 1 || !proto.Equal(last.Success, want) || last.Failure != nil {
							return fmt.Errorf("waiting for early payload %v %v", inv, last)
						}
						b := inv.BufferedStarts[0]
						if b.GetCompleted().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED || b.Completed.CloseTime == nil || !b.HasCallback || b.RunId != "" || b.StartTime != nil || b.RequestId != pending.RequestId || b.WorkflowId != pending.WorkflowId {
							return fmt.Errorf("expected completion before acknowledgment %v", b)
						}
						beforeAck = b
						pending = b
						return singleSchedulerTarget(ctx, ns, id)
					}); err != nil {
						return err
					}
					fmt.Printf("scheduler early callback owner=%s recovery=%s request=%s run=%s close=%v before acknowledgment\n", owner, recovery, pending.RequestId, rid, pending.Completed.CloseTime)
				}
				if due {
					if err := checkDue(pending); err != nil {
						return err
					}
				}
				task, err := readPendingSchedulerTask(ctx, ns, id, reverse || due)
				if err != nil {
					return err
				}
				if pre && reverse {
					if attempt == 0 {
						originalTransfer = task
					} else if !proto.Equal(originalTransfer, task) {
						// Go may already have durably advanced the retry while we
						// inspected the target. Rust drops the reply before writing.
						prev, next := originalTransfer.GetChasmTaskInfo(), task.GetChasmTaskInfo()
						if owner != cluster.Go || observedAttempt <= pending.Attempt ||
							task.GetRunId() != originalTransfer.GetRunId() || task.GetTaskId() <= originalTransfer.GetTaskId() ||
							!proto.Equal(prev.ComponentInitialVersionedTransition, next.ComponentInitialVersionedTransition) ||
							next.TaskVersionedTransition.TransitionCount <= prev.TaskVersionedTransition.TransitionCount {
							return fmt.Errorf("unexpected transfer change across lost reply: %v -> %v", originalTransfer, task)
						}
						fmt.Printf("scheduler Go retry replaced transfer %d with %d for request=%s\n", originalTransfer.GetTaskId(), task.GetTaskId(), pending.RequestId)
					}
				}
				if concurrent {
					if err := replaceSchedulerOwner(ctx, env, ns, id, pending, rid, owner, recovery); err != nil {
						return err
					}
				}
				if fence {
					if err := rotateSchedulerShard(ctx, env, c, describe, ns, id, pending, rid, owner); err != nil {
						return err
					}
				}
				if held {
					if err := env.Cluster.ReleaseSchedulerReply(); err != nil {
						return err
					}
					return eventually(ctx, 35*time.Second, func() error {
						_, inv, last, err := schedulerCallbackRows(ctx, ns, id)
						if err != nil {
							return err
						}
						if len(inv.BufferedStarts) != 1 || early && !proto.Equal(last.Success, want) || last.Failure != nil {
							return fmt.Errorf("lost early result %v %v", inv, last)
						}
						b := inv.BufferedStarts[0]
						if b.RunId != rid || b.StartTime == nil || b.RequestId != pending.RequestId || b.WorkflowId != pending.WorkflowId || !b.HasCallback || !proto.Equal(b.Completed, beforeAck.GetCompleted()) {
							return fmt.Errorf("waiting for acknowledgment after completion %v", b)
						}
						start = b
						fmt.Printf("scheduler acknowledged held result owner=%s request=%s run=%s\n", owner, b.RequestId, b.RunId)
						return singleSchedulerTarget(ctx, ns, id)
					})
				}
				if pre && attempt == 0 {
					if err := schedulerTargetCount(ctx, ns, id, 0); err != nil {
						return err
					}
					fmt.Printf("scheduler blocked before acceptance owner=%s recovery=%s request=%s zero executions\n", owner, recovery, pending.RequestId)
				}
				return nil
			})
			env.Cluster.HoldSchedulerReply = false
			env.Cluster.SchedulerQueueProbe = ""
			env.Cluster.BlockSchedulerDispatch = false
			env.Cluster.DropSchedulerReply = false
			if err != nil {
				return fmt.Errorf("persisted dispatch %d: %w", attempt, err)
			}
			if held {
				break
			}
		}
		if originalTransfer != nil {
			if err := replayRetiredTransfer(ctx, env, recovery, run, originalTransfer, start); err != nil {
				return fmt.Errorf("redeliver retired transfer: %w", err)
			}
		}
	} else {
		err = run(cluster.Go, func(c schedulerpb.SchedulerServiceClient) error {
			if _, err := c.CreateFromMigrationState(ctx, seed); err != nil {
				return err
			}
			if err := eventually(ctx, 45*time.Second, func() error {
				_, inv, _, err := schedulerCallbackRows(ctx, ns, id)
				if err != nil {
					return err
				}
				if len(inv.BufferedStarts) != 1 || !inv.BufferedStarts[0].HasCallback || inv.BufferedStarts[0].RunId == "" {
					return fmt.Errorf("waiting for automatic start: %v", inv)
				}
				start = inv.BufferedStarts[0]
				if !strings.HasPrefix(start.RequestId, "sched-auto-") || start.Completed != nil || start.Manual {
					return fmt.Errorf("invalid automatic start: %v", start)
				}
				return nil
			}); err != nil {
				return err
			}
			_, err := c.PatchSchedule(ctx, &schedulerpb.PatchScheduleRequest{NamespaceId: ns, FrontendRequest: &workflowservice.PatchScheduleRequest{Namespace: env.Namespace, ScheduleId: id, RequestId: uuid.NewString(), Patch: &schedulepb.SchedulePatch{Pause: "handoff"}}})
			return err
		})
		if err != nil {
			return fmt.Errorf("seed automatic action: %w", err)
		}
	}
	ref, _, _, err := schedulerCallbackRows(ctx, ns, id)
	if err != nil {
		return err
	}
	root := &persistencepb.ChasmComponentRef{}
	if err := proto.Unmarshal(ref, root); err != nil {
		return err
	}
	// Inspect the actual source callback independently of the receiver.
	var token *tokenpb.NexusOperationCompletion
	var backoff *callbackpb.CallbackState
	continued := outcome == "continue" || retrying
	terminalRun := start.RunId
	targetCount := 1
	source := func(closed bool) error {
		cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+start.WorkflowId, "-v", "rid="+terminalRun)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader("SELECT encode(data,'hex') FROM chasm_node_maps WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid) AND starts_with(convert_from(chasm_path,'UTF8'),'Callbacks#');")
		data, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("source row: %w %s", err, data)
		}
		cb, err := decodeCallback(strings.TrimSpace(string(data)))
		if err != nil {
			return err
		}
		nexus := cb.GetCallback().GetNexus()
		raw, key, err := chasm.UnpackNexusCallbackToken(nexus.GetHeader()["temporal-callback-token"])
		actual := &persistencepb.ChasmComponentRef{}
		if err != nil || proto.Unmarshal(raw, actual) != nil || actual.NamespaceId != ns || actual.BusinessId != id || actual.RunId == "" || actual.RunId != root.RunId || actual.ArchetypeId != root.ArchetypeId || len(actual.ComponentPath) != 0 || key != start.RequestId || cb.RequestId == "" || (terminalRun == start.RunId && cb.RequestId != key) || nexus.GetUrl() != chasm.NexusCompletionHandlerURL {
			return fmt.Errorf("invalid source callback %v ref %v", cb, actual)
		}
		if !closed {
			token = &tokenpb.NexusOperationCompletion{ComponentRef: raw, RequestId: key}
			return nil
		}
		if string(raw) != string(token.ComponentRef) {
			return fmt.Errorf("changed callback reference")
		}
		if backoff == nil {
			return verifySuccess(cb, 1)
		}
		if err := verifySuccess(cb, backoff.Attempt+1); err != nil {
			return err
		}
		if !proto.Equal(cb.Callback, backoff.Callback) || !proto.Equal(cb.RegistrationTime, backoff.RegistrationTime) ||
			cb.LastAttemptCompleteTime.AsTime().Before(backoff.NextAttemptScheduleTime.AsTime()) {
			return fmt.Errorf("changed registration or early retry: %v", cb)
		}
		return nil
	}
	if err := source(false); err != nil {
		return err
	}
	routed := original == cluster.Rust && os.Getenv("SCHEDULER_CLAIM_COMMITTED") == "1" && strings.HasPrefix(id, "chain-reverse-retry-grant-")
	if routed {
		env.Cluster.SchedulerGrantPostgres = true
		defer func() { env.Cluster.SchedulerGrantPostgres = false }()
	}
	attempt := int32(1)
	if continued {
		hops := 2
		if resetChain {
			hops = 3
		}
		for hop := 1; hop <= hops; hop++ {
			continueHop := (order == "can-retry" && hop == 1) || ((order == "retry-can" || resetChain) && hop == 2)
			timeoutHop := timeoutRetry && hop == 1
			retryHop := retrying && !continueHop
			author := cluster.Go
			if routed && retrying {
				useRust := (order != "go-rust" || hop != 1) && (order != "rust-go" || hop != 2)
				if mixedContinuation {
					useRust = continueHop == rustContinuation
				}
				if useRust {
					author = cluster.Rust
				}
			}
			err := run(author, func(_ schedulerpb.SchedulerServiceClient) error {
				previous := terminalRun
				blocker := resetWorkflow{env: env, id: start.WorkflowId, queue: target.TaskQueue.Name}
				var failed *failurepb.Failure
				if timeoutHop {
					iter := env.Client.GetWorkflowHistory(ctx, start.WorkflowId, previous, true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
					first, err := iter.Next()
					if err != nil || first.GetWorkflowExecutionStartedEventAttributes().GetWorkflowRunTimeout().AsDuration() != exhaustedRunTimeout {
						return fmt.Errorf("invalid timeout retry start: %v", err)
					}
					deadline := first.EventTime.AsTime().Add(exhaustedRunTimeout)
					if !time.Now().Before(deadline) {
						return fmt.Errorf("timeout owner %s missed deadline %v", author, deadline)
					}
					for iter.HasNext() {
						event, err := iter.Next()
						if err != nil {
							return err
						}
						if event.GetWorkflowExecutionTimedOutEventAttributes() != nil {
							if event.EventTime.AsTime().Before(deadline.Add(-time.Millisecond)) {
								return fmt.Errorf("early workflow timeout on %s", author)
							}
							break
						}
					}
					failed = &failurepb.Failure{Source: "Server", Message: "workflow timeout", FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
						TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{TimeoutType: enumspb.TIMEOUT_TYPE_START_TO_CLOSE},
					}}
				} else if retryHop {
					var err error
					failed, err = failAttempt(blocker, previous, int(attempt))
					if err != nil {
						return err
					}
				} else if err := blocker.sendCommands(ctx, previous, &commandpb.Command{
					CommandType: enumspb.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
					Attributes: &commandpb.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
						ContinueAsNewWorkflowExecutionCommandAttributes: &commandpb.ContinueAsNewWorkflowExecutionCommandAttributes{
							WorkflowType: target.WorkflowType, TaskQueue: target.TaskQueue, Input: input, RetryPolicy: target.RetryPolicy,
							WorkflowRunTimeout: continuationTimeout,
						},
					},
				}); err != nil {
					return err
				}
				events, err := blocker.history(ctx, previous)
				if err != nil || len(events) == 0 {
					return fmt.Errorf("missing continuation history: %v", err)
				}
				terminalRun = events[len(events)-1].GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId()
				if attempt > 1 {
					if err := checkRetryDispatch(events, attempt); err != nil {
						return err
					}
				}
				if timeoutHop {
					attempt++
					link := events[len(events)-1].GetWorkflowExecutionTimedOutEventAttributes()
					if link.GetRetryState() != enumspb.RETRY_STATE_IN_PROGRESS || len(events) != 65 {
						return fmt.Errorf("invalid timeout retry link: %v events=%d", link, len(events))
					}
					terminalRun = link.GetNewExecutionRunId()
				} else if retryHop {
					attempt++
					link := events[len(events)-1].GetWorkflowExecutionFailedEventAttributes()
					if link.GetRetryState() != enumspb.RETRY_STATE_IN_PROGRESS || !proto.Equal(link.GetFailure(), failed) {
						return fmt.Errorf("invalid retry link: %v", link)
					}
					terminalRun = link.GetNewExecutionRunId()
				} else {
					attempt = 1
				}
				if terminalRun == "" || terminalRun == previous || terminalRun == start.RunId {
					return fmt.Errorf("invalid continuation from %s to %s", previous, terminalRun)
				}
				first, err := env.Client.GetWorkflowHistory(ctx, start.WorkflowId, terminalRun, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
				attrs := first.GetWorkflowExecutionStartedEventAttributes()
				if retryHop && (attrs.GetAttempt() != attempt || attrs.GetInitiator() != enumspb.CONTINUE_AS_NEW_INITIATOR_RETRY || !proto.Equal(attrs.GetContinuedFailure(), failed)) {
					return fmt.Errorf("invalid retry start: %v", attrs)
				}
				if mixedContinuation && !retryHop && (attrs.GetAttempt() != 1 || attrs.GetInitiator() == enumspb.CONTINUE_AS_NEW_INITIATOR_RETRY || attrs.GetContinuedFailure() != nil || !proto.Equal(attrs.GetRetryPolicy(), target.RetryPolicy)) {
					return fmt.Errorf("invalid continuation reset: %v", attrs)
				}
				if err != nil || attrs.GetContinuedExecutionRunId() != previous || attrs.GetFirstExecutionRunId() != start.RunId || len(attrs.GetCompletionCallbacks()) != 1 {
					return fmt.Errorf("invalid successor start %v: %v", attrs, err)
				}
				_, inv, last, err := schedulerCallbackRows(ctx, ns, id)
				if err != nil || len(inv.BufferedStarts) != 1 || !proto.Equal(inv.BufferedStarts[0], start) || last.Success != nil || last.Failure != nil {
					return fmt.Errorf("premature continuation result %v %v: %v", inv, last, err)
				}
				cb, err := drainCallback(ctx, ns, env.Client.GetWorkflow(ctx, start.WorkflowId, previous))
				if err != nil || cb.GetStatus() != callbackpb.CALLBACK_STATUS_STANDBY || cb.GetAttempt() != 0 {
					return fmt.Errorf("intermediate callback triggered %v: %v", cb, err)
				}
				targetCount++
				fmt.Printf("scheduler continuation %s -> %s events=%d pending author=%s attempt=%d\n", previous, terminalRun, len(events), author, attrs.GetAttempt())
				return schedulerTargetCount(ctx, ns, id, targetCount)
			})
			if err != nil {
				return fmt.Errorf("continuation %d: %w", hop, err)
			}
		}
	}
	var finished *schedulespb.BufferedStart
	receiver := func() error {
		_, inv, last, err := schedulerCallbackRows(ctx, ns, id)
		if err != nil {
			return err
		}
		if len(inv.BufferedStarts) != 1 || !proto.Equal(last.Success, want) || !proto.Equal(last.Failure, wantFailure) {
			return fmt.Errorf("unexpected receiver %v result %v", inv, last)
		}
		b := inv.BufferedStarts[0]
		if b.GetCompleted().GetStatus() != wantStatus || b.Completed.CloseTime == nil || b.RunId != start.RunId || b.RequestId != start.RequestId || !b.HasCallback {
			return fmt.Errorf("unexpected completion %v", b)
		}
		if early && !proto.Equal(beforeAck.Completed, b.Completed) {
			return fmt.Errorf("early close changed %v", b)
		}
		if finished == nil {
			finished = b
		} else if !proto.Equal(finished, b) {
			return fmt.Errorf("completion changed %v -> %v", finished, b)
		}
		return nil
	}
	check := func() error {
		if err := source(true); err != nil {
			return err
		}
		return receiver()
	}
	pending := func(saved *callbackpb.CallbackState) error {
		if lostAck {
			if err := receiver(); err != nil {
				return err
			}
			if finished.Completed.CloseTime.AsTime().After(saved.LastAttemptCompleteTime.AsTime()) {
				return fmt.Errorf("completion after failed delivery: %v", finished)
			}
		} else {
			_, inv, last, err := schedulerCallbackRows(ctx, ns, id)
			if err != nil {
				return err
			}
			if len(inv.BufferedStarts) != 1 || !proto.Equal(inv.BufferedStarts[0], start) || last.Success != nil || last.Failure != nil {
				return fmt.Errorf("receiver changed before retry: %v %v", inv, last)
			}
		}
		return pendingSchedulerDelivery(ctx, env, ns, id, start, saved)
	}
	owners := []string{original, original, cluster.Go}
	var probes []string
	if routed {
		if continued {
			probes = []string{"missing-link", "stale-link"}
			if retrying {
				probes = append(probes, "changed-input", "changed-policy")
			}
		}
		if timeoutRetry || (!continued && wantStatus != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED) {
			probes = append(probes, "one-page")
		}
		owners = []string{cluster.Rust, cluster.Go}
		for range probes {
			owners = append(owners, cluster.Rust)
		}
		owners = append(owners, cluster.Rust, cluster.Go)
	}
	recoveryPhase := 1
	if outage {
		owners = []string{original, recovery, cluster.Go}
	}
	if repeated {
		owners = []string{original, recovery, original, cluster.Go}
		recoveryPhase = 2
	}
	if early || concurrent {
		owners = []string{recovery, recovery, cluster.Go}
	}
	var failed *callbackpb.CallbackState
	for phase, owner := range owners {
		limited := false
		linkProbe := ""
		if phase >= 2 && phase-2 < len(probes) {
			probe := probes[phase-2]
			limited = probe == "one-page"
			if !limited {
				linkProbe = probe
				env.Cluster.SchedulerClaimPhase = linkProbe
			}
		}
		env.Cluster.SchedulerReceiptOnePage = limited
		if outage && phase < recoveryPhase {
			env.Cluster.UnavailableCompletion = start.RequestId
		}
		err := run(owner, func(c schedulerpb.SchedulerServiceClient) error {
			if phase == 0 {
				if routed {
					conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
					if err != nil {
						return err
					}
					defer conn.Close()
					_, err = historyservice.NewHistoryServiceClient(conn).CompleteNexusOperationChasm(ctx, &historyservice.CompleteNexusOperationChasmRequest{
						Completion: token, CloseTime: timestamppb.Now(),
						Outcome: &historyservice.CompleteNexusOperationChasmRequest_Success{Success: want},
					})
					if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "missing or stale scheduler history evidence" {
						return fmt.Errorf("expected rejection before target close: %v", err)
					}
					_, inv, _, err := schedulerCallbackRows(ctx, ns, id)
					if err != nil || len(inv.BufferedStarts) != 1 || !proto.Equal(inv.BufferedStarts[0], start) {
						return fmt.Errorf("premature callback changed action: %v %v", inv, err)
					}
				}
				if !early {
					if err := complete(start.WorkflowId, terminalRun); err != nil {
						return err
					}
				}
				if terminal {
					return eventually(ctx, 30*time.Second, func() error {
						state, err := terminalSchedulerDelivery(ctx, env, ns, id, start)
						if err == nil {
							failed = state
							fmt.Printf("scheduler terminal owner=%s run=%s failed=%v message=%s\n", owner, start.RunId, failed.LastAttemptCompleteTime.AsTime(), failed.LastAttemptFailure.Message)
						}
						return err
					})
				}
				if outage {
					backoff, err = awaitSchedulerBackoff(ctx, env, ns, start, pending, nil)
					if err == nil && repeated {
						return checkRepeatedFailure(owner, backoff, nil)
					}
					if err == nil && lostAck {
						fmt.Printf("scheduler committed before replacement owner=%s run=%s close=%v request=%s\n", owner, finished.RunId, finished.Completed.CloseTime.AsTime(), finished.RequestId)
					}
					return err
				}
			}
			if terminal {
				stable := func() error {
					state, err := terminalSchedulerDelivery(ctx, env, ns, id, start)
					if err != nil {
						return err
					}
					if !proto.Equal(state, failed) {
						return fmt.Errorf("terminal delivery changed across takeover: %v", state)
					}
					return nil
				}
				if err := stable(); err != nil {
					return err
				}
				if phase == 1 {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(time.Until(failed.LastAttemptCompleteTime.AsTime().Add(25 * time.Second))):
					}
					if err := stable(); err != nil {
						return err
					}
				}
				fmt.Printf("scheduler terminal preserved owner=%s phase=%d run=%s attempts=1 tasks=0 effects=0 at=%v\n", owner, phase, start.RunId, time.Now().UTC())
				return nil
			}
			if outage && phase > 0 && phase <= recoveryPhase {
				if err := pending(backoff); err != nil {
					return err
				}
				fmt.Printf("scheduler retry preserved owner=%s request=%s due=%v now=%v\n", owner, start.RequestId, backoff.NextAttemptScheduleTime.AsTime(), time.Now().UTC())
				if repeated && phase < recoveryPhase {
					for backoff.Attempt < 3 {
						previous := backoff
						backoff, err = awaitSchedulerBackoff(ctx, env, ns, start, pending, previous)
						if err != nil {
							return err
						}
						if err := checkRepeatedFailure(owner, backoff, previous); err != nil {
							return err
						}
					}
					return nil
				}
			}
			if phase == 0 || outage && phase == recoveryPhase {
				if err := eventually(ctx, 40*time.Second, check); err != nil {
					return err
				}
			}
			if err := check(); err != nil {
				return err
			}
			if (lostAck || repeated) && phase == recoveryPhase {
				cb, err := drainCallback(ctx, ns, env.Client.GetWorkflow(ctx, start.WorkflowId, start.RunId))
				if err != nil {
					return err
				}
				fmt.Printf("scheduler recovered acknowledgment owner=%s run=%s close=%v attempts=%d success=%v\n", owner, finished.RunId, finished.Completed.CloseTime.AsTime(), cb.Attempt, cb.LastAttemptCompleteTime.AsTime())
			}
			// A conflicting late result must not replace the real workflow output.
			conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return err
			}
			defer conn.Close()
			history := historyservice.NewHistoryServiceClient(conn)
			if routed && !limited {
				duplicate := historyservice.CompleteNexusOperationChasmRequest{
					Completion: proto.Clone(token).(*tokenpb.NexusOperationCompletion), CloseTime: finished.Completed.CloseTime,
					Outcome: &historyservice.CompleteNexusOperationChasmRequest_Success{Success: want},
				}
				if wantFailure != nil {
					duplicate.Outcome = &historyservice.CompleteNexusOperationChasmRequest_Failure{Failure: wantFailure}
				}
				if linkProbe != "" {
					_, err := history.CompleteNexusOperationChasm(ctx, &duplicate)
					message := map[string]string{
						"missing-link":   "missing scheduler run link",
						"stale-link":     "inconsistent scheduler run link",
						"changed-input":  "scheduler start decision mismatch",
						"changed-policy": "scheduler start decision mismatch",
					}[linkProbe]
					if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != message {
						return fmt.Errorf("expected %s: %v", linkProbe, err)
					}
					fmt.Printf("scheduler rejected %s for %s\n", linkProbe, terminalRun)
					return check()
				}
				if _, err := history.CompleteNexusOperationChasm(ctx, &duplicate); err != nil {
					return fmt.Errorf("duplicate on %s: %w", owner, err)
				}
				if owner == cluster.Rust {
					duplicate.CloseTime = timestamppb.New(finished.Completed.CloseTime.AsTime().Add(-time.Second))
					if _, err := history.CompleteNexusOperationChasm(ctx, &duplicate); status.Code(err) != codes.InvalidArgument {
						return fmt.Errorf("stale close time result: %v", err)
					}
					duplicate.CloseTime = finished.Completed.CloseTime
					var stale persistencepb.ChasmComponentRef
					if err := proto.Unmarshal(token.ComponentRef, &stale); err != nil {
						return err
					}
					stale.RunId = uuid.NewString()
					duplicate.Completion.ComponentRef, err = proto.Marshal(&stale)
					if err != nil {
						return err
					}
					if _, err := history.CompleteNexusOperationChasm(ctx, &duplicate); status.Code(err) != codes.InvalidArgument {
						return fmt.Errorf("stale scheduler run result: %v", err)
					}
					duplicate.Completion.ComponentRef = token.ComponentRef
					duplicate.Completion.RequestId = uuid.NewString()
					if _, err := history.CompleteNexusOperationChasm(ctx, &duplicate); status.Code(err) != codes.InvalidArgument {
						return fmt.Errorf("stale action result: %v", err)
					}
				}
			}
			_, err = history.CompleteNexusOperationChasm(ctx, &historyservice.CompleteNexusOperationChasmRequest{Completion: token, CloseTime: timestamppb.Now(), Outcome: &historyservice.CompleteNexusOperationChasmRequest_Success{Success: &commonpb.Payload{Data: []byte("late")}}})
			if routed && owner == cluster.Rust {
				if status.Code(err) != codes.InvalidArgument {
					return fmt.Errorf("conflicting receipt result: %v", err)
				}
				if limited {
					if status.Convert(err).Message() != "scheduler history page limit reached" {
						return fmt.Errorf("expected page limit rejection: %v", err)
					}
					fmt.Printf("scheduler receipt page limit rejected success for %s\n", start.RunId)
				}
			} else if err != nil {
				return err
			}
			if err := check(); err != nil {
				return err
			}
			if err := schedulerTargetCount(ctx, ns, id, targetCount); err != nil {
				return err
			}
			if phase == len(owners)-1 {
				if os.Getenv("SCHEDULER_CLAIM_COMMITTED") == "1" {
					var dispatch []*historypb.HistoryEvent
					iter := env.Client.GetWorkflowHistory(ctx, start.WorkflowId, terminalRun, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
					var count, signals, completions int
					for iter.HasNext() {
						event, err := iter.Next()
						if err != nil {
							return err
						}
						count++
						if attempt > 1 && count <= 3 {
							dispatch = append(dispatch, event)
						}
						if event.EventId != int64(count) {
							return fmt.Errorf("history gap at %d: %d", count, event.EventId)
						}
						if event.GetWorkflowExecutionSignaledEventAttributes().GetSignalName() == "receipt-boundary" {
							signals++
						}
						if event.GetWorkflowExecutionFailedEventAttributes() != nil || event.GetWorkflowExecutionCanceledEventAttributes() != nil || event.GetWorkflowExecutionTimedOutEventAttributes() != nil {
							completions++
							if wantFailure == nil || !proto.Equal(event.EventTime, finished.Completed.CloseTime) {
								return fmt.Errorf("unexpected failure event %d", count)
							}
						}
						if result := event.GetWorkflowExecutionCompletedEventAttributes(); result != nil {
							completions++
							if len(result.GetResult().GetPayloads()) != 1 || !proto.Equal(result.Result.Payloads[0], want) || !proto.Equal(event.EventTime, finished.Completed.CloseTime) {
								return fmt.Errorf("receipt differs from terminal event %d", count)
							}
						}
					}
					if attempt > 1 {
						if err := checkRetryDispatch(dispatch, attempt); err != nil {
							return err
						}
					}
					base := 5
					if wantStatus == enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT {
						base = 3
					}
					expected := os.Getenv("SCHEDULER_RECEIPT_EVENTS")
					if continued {
						expected = fmt.Sprint(base)
					}
					if fmt.Sprint(count) != expected || signals != count-base || completions != 1 {
						return fmt.Errorf("unexpected receipt events=%d signals=%d completions=%d", count, signals, completions)
					}
					fmt.Printf("scheduler receipt original=%s events=%d signals=%d completions=%d\n", original, count, signals, completions)
				}
				if due {
					if err := checkDue(finished); err != nil {
						return err
					}
				}
				d, err := c.DescribeSchedule(ctx, describe)
				if err != nil {
					return err
				}
				info := d.GetFrontendResponse().GetInfo()
				if d.GetFrontendResponse().GetSchedule().GetState().GetPaused() == due || info.GetActionCount() != 1 || len(info.GetRunningWorkflows()) != 0 || len(info.GetRecentActions()) != 1 || info.RecentActions[0].GetStartWorkflowResult().GetRunId() != start.RunId || info.RecentActions[0].GetStartWorkflowStatus() != wantStatus {
					return fmt.Errorf("Go takeover: %v", d)
				}
			}
			fmt.Printf("scheduler delivery owner=%s phase=%d workflow=%s scheduler=%s completed once with original payload\n", owner, phase, start.RunId, root.RunId)
			return nil
		})
		env.Cluster.UnavailableCompletion = ""
		env.Cluster.SchedulerReceiptOnePage = false
		if linkProbe != "" {
			env.Cluster.SchedulerClaimPhase = ""
		}
		if err != nil {
			return fmt.Errorf("delivery %s phase %d: %w", owner, phase, err)
		}
	}
	return nil
}

func terminalSchedulerDelivery(ctx context.Context, env *Env, ns, id string, start *schedulespb.BufferedStart) (*callbackpb.CallbackState, error) {
	cb, err := drainCallback(ctx, ns, env.Client.GetWorkflow(ctx, start.WorkflowId, start.RunId))
	if err != nil {
		return nil, err
	}
	failure := cb.GetLastAttemptFailure()
	ref, err := uuid.Parse(strings.TrimPrefix(failure.GetMessage(), "internal error, reference-id: "))
	if cb.RequestId != start.RequestId || cb.GetStatus() != callbackpb.CALLBACK_STATUS_FAILED || cb.Attempt != 1 ||
		cb.LastAttemptCompleteTime == nil || cb.NextAttemptScheduleTime != nil || !failure.GetApplicationFailureInfo().GetNonRetryable() ||
		err != nil || failure.GetMessage() != "internal error, reference-id: "+ref.String() {
		return nil, fmt.Errorf("expected opaque terminal callback failure: %v", cb)
	}
	if err := checkNoCallbackTasks(ctx, start.RunId); err != nil {
		return nil, err
	}
	_, inv, last, err := schedulerCallbackRows(ctx, ns, id)
	if err != nil {
		return nil, err
	}
	if len(inv.BufferedStarts) != 1 || !proto.Equal(inv.BufferedStarts[0], start) || last.Success != nil || last.Failure != nil {
		return nil, fmt.Errorf("rejected callback changed receiver: %v %v", inv, last)
	}
	return cb, singleSchedulerTarget(ctx, ns, id)
}

func checkNoCallbackTasks(ctx context.Context, runID string) error {
	row, err := chainSQL(ctx, runID, `SELECT encode(metadata,'hex') FROM chasm_node_maps
WHERE run_id=uuid_send(:'wid'::uuid) AND starts_with(convert_from(chasm_path,'UTF8'),'Callbacks#');`)
	if err != nil {
		return err
	}
	raw, err := hex.DecodeString(row)
	if err != nil {
		return err
	}
	var node persistencepb.ChasmNodeMetadata
	if err := proto.Unmarshal(raw, &node); err != nil {
		return err
	}
	attrs := node.GetComponentAttributes()
	if attrs == nil || len(attrs.GetPureTasks()) != 0 || len(attrs.GetSideEffectTasks()) != 0 {
		return fmt.Errorf("unexpected terminal callback tasks: %v", attrs)
	}
	return nil
}

func pendingSchedulerDelivery(ctx context.Context, env *Env, ns, id string, start *schedulespb.BufferedStart, saved *callbackpb.CallbackState) error {
	cb, err := drainCallback(ctx, ns, env.Client.GetWorkflow(ctx, start.WorkflowId, start.RunId))
	if err != nil || !proto.Equal(saved, cb) {
		return fmt.Errorf("callback backoff changed: %v %v", cb, err)
	}
	if err := singleSchedulerTarget(ctx, ns, id); err != nil {
		return err
	}
	if !time.Now().Before(saved.NextAttemptScheduleTime.AsTime()) {
		return fmt.Errorf("missed persisted retry deadline: %v", saved)
	}
	return nil
}

func checkRepeatedFailure(owner string, cb, previous *callbackpb.CallbackState) error {
	failure := cb.GetLastAttemptFailure()
	ref, err := uuid.Parse(strings.TrimPrefix(failure.GetMessage(), "internal error, reference-id: "))
	if err != nil || failure.GetMessage() != "internal error, reference-id: "+ref.String() ||
		failure.GetApplicationFailureInfo() == nil || failure.GetApplicationFailureInfo().GetNonRetryable() {
		return fmt.Errorf("expected opaque retryable callback error: %v", failure)
	}
	if previous != nil && (previous.LastAttemptFailure.Message == failure.Message ||
		!proto.Equal(previous.Callback, cb.Callback) || !proto.Equal(previous.RegistrationTime, cb.RegistrationTime) ||
		cb.LastAttemptCompleteTime.AsTime().Before(previous.NextAttemptScheduleTime.AsTime())) {
		return fmt.Errorf("early retry or changed callback: %v -> %v", previous, cb)
	}
	interval := 12 * time.Second
	if cb.Attempt > 1 {
		interval = 18 * time.Second
	}
	delay := cb.NextAttemptScheduleTime.AsTime().Sub(cb.LastAttemptCompleteTime.AsTime())
	if delay < interval*4/5 || delay > interval {
		return fmt.Errorf("attempt %d delay %v outside jitter range for %v", cb.Attempt, delay, interval)
	}
	fmt.Printf("scheduler retry owner=%s attempt=%d delay=%v interval=%v reference=%s\n", owner, cb.Attempt, delay, interval, ref)
	return nil
}

func awaitSchedulerBackoff(ctx context.Context, env *Env, ns string, start *schedulespb.BufferedStart, pending func(*callbackpb.CallbackState) error, previous *callbackpb.CallbackState) (*callbackpb.CallbackState, error) {
	if previous != nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Until(previous.NextAttemptScheduleTime.AsTime())):
		}
	}
	var saved *callbackpb.CallbackState
	err := eventually(ctx, 50*time.Second, func() error {
		cb, err := drainCallback(ctx, ns, env.Client.GetWorkflow(ctx, start.WorkflowId, start.RunId))
		if err != nil {
			return err
		}
		if cb.RequestId != start.RequestId || cb.GetStatus() != callbackpb.CALLBACK_STATUS_BACKING_OFF ||
			cb.Attempt != previous.GetAttempt()+1 || cb.LastAttemptFailure == nil || cb.LastAttemptCompleteTime == nil ||
			cb.NextAttemptScheduleTime == nil || !cb.NextAttemptScheduleTime.AsTime().After(cb.LastAttemptCompleteTime.AsTime()) {
			return fmt.Errorf("waiting for durable scheduler backoff: %v", cb)
		}
		saved = cb
		return pending(saved)
	})
	if err != nil {
		return nil, err
	}
	fmt.Printf("scheduler receiver outage request=%s failed=%v due=%v\n", saved.RequestId, saved.LastAttemptCompleteTime.AsTime(), saved.NextAttemptScheduleTime.AsTime())
	return saved, nil
}
