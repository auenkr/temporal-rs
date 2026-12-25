package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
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
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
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

func SchedulerClosed(original string) Scenario {
	return schedulerScenario(original, "scheduler_closed")
}

func SchedulerEarly(original string) Scenario {
	return schedulerScenario(original, "scheduler_early")
}

func SchedulerChain(original string) Scenario {
	return schedulerScenario(original, "scheduler_chain")
}

func SchedulerDelivery(original string) Scenario {
	return schedulerScenario(original, "scheduler_delivery")
}

// Both paths pause after one authorized action.
// Rust recovers the pending invocation from History on each restart.
func checkSchedulerDelivery(ctx context.Context, env *Env, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, seed *schedulerpb.CreateFromMigrationStateRequest, describe *schedulerpb.DescribeScheduleRequest, recovery string) error {
	chain := recovery != ""
	s := seed.State.SchedulerState
	ns, id := seed.NamespaceId, s.ScheduleId
	reverse := strings.HasPrefix(id, "chain-reverse-")
	early := strings.HasPrefix(id, "chain-reverse-early-") || strings.HasPrefix(id, "chain-early-")
	closedTrial := early && strings.Contains(id, "-early-closed-")
	pre := strings.HasPrefix(id, "chain-reverse-pre-") || strings.HasPrefix(id, "chain-pre-")
	if !chain {
		s.Schedule.State = &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: 1}
	}
	target := s.Schedule.Action.GetStartWorkflow()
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
	complete := func(workflow, runID string) error {
		w := worker.New(env.Client, target.TaskQueue.Name, worker.Options{})
		w.RegisterWorkflow(completeWorkflow)
		if err := w.Start(); err != nil {
			return err
		}
		defer w.Stop()
		return wantResult(ctx, env.Client.GetWorkflow(ctx, workflow, runID), "completed:"+id)
	}
	if chain {
		s.Schedule.State = &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: 1}
		if !reverse {
			seed.State.GeneratorState.LastProcessedTime = timestamppb.New(time.Now().UTC().Truncate(time.Hour).Add(-time.Hour))
		}
		var pending *schedulespb.BufferedStart
		var rid string
		for attempt := 0; attempt < 3; attempt++ {
			env.Cluster.BlockSchedulerDispatch = pre && attempt == 0
			env.Cluster.HoldSchedulerReply = early && !closedTrial
			env.Cluster.DropSchedulerReply = (!early || closedTrial) && attempt < 2 && !env.Cluster.BlockSchedulerDispatch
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
					if early {
						seen := env.Cluster.SchedulerReplyHeld(b.RequestId, b.WorkflowId, current)
						if closedTrial {
							seen = env.Cluster.SchedulerReplyDropped(b.RequestId, b.WorkflowId, current)
						}
						if !seen || b.RunId != "" || b.StartTime != nil || b.HasCallback {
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
					fmt.Printf("scheduler outbound owner=%s attempt=%d request=%s run=%s recorded=%t invokerAttempt=%d\n", owner, attempt, b.RequestId, rid, b.HasCallback, b.Attempt)
					return nil
				})
				if err != nil || attempt == 2 || !reverse && !((pre || early) && attempt == 0) {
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
				if err := pendingSchedulerTask(ctx, ns, id, reverse); err != nil {
					return err
				}
				if closedTrial {
					rows, err := env.Cluster.SchedulerRPCs(pending.RequestId)
					fmt.Printf("scheduler before restart owner=%s rpc=%q state=%v executions=1\n", owner, rows, pending)
					return err
				}
				if early {
					if err := env.Cluster.ReleaseSchedulerReply(); err != nil {
						return err
					}
					return eventually(ctx, 35*time.Second, func() error {
						_, inv, last, err := schedulerCallbackRows(ctx, ns, id)
						if err != nil {
							return err
						}
						if len(inv.BufferedStarts) != 1 || !proto.Equal(last.Success, want) || last.Failure != nil {
							return fmt.Errorf("lost early result %v %v", inv, last)
						}
						b := inv.BufferedStarts[0]
						if b.RunId != rid || b.StartTime == nil || b.RequestId != pending.RequestId || b.WorkflowId != pending.WorkflowId || !b.HasCallback || !proto.Equal(b.Completed, beforeAck.Completed) {
							return fmt.Errorf("waiting for acknowledgment after completion %v", b)
						}
						start = b
						fmt.Printf("scheduler acknowledged early result owner=%s request=%s run=%s\n", owner, b.RequestId, b.RunId)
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
			env.Cluster.BlockSchedulerDispatch = false
			env.Cluster.DropSchedulerReply = false
			if err != nil {
				return fmt.Errorf("persisted dispatch %d: %w", attempt, err)
			}
			if closedTrial {
				return run(recovery, func(_ schedulerpb.SchedulerServiceClient) error {
					observed, cancel := context.WithTimeout(ctx, 38*time.Second)
					defer cancel()
					if err:=eventually(observed,10*time.Second,func()error{
                        desc,err:=env.Client.DescribeWorkflowExecution(observed,pending.WorkflowId,rid)
                        if err!=nil{return err}
                        info:=desc.GetWorkflowExecutionInfo()
                        if info.GetExecution().GetRunId()!=rid||info.GetStatus()!=enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED{return fmt.Errorf("unexpected closed target %v",info)}
                        return nil
                    });err!=nil{return err}
                    for sample := 0; ; sample++ {
						if sample > 0 {
							select {
							case <-observed.Done():
								return observed.Err()
							case <-time.After(2 * time.Second):
							}
						}
						_, inv, last, err := schedulerCallbackRows(observed, ns, id)
						if err != nil {
							return err
						}
						rows, err := env.Cluster.SchedulerRPCs(pending.RequestId)
						if err != nil {
							return err
						}
						if err := singleSchedulerTarget(observed, ns, id); err != nil {
							return err
						}
						fmt.Printf("scheduler closed retry from=%s owner=%s sample=%d rpc=%q state=%v payloadMatch=%t executions=1 run=%s\n", owner, recovery, sample, rows, inv.BufferedStarts, proto.Equal(last.Success, want), rid)
						if !proto.Equal(last.Success, want) || last.Failure != nil {
							return fmt.Errorf("lost persisted callback %v", last)
						}
						if len(inv.BufferedStarts)!=1{return fmt.Errorf("expected exactly one retained action %v",inv)}
                        for _, b := range inv.BufferedStarts {
							if b.RequestId != pending.RequestId || b.WorkflowId != pending.WorkflowId || !proto.Equal(b.Completed, pending.Completed) || b.RunId != "" && b.RunId != rid {
								return fmt.Errorf("changed action %v", b)
							}
						}
                        b:=inv.BufferedStarts[0]
                        if !b.HasCallback || b.Completed==nil {return fmt.Errorf("missing callback %v",b)}
                        injected:=strings.Contains(id,"-closed-inject-")
                        if injected&&!strings.Contains(strings.Join(rows," "),"injected=true") {if sample>=4{return fmt.Errorf("missing injected response %q",rows)};continue}
                        if b.RunId==rid && sample>=2 {
                            if b.StartTime==nil || !strings.Contains(strings.Join(rows," "),"status=OK run="+rid){return fmt.Errorf("missing successful retry %q",rows)}
                            fmt.Printf("scheduler retry outcome from=%s to=%s injected=%t recovered=true executions=1 run=%s\n",owner,recovery,injected,rid)
                            return nil
                        }
                        if b.RunId=="" && b.BackoffTime!=nil && sample>=8 && time.Since(b.BackoffTime.AsTime())>=10*time.Second {
                            desc,err:=env.Client.DescribeWorkflowExecution(observed,pending.WorkflowId,rid)
                            if err!=nil{return err}
                            if desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()!=rid{return fmt.Errorf("wrong target after backoff")}
                            fmt.Printf("scheduler retry outcome from=%s to=%s injected=%t recovered=false executions=1 run=%s ready=true backoff=%v watermark=%v elapsed=%v\n",owner,recovery,injected,rid,b.BackoffTime,inv.LastProcessedTime,time.Since(b.BackoffTime.AsTime()))
                            return nil
                        }
                    }
				})
			}
			if early {
				break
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
	source := func(closed bool) error {
		cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+start.WorkflowId, "-v", "rid="+start.RunId)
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
		if err != nil || proto.Unmarshal(raw, actual) != nil || actual.NamespaceId != ns || actual.BusinessId != id || actual.RunId == "" || actual.RunId != root.RunId || actual.ArchetypeId != root.ArchetypeId || len(actual.ComponentPath) != 0 || key != start.RequestId || cb.RequestId != key || nexus.GetUrl() != chasm.NexusCompletionHandlerURL {
			return fmt.Errorf("invalid source callback %v ref %v", cb, actual)
		}
		if !closed {
			token = &tokenpb.NexusOperationCompletion{ComponentRef: raw, RequestId: key}
			return nil
		}
		if string(raw) != string(token.ComponentRef) {
			return fmt.Errorf("changed callback reference")
		}
		return verifySuccess(cb, 1)
	}
	if err := source(false); err != nil {
		return err
	}
	var finished *schedulespb.BufferedStart
	check := func() error {
		if err := source(true); err != nil {
			return err
		}
		_, inv, last, err := schedulerCallbackRows(ctx, ns, id)
		if err != nil {
			return err
		}
		if len(inv.BufferedStarts) != 1 || !proto.Equal(last.Success, want) || last.Failure != nil {
			return fmt.Errorf("unexpected receiver %v result %v", inv, last)
		}
		b := inv.BufferedStarts[0]
		if b.GetCompleted().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED || b.Completed.CloseTime == nil || b.RunId != start.RunId || b.RequestId != start.RequestId || !b.HasCallback {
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
	owners := []string{original, original, cluster.Go}
	if early {
		owners = []string{recovery, recovery, cluster.Go}
	}
	for phase, owner := range owners {
		err := run(owner, func(c schedulerpb.SchedulerServiceClient) error {
			if phase == 0 {
				if !early {
					if err := complete(start.WorkflowId, start.RunId); err != nil {
						return err
					}
				}
				if err := eventually(ctx, 40*time.Second, check); err != nil {
					return err
				}
			}
			if err := check(); err != nil {
				return err
			}
			// A conflicting late result must not replace the real workflow output.
			conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return err
			}
			defer conn.Close()
			_, err = historyservice.NewHistoryServiceClient(conn).CompleteNexusOperationChasm(ctx, &historyservice.CompleteNexusOperationChasmRequest{Completion: token, CloseTime: timestamppb.Now(), Outcome: &historyservice.CompleteNexusOperationChasmRequest_Success{Success: &commonpb.Payload{Data: []byte("late")}}})
			if err != nil {
				return err
			}
			if err := check(); err != nil {
				return err
			}
			if err := singleSchedulerTarget(ctx, ns, id); err != nil {
				return err
			}
			if phase == 2 {
				d, err := c.DescribeSchedule(ctx, describe)
				if err != nil {
					return err
				}
				info := d.GetFrontendResponse().GetInfo()
				if !d.GetFrontendResponse().GetSchedule().GetState().GetPaused() || info.GetActionCount() != 1 || len(info.GetRunningWorkflows()) != 0 || len(info.GetRecentActions()) != 1 || info.RecentActions[0].GetStartWorkflowResult().GetRunId() != start.RunId || info.RecentActions[0].GetStartWorkflowStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
					return fmt.Errorf("Go takeover: %v", d)
				}
			}
			fmt.Printf("scheduler delivery owner=%s phase=%d workflow=%s scheduler=%s completed once with original payload\n", owner, phase, start.RunId, root.RunId)
			return nil
		})
		if err != nil {
			return fmt.Errorf("delivery %s phase %d: %w", owner, phase, err)
		}
	}
	return nil
}
