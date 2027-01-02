package scenarios

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/chasm/lib/scheduler/migration"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func SchedulerPublicTrace(original string) Scenario {
	return schedulerScenario(original, "scheduler_public_trace")
}
func SchedulerSentinel(original string) Scenario {
	return schedulerScenario(original, "scheduler_sentinel")
}
func SchedulerInvoker(original string) Scenario {
	return schedulerScenario(original, "scheduler_invoker")
}
func SchedulerGenerator(original string) Scenario {
	return schedulerScenario(original, "scheduler_generator")
}
func schedulerScenario(original, name string) Scenario {
	return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
		interval := time.Hour
		if name == "scheduler_reverse" || name == "scheduler_chain" && original == cluster.Go || name == "scheduler_delivery" || name == "scheduler_generator" || name == "scheduler_invoker" || name == "scheduler_migration" {
			interval = 5 * time.Second
		}
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		namespaceID := ns.NamespaceInfo.Id
		seed, reserved, real := uuid.NewString(), uuid.NewString(), uuid.NewString()
		var retained *schedulerpb.InvokerState
		migrate := func(id string) *schedulerpb.CreateFromMigrationStateRequest {
			now := time.Now()
			return migration.LegacyToCreateFromMigrationStateRequest(&schedulepb.Schedule{
				Spec:     &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(interval)}}},
				State:    &schedulepb.ScheduleState{Paused: true, Notes: "keep original"},
				Policies: &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP},
				Action: &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
					WorkflowId: id + "-target", WorkflowType: &commonpb.WorkflowType{Name: "waiting"}, TaskQueue: &taskqueuepb.TaskQueue{Name: "sentinel-test"},
				}}},
			}, &schedulepb.ScheduleInfo{CreateTime: timestamppb.New(now)}, &schedulespb.InternalState{Namespace: env.Namespace, NamespaceId: namespaceID, ScheduleId: id, LastProcessedTime: timestamppb.New(now)}, nil, nil, now)
		}
		run := func(owner string, check func(schedulerpb.SchedulerServiceClient) error) error {
			if (name == "scheduler_handoff_ready" || name == "scheduler_closed_target" || name == "scheduler_missing_target" || name == "scheduler_permit_handoff" || name == "scheduler_permit_recovery") && env.Cluster.PIDs()["history"] == 0 {
				// The scenario stopped the previous owner itself.
				if err := env.Cluster.StartStoppedHistory(ctx, owner); err != nil {
					return err
				}
			} else if name == "scheduler_timer_terminate_restart" && env.Cluster.PIDs()["history"] == 0 {
				if err := env.Cluster.RecoverHistory(ctx, owner); err != nil {
					return err
				}
			} else if name != "scheduler_update_times" && name != "scheduler_public_trace" && name != "scheduler_delete_guards" && name != "scheduler_id_reuse" && name != "scheduler_public_id_reuse" {
				if err := env.Cluster.SwapHistory(ctx, owner); err != nil {
					return err
				}
			} else if owner != original {
				return fmt.Errorf("trace must keep %s History", original)
			}
			conn, err := cluster.SchedulerHistory(false)
			if err != nil {
				return err
			}
			defer conn.Close()
			return check(schedulerpb.NewSchedulerServiceClient(conn))
		}
		reserve := func(id string) *schedulerpb.CreateSentinelRequest {
			return &schedulerpb.CreateSentinelRequest{NamespaceId: namespaceID, Namespace: env.Namespace, ScheduleId: id, RequestId: uuid.NewString()}
		}
		describe := func(id string) *schedulerpb.DescribeScheduleRequest {
			return &schedulerpb.DescribeScheduleRequest{NamespaceId: namespaceID, FrontendRequest: &workflowservice.DescribeScheduleRequest{Namespace: env.Namespace, ScheduleId: id}}
		}
		switch name {
		case "scheduler_pending_timers", "scheduler_timer_restart", "scheduler_timer_overlap", "scheduler_timer_full", "scheduler_timer_queued", "scheduler_timer_all", "scheduler_timer_all_limited", "scheduler_timer_all_mixed", "scheduler_timer_cancel", "scheduler_timer_cancel_restart", "scheduler_timer_cancel_pending", "scheduler_timer_terminate", "scheduler_timer_terminate_restart", "scheduler_timer_skip":
			interval = timerInterval
			pairs := [][2]string{{original, original}}
			if name != "scheduler_timer_restart" && name != "scheduler_timer_cancel_restart" && name != "scheduler_timer_terminate_restart" && name != "scheduler_timer_full" && name != "scheduler_timer_all_limited" && original == cluster.Rust {
				pairs = [][2]string{{cluster.Go, cluster.Rust}, {cluster.Rust, cluster.Go}}
			}
			prefix := "chain-timers-"
			if name == "scheduler_timer_skip" {
				prefix += "skip-"
			} else if name == "scheduler_timer_terminate" || name == "scheduler_timer_terminate_restart" {
				prefix += "terminate-"
			} else if name == "scheduler_timer_cancel" || name == "scheduler_timer_cancel_restart" || name == "scheduler_timer_cancel_pending" {
				prefix += "cancel-"
			} else if name == "scheduler_timer_all" {
				prefix += "all-"
			} else if name == "scheduler_timer_all_limited" || name == "scheduler_timer_all_mixed" {
				prefix += "all-limited-"
			}
			for _, pair := range pairs {
				if err := checkSchedulerTimers(ctx, env, run, migrate(prefix+uuid.NewString()), pair, name); err != nil {
					return fmt.Errorf("timers %s to %s: %w", pair[0], pair[1], err)
				}
			}
			return nil
		}
		if name == "scheduler_to_workflow_active" {
			if err := checkActiveExport(ctx, env, original, run, migrate(real), false, enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED); err != nil {
				return err
			}
			return checkActiveExport(ctx, env, original, run, migrate(reserved), true, enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED)
		}
		if name == "scheduler_to_workflow_drain" {
			if os.Getenv("SCHEDULER_TIMEOUT_BLOCKER") == "true" || os.Getenv("SCHEDULER_RETRY_BLOCKER") == "true" {
				return checkActiveExport(ctx, env, original, run, migrate(uuid.NewString()), false, enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT)
			}
			for _, outcome := range []enumspb.WorkflowExecutionStatus{
				enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
				enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED,
				enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
			} {
				if err := checkActiveExport(ctx, env, original, run, migrate(uuid.NewString()), false, outcome); err != nil {
					return fmt.Errorf("reverse blocker %s: %w", outcome, err)
				}
			}
			return nil
		}
		if name == "scheduler_to_workflow_cross" {
			next := cluster.Rust
			if original == cluster.Rust {
				next = cluster.Go
			}
			return run(original, func(c schedulerpb.SchedulerServiceClient) error {
				return crashReverse(ctx, env, c, migrate(real), next)
			})
		}
		if name == "scheduler_to_workflow" {
			return checkToWorkflow(ctx, env, original, run, migrate(real), migrate(reserved))
		}
		if name == "scheduler_id_reuse" || name == "scheduler_public_id_reuse" {
			return run(original, func(c schedulerpb.SchedulerServiceClient) error {
				return checkIDReuse(ctx, c, migrate, name == "scheduler_public_id_reuse")
			})
		}
		if name == "scheduler_update_handoff" {
			pairs := [][2]string{{cluster.Go, cluster.Go}}
			if original == cluster.Rust {
				pairs = [][2]string{{cluster.Go, cluster.Rust}, {cluster.Rust, cluster.Go}}
			}
			for _, pair := range pairs {
				err := run(pair[0], func(c schedulerpb.SchedulerServiceClient) error {
					return checkScheduleUpdateTimes(ctx, c, reserve(uuid.NewString()), migrate(uuid.NewString()), &updateHandoff{env, pair[0], pair[1]})
				})
				if err != nil {
					return fmt.Errorf("update handoff %s to %s and back: %w", pair[0], pair[1], err)
				}
			}
			return nil
		}
		if name == "scheduler_update_times" {
			return run(original, func(c schedulerpb.SchedulerServiceClient) error {
				return checkScheduleUpdateTimes(ctx, c, reserve(seed), migrate(real), nil)
			})
		}
		if name == "scheduler_delete_guards" {
			return run(original, func(c schedulerpb.SchedulerServiceClient) error {
				return checkDeleteGuards(ctx, c, reserve(seed), migrate(seed), migrate(real))
			})
		}
		if name == "scheduler_public_trace" {
			id := "chain-buffer-" + real
			return checkBufferOne(ctx, env, run, migrate(id), describe(id), original, original, name)
		}
		switch name {
		case "scheduler_public", "scheduler_collision", "scheduler_patch", "scheduler_buffer_one",
			"scheduler_mixed_skip", "scheduler_mixed_buffer", "scheduler_selected_skip",
			"scheduler_selected_buffer", "scheduler_unblocked_buffer", "scheduler_selected_arrivals",
			"scheduler_pending_open_slot", "scheduler_pending_patch", "scheduler_pending_update",
			"scheduler_pending_resume", "scheduler_pending_budget", "scheduler_pending_due", "scheduler_pending_hourly":
			pairs := [][2]string{{cluster.Go, cluster.Go}}
			if original == cluster.Rust {
				pairs = [][2]string{{cluster.Go, cluster.Rust}, {cluster.Rust, cluster.Go}, {cluster.Rust, cluster.Rust}}
			}
			for _, pair := range pairs {
				if name == "scheduler_pending_due" {
					id := "chain-due-concurrent-" + uuid.NewString()
					if err := checkSchedulerDelivery(ctx, env, pair[0], run, migrate(id), describe(id), pair[1]); err != nil {
						return fmt.Errorf("due %s to %s: %w", pair[0], pair[1], err)
					}
					continue
				}
				id := "chain-buffer-" + uuid.NewString()
				if name == "scheduler_pending_hourly" {
					id = "chain-hourly-" + uuid.NewString()
				}
				if err := checkBufferOne(ctx, env, run, migrate(id), describe(id), pair[0], pair[1], name); err != nil {
					return fmt.Errorf("buffer %s to %s: %w", pair[0], pair[1], err)
				}
			}
			return nil
		}
		if name == "scheduler_concurrent" {
			interval = 5 * time.Second
			id := "chain-reverse-concurrent-" + real
			if err := checkSchedulerDelivery(ctx, env, original, run, migrate(id), describe(id), original); err != nil || original == cluster.Go {
				return err
			}
			interval = time.Hour
			for _, recovery := range []string{cluster.Rust, cluster.Go} {
				id = "chain-concurrent-" + uuid.NewString()
				if err := checkSchedulerDelivery(ctx, env, original, run, migrate(id), describe(id), recovery); err != nil {
					return fmt.Errorf("concurrent recovery by %s: %w", recovery, err)
				}
			}
			return nil
		}
		if name == "scheduler_ownership" {
			id := "chain-fence-" + real
			if original == cluster.Go {
				interval = 5 * time.Second
				id = "chain-reverse-fence-" + real
			}
			return checkSchedulerDelivery(ctx, env, original, run, migrate(id), describe(id), original)
		}
		if name == "scheduler_early" {
			interval = 5 * time.Second
			id := "chain-reverse-early-" + real
			if err := checkSchedulerDelivery(ctx, env, original, run, migrate(id), describe(id), original); err != nil || original == cluster.Go {
				return err
			}
			interval = time.Hour
			for _, recovery := range []string{cluster.Rust, cluster.Go} {
				id = "chain-early-" + uuid.NewString()
				if err := checkSchedulerDelivery(ctx, env, original, run, migrate(id), describe(id), recovery); err != nil {
					return err
				}
			}
			return nil
		}
		if name == "scheduler_transfer_limit" {
			interval = 5 * time.Second
			if outcome := os.Getenv("SCHEDULER_EXHAUSTED_OUTCOME"); outcome != "" {
				seed := migrate("chain-reverse-retry-limit-" + uuid.NewString())
				return checkTransferLimit(ctx, env, original, run, seed, false, outcome)
			}
			for _, kind := range []string{"terminal", "limit"} {
				seed := migrate("chain-reverse-retry-" + kind + "-" + uuid.NewString())
				if err := checkTransferLimit(ctx, env, original, run, seed, kind == "terminal", "success"); err != nil {
					return fmt.Errorf("%s: %w", kind, err)
				}
			}
			return nil
		}
		if name == "scheduler_closed_target" {
			interval = 5 * time.Second
			return checkClosedTargets(ctx, env, original, run, func(kind string) *schedulerpb.CreateFromMigrationStateRequest {
				return migrate(crossShardScheduleID(namespaceID, "chain-reverse-retry-closed-"+kind+"-", interval))
			})
		}
		if name == "scheduler_handoff_ready" {
			interval = 5 * time.Second
			return checkHandoffReady(ctx, env, original, run, func(kind string) *schedulerpb.CreateFromMigrationStateRequest {
				return migrate(crossShardScheduleID(namespaceID, "chain-reverse-retry-closed-"+kind+"-", interval))
			})
		}
		if name == "scheduler_missing_target" {
			return checkMissingTargets(ctx, env, original, run, migrate)
		}
		if name == "scheduler_permit_handoff" {
			return checkPermitHandoff(ctx, env, original, run, migrate)
		}
		if name == "scheduler_permit_recovery" {
			return checkPermitRecovery(ctx, env, original, run, migrate)
		}
		if name == "scheduler_transfer_retry" {
			interval = 5 * time.Second
			id := crossShardRetryID(namespaceID, interval)
			return checkSchedulerDelivery(ctx, env, original, run, migrate(id), describe(id), cluster.Go)
		}
		if name == "scheduler_predispatch" {
			interval = 5 * time.Second
			id := "chain-reverse-pre-" + real
			if err := checkSchedulerDelivery(ctx, env, original, run, migrate(id), describe(id), original); err != nil || original == cluster.Go {
				return err
			}
			interval = time.Hour
			id = "chain-pre-" + uuid.NewString()
			return checkSchedulerDelivery(ctx, env, original, run, migrate(id), describe(id), cluster.Go)
		}
		if name == "scheduler_reverse" {
			id := "chain-reverse-" + real
			return checkSchedulerDelivery(ctx, env, original, run, migrate(id), describe(id), original)
		}
		if name == "scheduler_chain" {
			id := "chain-" + real
			if original == cluster.Go {
				return checkSchedulerDelivery(ctx, env, original, run, migrate(id), describe(id), "")
			}
			for _, recovery := range []string{cluster.Rust, cluster.Go} {
				trial := id + "-" + recovery
				if err := checkSchedulerDelivery(ctx, env, original, run, migrate(trial), describe(trial), recovery); err != nil {
					return fmt.Errorf("recovery by %s: %w", recovery, err)
				}
			}
			return nil
		}
		if name == "scheduler_delivery_retry" || name == "scheduler_delivery_lost_ack" || name == "scheduler_delivery_terminal" || name == "scheduler_delivery_repeated" {
			interval = 5 * time.Second
			pairs := [][2]string{{cluster.Go, cluster.Go}}
			if original == cluster.Rust {
				pairs = [][2]string{{cluster.Go, cluster.Rust}, {cluster.Rust, cluster.Go}}
			}
			for _, pair := range pairs {
				id := "retry-delivery-" + uuid.NewString()
				if err := checkSchedulerDelivery(ctx, env, pair[0], run, migrate(id), describe(id), pair[1]); err != nil {
					return fmt.Errorf("delivery retry %s to %s: %w", pair[0], pair[1], err)
				}
			}
			return nil
		}
		if name == "scheduler_delivery" {
			return checkSchedulerDelivery(ctx, env, original, run, migrate(real), describe(real), "")
		}
		if name == "scheduler_active" {
			for _, transport := range []string{cluster.Go, cluster.Rust} {
				req := migrate(real + "-" + transport)
				if err := run(cluster.Go, func(c schedulerpb.SchedulerServiceClient) error {
					_, err := c.CreateFromMigrationState(ctx, req)
					return err
				}); err != nil {
					return err
				}
				if err := checkActive(ctx, env, original, run, req, transport); err != nil {
					return fmt.Errorf("%s scheduler dispatch: %w", transport, err)
				}
			}
			return nil
		}
		if name == "scheduler_migration" {
			return checkPausedMigration(ctx, env, original, run, migrate(real), describe(real), interval)
		}
		if err := run(cluster.Go, func(c schedulerpb.SchedulerServiceClient) error {
			req := migrate(real)
			if name == "scheduler_completion" || name == "scheduler_visibility" {
				seedSchedulerCallbacks(req)
				if name == "scheduler_visibility" {
					req.State.Memo = map[string]*commonpb.Payload{"team": scheduleUserMemo()}
				}
			}
			if name == "scheduler_invoker" {
				retained = seedInvoker(req)
			}
			if _, err := c.CreateFromMigrationState(ctx, req); err != nil {
				return err
			}
			_, err := c.CreateSentinel(ctx, reserve(seed))
			return err
		}); err != nil {
			return fmt.Errorf("seed schedules: %w", err)
		}
		if name == "scheduler_completion" || name == "scheduler_visibility" {
			return checkSchedulerCallbacks(ctx, env, namespaceID, real, original, run, describe(real), name == "scheduler_visibility")
		}
		if name == "scheduler_generator" || name == "scheduler_invoker" {
			return checkGenerator(ctx, env, namespaceID, real, original, run, describe(real), interval, retained)
		}
		check := func(c schedulerpb.SchedulerServiceClient) error {
			for _, id := range []string{seed, reserved} {
				_, err := c.DescribeSchedule(ctx, describe(id))
				if status.Code(err) != codes.NotFound || status.Convert(err).Message() != "scheduler not found for ID: "+id {
					return fmt.Errorf("sentinel describe: %v", err)
				}
				_, err = c.CreateFromMigrationState(ctx, migrate(id))
				if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "schedule is a sentinel; please retry after sentinel expires" {
					return fmt.Errorf("sentinel collision: %v", err)
				}
				if _, err = c.CreateSentinel(ctx, reserve(id)); err != nil {
					return fmt.Errorf("existing sentinel: %w", err)
				}
			}
			_, err := c.CreateSentinel(ctx, reserve(real))
			if status.Code(err) != codes.AlreadyExists || status.Convert(err).Message() != fmt.Sprintf("schedule %q is already registered", real) {
				return fmt.Errorf("reserve real: %v", err)
			}
			_, err = c.CreateFromMigrationState(ctx, migrate(real))
			if status.Code(err) != codes.AlreadyExists || status.Convert(err).Message() != fmt.Sprintf("schedule %q is already registered", real) {
				return fmt.Errorf("duplicate migration: %v", err)
			}
			return nil
		}
		if err := run(original, func(c schedulerpb.SchedulerServiceClient) error {
			req := reserve(reserved)
			for range 2 {
				if _, err := c.CreateSentinel(ctx, req); err != nil {
					return fmt.Errorf("reserve: %w", err)
				}
			}
			return check(c)
		}); err != nil {
			return fmt.Errorf("selected owner: %w", err)
		}
		if err := run(cluster.Go, func(c schedulerpb.SchedulerServiceClient) error {
			if err := check(c); err != nil {
				return err
			}
			resp, err := c.DescribeSchedule(ctx, describe(real))
			if err != nil {
				return err
			}
			if resp.GetFrontendResponse().GetSchedule().GetState().GetNotes() != "keep original" {
				return fmt.Errorf("real schedule overwritten")
			}
			return nil
		}); err != nil {
			return fmt.Errorf("Go reload: %w", err)
		}
		fmt.Printf("scheduler sentinel %s and real schedule survived %s to Go handoff\n", reserved, original)
		if original != cluster.Go {
			return env.Cluster.SwapHistory(ctx, original)
		}
		return nil
	}}
}
