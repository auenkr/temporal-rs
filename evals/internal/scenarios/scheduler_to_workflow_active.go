package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/chasm/lib/scheduler/migration"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func SchedulerToWorkflowActive(owner string) Scenario {
	return schedulerScenario(owner, "scheduler_to_workflow_active")
}

// Seed on Go so both exporters consume the same persisted shape. A real open
// execution blocks two deferred actions whose enqueue order differs from time order.
func checkActiveExport(ctx context.Context, env *Env, owner string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, seed *schedulerpb.CreateFromMigrationStateRequest, crash bool, outcome enumspb.WorkflowExecutionStatus) error {
	drain := outcome != enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED
	s := seed.State.SchedulerState
	ns, id := seed.NamespaceId, s.ScheduleId
	wid := "temporal-sys-scheduler:" + id
	blocker := "block-" + id
	s.ConflictToken = 37
	s.Schedule.State.Paused = false
	s.Schedule.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL
	lead := 55 * time.Second
	if drain {
		// Keep periodic starts outside the longer callback and timeout checks.
		lead = 30 * time.Minute
	}
	fire := time.Now().UTC().Add(lead).Truncate(time.Second)
	s.Schedule.Spec.Interval[0].Phase = durationpb.New(fire.Sub(fire.Truncate(time.Hour)))
	s.Info.ActionCount = 1
	i := seed.State.InvokerState
	var old, legacy, running string
	var expected *schedulespb.StartScheduleArgs
	var closed *schedulerpb.SchedulerState
	if err := run(cluster.Go, func(c schedulerpb.SchedulerServiceClient) error {
		options := client.StartWorkflowOptions{ID: blocker, TaskQueue: blocker, WorkflowRunTimeout: time.Hour}
		if outcome == enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT {
			options.WorkflowRunTimeout = drainRunTimeout
			options.WorkflowExecutionTimeout = time.Hour
			if os.Getenv("SCHEDULER_RETRY_BLOCKER") == "true" {
				options.RetryPolicy = &temporal.RetryPolicy{InitialInterval: time.Second, MaximumAttempts: 2}
			}
		}
		w, err := env.Client.ExecuteWorkflow(ctx, options, "waiting")
		if err != nil {
			return err
		}
		running = w.GetRunID()
		at := timestamppb.New(time.Now().Add(-time.Minute))
		i.BufferedStarts = []*schedulespb.BufferedStart{{Attempt: 1, RequestId: blocker, WorkflowId: blocker, RunId: running, ActualTime: at, NominalTime: at, StartTime: at, HasCallback: !drain, OverlapPolicy: s.Schedule.Policies.OverlapPolicy}}
		for _, n := range []int{1, 2} {
			stamp := timestamppb.New(time.Now().Add(-time.Duration(n) * time.Second))
			i.BufferedStarts = append(i.BufferedStarts, &schedulespb.BufferedStart{Attempt: -1, RequestId: fmt.Sprintf("%s-%d", id, n), WorkflowId: fmt.Sprintf("%s-target-%d", id, n), NominalTime: stamp, ActualTime: stamp, OverlapPolicy: s.Schedule.Policies.OverlapPolicy})
		}
		if _, err = c.CreateFromMigrationState(ctx, seed); err != nil {
			return err
		}
		if drain {
			i.BufferedStarts[0].HasCallback = true
			return awaitDrainRegistration(ctx, ns, id, w, i)
		}
		return nil
	}); err != nil {
		return err
	}
	req := &schedulerpb.MigrateToWorkflowRequest{NamespaceId: ns, ScheduleId: id}
	replacement := cluster.Go
	if source := os.Getenv("SCHEDULER_BACKOFF_SOURCE"); drain && source != "" && source != "default" {
		if os.Getenv("SCHEDULER_BACKOFF_HANDBACK") != "true" || (source != cluster.Go && source != cluster.Rust) {
			return fmt.Errorf("invalid scheduler backoff source %q", source)
		}
		// Keep the all-Go restart control in each fixture.
		if owner == cluster.Rust {
			owner, replacement = source, cluster.Rust
		}
	}
	checkInput := func(legacyID string) error {
		if current, err := legacyOwner(ctx, ns, blocker); err != nil || current != strings.ReplaceAll(running, "-", "") {
			return fmt.Errorf("blocker changed %s %v", current, err)
		}
		event, err := env.Client.GetWorkflowHistory(ctx, wid, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
		if err != nil {
			return err
		}
		start := event.GetWorkflowExecutionStartedEventAttributes()
		var args schedulespb.StartScheduleArgs
		if err := converter.GetDefaultDataConverter().FromPayloads(start.GetInput(), &args); err != nil {
			return err
		}
		if strings.ReplaceAll(start.GetOriginalExecutionRunId(), "-", "") != legacyID || !proto.Equal(&args, expected) || args.GetSchedule().GetState().GetPaused() || !args.GetState().GetNeedRefresh() || len(args.State.BufferedStarts) != 2 || len(args.Info.RunningWorkflows) != 1 || args.Info.RunningWorkflows[0].RunId != running {
			return fmt.Errorf("active input got %v want %v", &args, expected)
		}
		for index, deferred := range args.State.BufferedStarts {
			if !proto.Equal(deferred, i.BufferedStarts[index+1]) {
				return fmt.Errorf("deferred start %d changed: %v", index, deferred)
			}
		}
		fmt.Printf("active input exporter=%s crash=%t legacy=%s blocker=%s deferred=%s,%s\n", owner, crash, legacyID, running, args.State.BufferedStarts[0].RequestId, args.State.BufferedStarts[1].RequestId)
		return schedulerTargetCount(ctx, ns, id, 0)
	}
	phases := 2
	if crash {
		phases = 1
	}
	for phase := range phases {
		exporter := owner
		if drain && phase == 0 {
			exporter = cluster.Go
		}
		if err := run(exporter, func(c schedulerpb.SchedulerServiceClient) error {
			if phase == 0 {
				rid, root, err := migrationRows(ctx, ns, id)
				if err != nil || rid == "" || root.GetClosed() || root.GetSchedule().GetState().GetPaused() || root.GetWorkflowMigration() != nil {
					return fmt.Errorf("unexpected active source %v %v", root, err)
				}
				old = rid
				if err := verifyInvoker(ctx, ns, id, i); err != nil {
					return err
				}
				raw, err := chainSQL(ctx, id, `SELECT encode(data,'hex') FROM chasm_node_maps WHERE workflow_id=:'wid' AND chasm_path=convert_to('Generator','UTF8');`)
				if err != nil {
					return err
				}
				data, err := hex.DecodeString(raw)
				if err != nil {
					return err
				}
				g := &schedulerpb.GeneratorState{}
				if err := proto.Unmarshal(data, g); err != nil || g.LastProcessedTime == nil {
					return fmt.Errorf("missing generator watermark %v", err)
				}
				expected = migration.CHASMToLegacyStartScheduleArgs(root, g, i, nil, nil, nil, nil, time.Now())
				if crash {
					next := cluster.Rust
					if owner == cluster.Rust {
						next = cluster.Go
					}
					if err := crashReverseAtClose(ctx, env, c, seed, next, func(run string) error {
						legacy = run
						return checkInput(run)
					}); err != nil {
						return err
					}
					rid, closed, err = migrationRows(ctx, ns, id)
					if err != nil || rid != old || !closed.GetClosed() || closed.GetWorkflowMigration() != nil {
						return fmt.Errorf("invalid recovered source %s %v", rid, err)
					}
					return nil
				}
				if _, err = c.MigrateToWorkflow(ctx, req); err != nil {
					return fmt.Errorf("active export %s: %w", exporter, err)
				}
				if err := eventually(ctx, 30*time.Second, func() error {
					rid, root, err := migrationRows(ctx, ns, id)
					if err != nil || rid != old || !root.GetClosed() || root.GetWorkflowMigration() != nil || !root.GetSchedule().GetState().GetPaused() {
						return fmt.Errorf("waiting for closed paused source %v %v", root, err)
					}
					closed = root
					return nil
				}); err != nil {
					return err
				}
				legacy, err = legacyOwner(ctx, ns, wid)
				if err != nil || legacy == "" {
					return fmt.Errorf("missing legacy %s %v", legacy, err)
				}
				if err := checkInput(legacy); err != nil {
					return err
				}
			}
			_, err := c.MigrateToWorkflow(ctx, req)
			fmt.Printf("active export owner=%s phase=%d source=%s legacy=%s blocker=%s deferred=2 replay=%v\n", exporter, phase, old, legacy, running, err)
			if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "schedule closed" {
				return fmt.Errorf("unexpected replay %v", err)
			}
			if rid, root, err := migrationRows(ctx, ns, id); err != nil || rid != old || !proto.Equal(root, closed) {
				return fmt.Errorf("source changed %v %v", root, err)
			}
			if current, err := legacyOwner(ctx, ns, wid); err != nil || current != legacy {
				return fmt.Errorf("legacy changed %s %v", current, err)
			}
			if current, err := legacyOwner(ctx, ns, blocker); err != nil || current != strings.ReplaceAll(running, "-", "") {
				return fmt.Errorf("blocker changed %s %v", current, err)
			}
			if drain {
				if phase == 0 {
					return awaitWatcher(ctx, env, wid, blocker)
				}
				return drainReverse(ctx, env, ns, id, legacy, old, closed, i, outcome, replacement)
			}
			return schedulerTargetCount(ctx, ns, id, 0)
		}); err != nil {
			return err
		}
	}
	if drain {
		// The callback scenario already completed its targets in drainReverse.
		return nil
	}
	// The V1 worker watches the blocker independently of CHASM callbacks.
	// Pin the original legacy run and the first execution of each watched ID.
	legacyRun, err := uuid.Parse(legacy)
	if err != nil {
		return err
	}
	watch := func(target, run string) error {
		ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		events := env.Client.GetWorkflowHistory(ctx, wid, legacyRun.String(), true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				return err
			}
			a := event.GetActivityTaskScheduledEventAttributes()
			if !strings.Contains(a.GetActivityType().GetName(), "WatchWorkflow") {
				continue
			}
			var req schedulespb.WatchWorkflowRequest
			if err := converter.GetDefaultDataConverter().FromPayloads(a.Input, &req); err != nil {
				return err
			}
			if req.LongPoll && req.GetExecution().GetWorkflowId() == target {
				fmt.Printf("active watch exporter=%s crash=%t legacy=%s event=%d target=%s run=%s\n", owner, crash, legacy, event.EventId, target, req.FirstExecutionRunId)
				return equal("watched first run", req.FirstExecutionRunId, run)
			}
		}
		return fmt.Errorf("missing V1 watcher for %s", target)
	}
	complete := func(target, queue, run string) error {
		if err := (resetWorkflow{env: env, id: target, queue: queue}).completeTask(ctx, run, true); err != nil {
			return fmt.Errorf("complete %s: %w", target, err)
		}
		return env.Client.GetWorkflow(ctx, target, run).Get(ctx, nil)
	}
	if err := watch(blocker, running); err != nil {
		return err
	}
	if err := schedulerTargetCount(ctx, ns, id, 0); err != nil {
		return err
	}
	if err := complete(blocker, blocker, running); err != nil {
		return err
	}
	for n, start := range i.BufferedStarts[1:] {
		// Pinned V1 derives IDs from nominal seconds, but drains in enqueue order.
		target := id + "-target-" + start.NominalTime.AsTime().UTC().Truncate(time.Second).Format(time.RFC3339)
		var rid string
		if err := eventually(ctx, 30*time.Second, func() error {
			var err error
			rid, err = legacyOwner(ctx, ns, target)
			if err != nil || rid == "" {
				return fmt.Errorf("waiting for deferred %s: %v", target, err)
			}
			return nil
		}); err != nil {
			return err
		}
		run, err := uuid.Parse(rid)
		if err != nil {
			return err
		}
		if n == 0 {
			if err := watch(target, run.String()); err != nil {
				return err
			}
			// The clean export restarts the same implementation. After a
			// migration crash, return from the recovery owner to the exporter.
			if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("EVALS_SCENARIO") != "scheduler_to_workflow_active" {
				return fmt.Errorf("drain crash requires the active Actions fixture")
			}
			boundary := func(stage string) error {
				if err := schedulerTargetCount(ctx, ns, id, 1); err != nil {
					return err
				}
				if current, err := legacyOwner(ctx, ns, target); err != nil || current != rid {
					return fmt.Errorf("%s first target changed %s %v", stage, current, err)
				}
				if current, err := legacyOwner(ctx, ns, wid); err != nil || current != legacy {
					return fmt.Errorf("%s V1 changed %s %v", stage, current, err)
				}
				if source, root, err := schedulerRoot(ctx, ns, id, true); err != nil || source != old || !proto.Equal(root, closed) {
					return fmt.Errorf("%s closed source changed %s %v", stage, source, err)
				}
				fmt.Printf("drain boundary stage=%s exporter=%s crash=%t legacy=%s first=%s targets=1\n", stage, owner, crash, legacy, rid)
				return nil
			}
			if err := boundary("before"); err != nil {
				return err
			}
			peers := env.Cluster.PIDs()
			if err := env.Cluster.CrashService("history"); err != nil {
				return err
			}
			if err := boundary("down"); err != nil {
				return err
			}
			if err := env.Cluster.RecoverHistory(ctx, owner); err != nil {
				return err
			}
			after := env.Cluster.PIDs()
			for _, service := range cluster.Services {
				if after[service] == 0 || (after[service] != peers[service]) != (service == "history") {
					return fmt.Errorf("unexpected drain takeover %v -> %v", peers, after)
				}
			}
			fmt.Printf("drain takeover exporter=%s crash=%t history=%d->%d\n", owner, crash, peers["history"], after["history"])
			if err := boundary("recovered"); err != nil {
				return err
			}
			if err := watch(target, run.String()); err != nil {
				return err
			}
		}
		if err := schedulerTargetCount(ctx, ns, id, n+1); err != nil {
			return err
		}
		if err := complete(target, "sentinel-test", run.String()); err != nil {
			return err
		}
		fmt.Printf("active drained exporter=%s crash=%t ordinal=%d target=%s run=%s\n", owner, crash, n+1, target, rid)
	}
	if current, err := legacyOwner(ctx, ns, wid); err != nil || current != legacy {
		return fmt.Errorf("legacy changed after drain %s %v", current, err)
	}
	if rid, root, err := schedulerRoot(ctx, ns, id, true); err != nil || rid != old || !proto.Equal(root, closed) {
		return fmt.Errorf("closed source changed after drain %s %v", rid, err)
	}
	if err := schedulerTargetCount(ctx, ns, id, 2); err != nil {
		return err
	}
	if delay := time.Until(fire); delay <= 0 {
		return fmt.Errorf("drain crossed first periodic tick %s", fire)
	} else {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	target := id + "-target-" + fire.Format(time.RFC3339)
	var tick uuid.UUID
	if err := eventually(ctx, 30*time.Second, func() error {
		rid, err := legacyOwner(ctx, ns, target)
		if err != nil || rid == "" {
			return fmt.Errorf("waiting for periodic target %s: %v", target, err)
		}
		tick, err = uuid.Parse(rid)
		return err
	}); err != nil {
		return err
	}
	event, err := env.Client.GetWorkflowHistory(ctx, target, tick.String(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
	if err != nil {
		return err
	}
	start := event.GetWorkflowExecutionStartedEventAttributes()
	attrs := start.GetSearchAttributes().GetIndexedFields()
	dc := converter.GetDefaultDataConverter()
	var by string
	var nominal time.Time
	if event.GetEventTime().AsTime().Before(fire) || start.GetIdentity() != "temporal-scheduler-"+env.Namespace+"-"+id || start.GetTaskQueue().GetName() != "sentinel-test" || dc.FromPayload(attrs["TemporalScheduledById"], &by) != nil || by != id || dc.FromPayload(attrs["TemporalScheduledStartTime"], &nominal) != nil || !nominal.Equal(fire) {
		return fmt.Errorf("unexpected periodic start for %s: %v", fire, event)
	}
	if err := complete(target, "sentinel-test", tick.String()); err != nil {
		return err
	}
	// V1 records the start asynchronously from the target's own completion.
	if err := eventually(ctx, 30*time.Second, func() error {
		value, err := env.Client.QueryWorkflow(ctx, wid, legacyRun.String(), "describe")
		if err != nil {
			return err
		}
		var desc schedulespb.DescribeResponse
		if err := value.Get(&desc); err != nil {
			return err
		}
		info := desc.GetInfo()
		if info.GetActionCount() != 4 || info.GetBufferSize() != 0 || len(info.GetFutureActionTimes()) == 0 || !info.FutureActionTimes[0].AsTime().Equal(fire.Add(time.Hour)) {
			return fmt.Errorf("unexpected V1 state after periodic start: %v", info)
		}
		matches := 0
		for _, action := range info.RecentActions {
			if action.GetScheduleTime().AsTime().Equal(fire) {
				matches++
				if action.GetStartWorkflowResult().GetWorkflowId() != target || action.GetStartWorkflowResult().GetRunId() != tick.String() {
					return fmt.Errorf("periodic action changed: %v", action)
				}
			}
		}
		return equal("periodic action count", matches, 1)
	}); err != nil {
		return err
	}
	if current, err := legacyOwner(ctx, ns, wid); err != nil || current != legacy {
		return fmt.Errorf("legacy changed after tick %s %v", current, err)
	}
	if rid, root, err := schedulerRoot(ctx, ns, id, true); err != nil || rid != old || !proto.Equal(root, closed) {
		return fmt.Errorf("closed source changed after tick %s %v", rid, err)
	}
	if err := schedulerTargetCount(ctx, ns, id, 3); err != nil {
		return err
	}
	fmt.Printf("active periodic exporter=%s crash=%t legacy=%s nominal=%s started=%s run=%s actions=4 targets=3 buffered=0\n", owner, crash, legacy, fire.Format(time.RFC3339), event.EventTime.AsTime().Format(time.RFC3339Nano), tick)
	return nil
}
