package scenarios

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func SchedulerTimerAllowAll(original string) Scenario {
	const name = "scheduler_timer_allow_all"
	return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
		from := original
		owners := []string{cluster.Go}
		if original == cluster.Rust {
			owners = []string{cluster.Go, cluster.Rust, cluster.Rust}
		}
		for _, to := range owners {
			phases := SchedulerOnce(name)
			if err := phases[0].Run(ctx, env); err != nil {
				return fmt.Errorf("ALLOW_ALL first start on %s: %w", from, err)
			}
			before := env.Cluster.PIDs()["history"]
			if err := env.Cluster.SwapHistory(ctx, to); err != nil {
				return err
			}
			after := env.Cluster.PIDs()["history"]
			if before == 0 || after == 0 || before == after {
				return fmt.Errorf("History did not restart: %d -> %d", before, after)
			}
			fmt.Printf("scheduler allow_all from=%s to=%s pid=%d->%d\n", from, to, before, after)
			if err := phases[1].Run(ctx, env); err != nil {
				return fmt.Errorf("ALLOW_ALL %s to %s: %w", from, to, err)
			}
			from = to
		}
		return nil
	}}
}

// The window of scheduler_catchup is the default in config/scheduler-catchup.yaml.
//
// Bound the observation window even for schedules without a finite budget.
func SchedulerOnce(name string) []Scenario {
	const period = 15 * time.Second
	total := 1
	overlap := name == "scheduler_timer_allow_all"
	if overlap {
		total = 2
	}
	if name == "scheduler_recurring" {
		total = 3
	}
	catchup := name == "scheduler_catchup"
	unlimited := name == "scheduler_unlimited" || catchup
	skipped := 0
	if catchup {
		skipped = 1
	}
	if unlimited {
		total = 4 - skipped
	}
	budget := func(count int) (int64, int64, int) {
		if unlimited {
			return 1, 0, 10
		}
		return int64(count + 1), int64(total - count), total - count
	}
	byTime := func(a, b *schedulepb.ScheduleActionResult) int {
		return a.GetScheduleTime().AsTime().Compare(b.GetScheduleTime().AsTime())
	}
	id := "once-" + uuid.NewString()
	var ns, run string
	runs := make([]string, total)
	var request *workflowservice.CreateScheduleRequest
	var fire, restartBefore time.Time
	actionTime := func(index int) time.Time {
		if index > 0 {
			index += skipped
		}
		return fire.Add(time.Duration(index) * period)
	}
	describe := func(ctx context.Context, env *Env) (*workflowservice.DescribeScheduleResponse, error) {
		return env.Client.WorkflowService().DescribeSchedule(ctx, &workflowservice.DescribeScheduleRequest{Namespace: env.Namespace, ScheduleId: id})
	}
	targetID := func(at time.Time) string { return id + "-target-" + at.UTC().Format(time.RFC3339) }
	recorded := func(ctx context.Context, count int) error {
		scheduleRun, s, err := schedulerRoot(ctx, ns, id, true)
		if err != nil {
			return err
		}
		token, remaining, _ := budget(count)
		state := s.GetSchedule().GetState()
		if overlap && (s.GetInfo().GetOverlapSkipped() != 0 || s.GetInfo().GetMissedCatchupWindow() != 0 || s.GetInfo().GetBufferDropped() != 0) {
			return fmt.Errorf("unexpected ALLOW_ALL loss: %v", s.Info)
		}
		if count > 1 && s.GetInfo().GetMissedCatchupWindow() != int64(skipped) {
			return fmt.Errorf("unexpected missed count %v", s.GetInfo())
		}
		if scheduleRun != run || s.GetConflictToken() != token || state.GetPaused() || state.GetLimitedActions() == unlimited || state.GetRemainingActions() != remaining || s.GetInfo().GetActionCount() != int64(count) || len(s.GetInfo().GetRecentActions()) != count {
			return fmt.Errorf("waiting for %d recorded actions %s %v", count, scheduleRun, s)
		}
		slices.SortFunc(s.Info.RecentActions, byTime)
		for j, a := range s.Info.RecentActions {
			at := actionTime(j)
			rid := a.GetStartWorkflowResult().GetRunId()
			if rid == "" || (runs[j] != "" && runs[j] != rid) || a.GetStartWorkflowResult().GetWorkflowId() != targetID(at) || !a.GetScheduleTime().AsTime().Equal(at) {
				return fmt.Errorf("wrong action %v", a)
			}
			runs[j] = rid
		}
		return schedulerTargetCount(ctx, ns, id, count)
	}
	create := func(ctx context.Context, env *Env) error {
		c := env.Client.WorkflowService()
		n, err := c.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		ns = n.NamespaceInfo.Id
		input, err := converter.GetDefaultDataConverter().ToPayloads(id)
		if err != nil {
			return err
		}
		// Leave at least ten seconds before the first UTC boundary for the restart.
		if wait := time.Until(time.Now().Truncate(period).Add(period)); wait < 10*time.Second {
			time.Sleep(wait + 100*time.Millisecond)
		}
		_, remaining, future := budget(0)
		request = &workflowservice.CreateScheduleRequest{Namespace: env.Namespace, ScheduleId: id, RequestId: uuid.NewString(), Schedule: &schedulepb.Schedule{
			Spec:     &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(period)}}},
			Policies: &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL},
			State:    &schedulepb.ScheduleState{LimitedActions: !unlimited, RemainingActions: remaining},
			Action:   &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{WorkflowId: id + "-target", WorkflowType: &commonpb.WorkflowType{Name: "once"}, TaskQueue: &taskqueuepb.TaskQueue{Name: id}, Input: input}}},
		}}
		created, err := c.CreateSchedule(ctx, request)
		if err != nil {
			return err
		}
		d, err := describe(ctx, env)
		if err != nil {
			return err
		}
		if !bytes.Equal(created.ConflictToken, []byte{1, 0, 0, 0, 0, 0, 0, 0}) || !bytes.Equal(d.ConflictToken, created.ConflictToken) || len(d.GetInfo().GetFutureActionTimes()) != future || !proto.Equal(d.GetSchedule().GetState(), request.Schedule.State) {
			return fmt.Errorf("before fire: %v", d)
		}
		fire = d.Info.CreateTime.AsTime().Truncate(period).Add(period)
		for j, at := range d.Info.FutureActionTimes {
			if !fire.Add(time.Duration(j) * period).Equal(at.AsTime()) {
				return fmt.Errorf("unexpected fire time %v", d)
			}
		}
		run, _, err = migrationRows(ctx, ns, id)
		if err != nil || run == "" {
			return fmt.Errorf("seed %s %v", run, err)
		}
		restartBefore = fire
		if total > 1 {
			restartBefore = fire.Add(period)
			if unlimited {
				restartBefore = fire.Add(3 * period)
			}
			return eventually(ctx, 30*time.Second, func() error { return recorded(ctx, 1) })
		}
		return nil
	}
	check := func(ctx context.Context, env *Env, fire time.Time, rid string) error {
		target := targetID(fire)
		if err := wantResult(ctx, env.Client.GetWorkflow(ctx, target, rid), id+":"+target); err != nil {
			return err
		}
		event, err := env.Client.GetWorkflowHistory(ctx, target, rid, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
		if err != nil {
			return err
		}
		start := event.GetWorkflowExecutionStartedEventAttributes()
		attrs := start.GetSearchAttributes().GetIndexedFields()
		var scheduledBy string
		var scheduledAt time.Time
		dc := converter.GetDefaultDataConverter()
		if start.GetIdentity() != "temporal-scheduler-"+env.Namespace+"-"+id || start.GetTaskQueue().GetName() != id || !proto.Equal(start.GetInput(), request.Schedule.Action.GetStartWorkflow().Input) || dc.FromPayload(attrs["TemporalScheduledById"], &scheduledBy) != nil || scheduledBy != id || dc.FromPayload(attrs["TemporalScheduledStartTime"], &scheduledAt) != nil || !scheduledAt.Equal(fire) {
			return fmt.Errorf("unexpected scheduled workflow history %v", start)
		}
		return nil
	}
	verify := func(ctx context.Context, env *Env) error {
		deleted, submitted := false, false
		cleanup := func(ctx context.Context) error {
			submitted = true
			fmt.Printf("peer-timing %d public-delete\n", time.Now().UnixNano())
			_, err := env.Client.WorkflowService().DeleteSchedule(ctx, &workflowservice.DeleteScheduleRequest{Namespace: env.Namespace, ScheduleId: id})
			deleted = err == nil
			fmt.Printf("peer-timing %d delete-result %v\n", time.Now().UnixNano(), err)
			return err
		}
		if unlimited {
			defer func() {
				if !deleted && !(submitted && os.Getenv("SCHEDULER_CLEANUP_OBSERVE") == "true") {
					stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					fmt.Printf("fallback cleanup %v\n", cleanup(stop))
				}
			}()
		}
		if request == nil || run == "" || !time.Now().Before(restartBefore) {
			return fmt.Errorf("replacement missed next boundary %v", restartBefore)
		}
		if overlap {
			if err := recorded(ctx, 1); err != nil {
				return err
			}
			fmt.Printf("scheduler allow_all leader=%s actions=1 remaining=1 token=2\n", runs[0])
			if err := eventually(ctx, 30*time.Second, func() error { return recorded(ctx, total) }); err != nil {
				return err
			}
			if runs[0] == runs[1] {
				return fmt.Errorf("duplicate ALLOW_ALL run %s", runs[0])
			}
			for index, rid := range runs {
				target := targetID(actionTime(index))
				desc, err := env.Client.DescribeWorkflowExecution(ctx, target, rid)
				if err != nil {
					return err
				}
				info := desc.GetWorkflowExecutionInfo()
				if info.GetExecution().GetRunId() != rid || info.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING || info.GetCloseTime() != nil {
					return fmt.Errorf("expected live ALLOW_ALL target %s: %v", target, info)
				}
			}
			fmt.Printf("scheduler allow_all concurrent=%v actions=2 remaining=0 token=3 skipped=0\n", runs)
		}
		w := worker.New(env.Client, id, worker.Options{})
		w.RegisterWorkflowWithOptions(bufferedWorkflow, workflow.RegisterOptions{Name: "once"})
		if err := w.Start(); err != nil {
			return err
		}
		defer w.Stop()
		replay := func() error {
			fmt.Printf("peer-timing %d public-create\n", time.Now().UnixNano())
			_, err := env.Client.WorkflowService().CreateSchedule(ctx, request)
			fmt.Printf("peer-timing %d public-result %v\n", time.Now().UnixNano(), err)
			return err
		}
		if total > 1 && !catchup && !overlap {
			if err := replay(); err != nil {
				return err
			}
		}
		if unlimited {
			if err := eventually(ctx, time.Until(restartBefore), func() error { return recorded(ctx, total-1) }); err != nil {
				return err
			}
			fmt.Printf("expired=%d recovered=%d before %s runs=%v\n", skipped, 2-skipped, restartBefore, runs[:total-1])
			// Verify the recovered state before replay can affect it. The separate
			// scheduler_restart scenario probes immediate first-attempt readiness.
			if catchup {
				if err := replay(); err != nil {
					return err
				}
			}
		}
		if err := eventually(ctx, 60*time.Second, func() error { return recorded(ctx, total) }); err != nil {
			return err
		}
		for j, rid := range runs {
			if err := check(ctx, env, actionTime(j), rid); err != nil {
				return err
			}
		}
		if total == 1 {
			if err := replay(); err != nil {
				return err
			}
		}
		// Observe the following boundary before asserting that the limit held.
		if wait := time.Until(fire.Add(time.Duration(total)*period + time.Second)); !unlimited && wait > 0 {
			time.Sleep(wait)
		}
		d, err := describe(ctx, env)
		if err != nil {
			return err
		}
		info := d.GetInfo()
		if info.GetMissedCatchupWindow() != int64(skipped) || (catchup && d.GetSchedule().GetPolicies().GetCatchupWindow().AsDuration() != 12*time.Second) {
			return fmt.Errorf("wrong catch-up state %v", d)
		}
		token, _, future := budget(total)
		if !bytes.Equal(d.ConflictToken, []byte{byte(token), 0, 0, 0, 0, 0, 0, 0}) || info.GetActionCount() != int64(total) || len(info.GetFutureActionTimes()) != future || len(info.GetRecentActions()) != total || len(info.GetRunningWorkflows()) != 0 || info.GetBufferSize() != 0 || d.GetSchedule().GetState().GetRemainingActions() != 0 || d.GetSchedule().GetState().GetPaused() || d.GetSchedule().GetState().GetLimitedActions() == unlimited {
			return fmt.Errorf("after replay %v", d)
		}
		slices.SortFunc(info.RecentActions, byTime)
		for j, a := range info.RecentActions {
			if a.GetStartWorkflowResult().GetRunId() != runs[j] {
				return fmt.Errorf("changed run %v", a)
			}
		}
		fmt.Printf("active schedule=%s runs=%v token=%d actions=%d remaining=0\n", run, runs, token, total)
		if unlimited {
			for j, at := range info.FutureActionTimes {
				if !at.AsTime().Equal(actionTime(total + j)) {
					return fmt.Errorf("wrong next action %v", at)
				}
			}
			if err := cleanup(ctx); err != nil {
				return err
			}
			time.Sleep(time.Until(actionTime(total).Add(2 * time.Second)))
			current, root, err := schedulerRoot(ctx, ns, id, true)
			if err != nil || current != run || !root.GetClosed() {
				return fmt.Errorf("cleanup %v %v", root, err)
			}
		}
		return recorded(ctx, total)
	}
	observe := func() { observeScheduler(ns, id, run, fire, period) }
	if unlimited && os.Getenv("SCHEDULER_DELETE_LOSS") == "true" {
		return []Scenario{{Name: "scheduler_delete_loss", Once: true, Run: func(ctx context.Context, env *Env) error {
			if err := create(ctx, env); err != nil {
				return err
			}
			return schedulerDeleteLoss(ctx, env.Namespace, ns, id, run, fire.Add(period), recorded)
		}}}
	}
	selected := []Scenario{{Name: name, Once: true, Run: create}, {Name: name + "_replay", Once: true, Run: verify, ObserveScheduler: observe}}
	// The traced run accounts for each call of the two scenarios above.
	if name == "scheduler_once" && os.Getenv("HISTORY_TRACE") != "true" {
		selected = append(selected, Scenario{Name: name + "_late", Once: true, Run: schedulerLate})
	}
	return selected
}

// schedulerLate buffers a start in time, but keeps Frontend down until the catch-up window has passed.
// Go's startWorkflowDeadline does not apply to a start that is ready, so it must run and not be missed.
func schedulerLate(ctx context.Context, env *Env) error {
	const period, window = 30 * time.Second, 10 * time.Second
	id := "late-" + uuid.NewString()
	c := env.Client.WorkflowService()
	n, err := c.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := n.NamespaceInfo.Id
	// Frontend must have stopped before the boundary.
	if wait := time.Until(time.Now().Truncate(period).Add(period)); wait < 25*time.Second {
		time.Sleep(wait + 100*time.Millisecond)
	}
	if _, err := c.CreateSchedule(ctx, &workflowservice.CreateScheduleRequest{Namespace: env.Namespace, ScheduleId: id, RequestId: uuid.NewString(), Schedule: &schedulepb.Schedule{
		Spec:     &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(period)}}},
		Policies: &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL, CatchupWindow: durationpb.New(window)},
		State:    &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: 1},
		Action:   &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{WorkflowId: id + "-target", WorkflowType: &commonpb.WorkflowType{Name: "late"}, TaskQueue: &taskqueuepb.TaskQueue{Name: id}}}},
	}}); err != nil {
		return err
	}
	_, s, err := schedulerRoot(ctx, ns, id, true)
	if err != nil || s == nil {
		return fmt.Errorf("created schedule %v %v", s, err)
	}
	fire := s.GetInfo().GetCreateTime().AsTime().Truncate(period).Add(period)
	if err := env.Cluster.StopService("frontend"); err != nil {
		return err
	}
	if !time.Now().Before(fire) {
		return fmt.Errorf("frontend stopped after the boundary %v", fire)
	}
	time.Sleep(time.Until(fire.Add(window + 2*time.Second)))
	_, s, err = schedulerRoot(ctx, ns, id, true)
	if err != nil {
		return err
	}
	_, invoker, _, err := schedulerCallbackRows(ctx, ns, id)
	if err != nil {
		return err
	}
	starts := invoker.GetBufferedStarts()
	if len(starts) != 1 || starts[0].GetAttempt() < 1 || starts[0].GetRunId() != "" || !starts[0].GetActualTime().AsTime().Equal(fire) ||
		s.GetSchedule().GetState().GetRemainingActions() != 0 || s.GetInfo().GetActionCount() != 0 || s.GetInfo().GetMissedCatchupWindow() != 0 {
		return fmt.Errorf("start is not pending after its window: %v %v", starts, s)
	}
	fmt.Printf("late start pending with attempt %d after its window\n", starts[0].GetAttempt())
	if err := env.Cluster.StartService(ctx, "frontend"); err != nil {
		return err
	}
	if err := eventually(ctx, 75*time.Second, func() error {
		_, s, err = schedulerRoot(ctx, ns, id, true)
		if err != nil {
			return err
		}
		if s.GetInfo().GetActionCount() != 1 || len(s.GetInfo().GetRecentActions()) != 1 {
			return fmt.Errorf("waiting for the late start %v", s)
		}
		return nil
	}); err != nil {
		return err
	}
	action := s.Info.RecentActions[0]
	late := action.GetActualTime().AsTime().Sub(fire)
	if s.Info.MissedCatchupWindow != 0 || !action.GetScheduleTime().AsTime().Equal(fire) || late <= window || action.GetStartWorkflowResult().GetRunId() == "" {
		return fmt.Errorf("wrong late start %v", s)
	}
	fmt.Printf("late start ran %s after %s with a window of %s\n", late, fire, window)
	return schedulerTargetCount(ctx, ns, id, 1)
}
