package scenarios

import (
	"bytes"
	"context"
	"fmt"
	"time"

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

// Use a private queue and a finite action budget for disposable targets.
func SchedulerOnce(name string) []Scenario {
	const period = 15 * time.Second
	total := 1
	if name == "scheduler_recurring" {
		total = 3
	}
	id := "once-" + uuid.NewString()
	var ns, run string
	runs := make([]string, total)
	var request *workflowservice.CreateScheduleRequest
	var fire, restartBefore time.Time
	describe := func(ctx context.Context, env *Env) (*workflowservice.DescribeScheduleResponse, error) {
		return env.Client.WorkflowService().DescribeSchedule(ctx, &workflowservice.DescribeScheduleRequest{Namespace: env.Namespace, ScheduleId: id})
	}
	targetID := func(at time.Time) string { return id + "-target-" + at.UTC().Format(time.RFC3339) }
	recorded := func(ctx context.Context, count int) error {
		scheduleRun, s, err := schedulerRoot(ctx, ns, id, true)
		if err != nil {
			return err
		}
		if scheduleRun != run || s.GetConflictToken() != int64(count+1) || s.GetSchedule().GetState().GetPaused() || s.GetSchedule().GetState().GetRemainingActions() != int64(total-count) || s.GetInfo().GetActionCount() != int64(count) || len(s.GetInfo().GetRecentActions()) != count {
			return fmt.Errorf("waiting for %d recorded actions %s %v", count, scheduleRun, s)
		}
		for j, a := range s.Info.RecentActions {
			at := fire.Add(time.Duration(j) * period)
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
		request = &workflowservice.CreateScheduleRequest{Namespace: env.Namespace, ScheduleId: id, RequestId: uuid.NewString(), Schedule: &schedulepb.Schedule{
			Spec:     &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(period)}}},
			Policies: &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL},
			State:    &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: int64(total)},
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
		if !bytes.Equal(created.ConflictToken, []byte{1, 0, 0, 0, 0, 0, 0, 0}) || !bytes.Equal(d.ConflictToken, created.ConflictToken) || len(d.GetInfo().GetFutureActionTimes()) != total || !proto.Equal(d.GetSchedule().GetState(), request.Schedule.State) {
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
		if request == nil || run == "" || !time.Now().Before(restartBefore) {
			return fmt.Errorf("replacement missed next boundary %v", restartBefore)
		}
		w := worker.New(env.Client, id, worker.Options{})
		w.RegisterWorkflowWithOptions(bufferedWorkflow, workflow.RegisterOptions{Name: "once"})
		if err := w.Start(); err != nil {
			return err
		}
		defer w.Stop()
		replay := func() error {
			_, err := env.Client.WorkflowService().CreateSchedule(ctx, request)
			return err
		}
		if total > 1 {
			if err := replay(); err != nil {
				return err
			}
		}
		if err := eventually(ctx, 60*time.Second, func() error { return recorded(ctx, total) }); err != nil {
			return err
		}
		for j, rid := range runs {
			if err := check(ctx, env, fire.Add(time.Duration(j)*period), rid); err != nil {
				return err
			}
		}
		if total == 1 {
			if err := replay(); err != nil {
				return err
			}
		}
		// Observe the following boundary before asserting that the limit held.
		if wait := time.Until(fire.Add(time.Duration(total)*period + time.Second)); wait > 0 {
			time.Sleep(wait)
		}
		d, err := describe(ctx, env)
		if err != nil {
			return err
		}
		info := d.GetInfo()
		if !bytes.Equal(d.ConflictToken, []byte{byte(total + 1), 0, 0, 0, 0, 0, 0, 0}) || info.GetActionCount() != int64(total) || len(info.GetFutureActionTimes()) != 0 || len(info.GetRecentActions()) != total || len(info.GetRunningWorkflows()) != 0 || info.GetBufferSize() != 0 || d.GetSchedule().GetState().GetRemainingActions() != 0 || d.GetSchedule().GetState().GetPaused() {
			return fmt.Errorf("after replay %v", d)
		}
		for j, a := range info.RecentActions {
			if a.GetStartWorkflowResult().GetRunId() != runs[j] {
				return fmt.Errorf("changed run %v", a)
			}
		}
		fmt.Printf("active schedule=%s runs=%v token=%d actions=%d remaining=0\n", run, runs, total+1, total)
		return recorded(ctx, total)
	}
	return []Scenario{{Name: name, Once: true, Run: create}, {Name: name + "_replay", Once: true, Run: verify}}
}
