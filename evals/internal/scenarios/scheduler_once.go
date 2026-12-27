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

// A private queue and one allowed action bound the number of disposable starts.
func SchedulerOnce() []Scenario {
	id := "once-" + uuid.NewString()
	var ns, run, target string
	var request *workflowservice.CreateScheduleRequest
	var fire time.Time
	describe := func(ctx context.Context, env *Env) (*workflowservice.DescribeScheduleResponse, error) {
		return env.Client.WorkflowService().DescribeSchedule(ctx, &workflowservice.DescribeScheduleRequest{Namespace: env.Namespace, ScheduleId: id})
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
		const period = 15 * time.Second
		// Leave at least ten seconds before the first UTC boundary for the restart.
		if wait := time.Until(time.Now().Truncate(period).Add(period)); wait < 10*time.Second {
			time.Sleep(wait + 100*time.Millisecond)
		}
		request = &workflowservice.CreateScheduleRequest{Namespace: env.Namespace, ScheduleId: id, RequestId: uuid.NewString(), Schedule: &schedulepb.Schedule{
			Spec:     &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(period)}}},
			Policies: &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL},
			State:    &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: 1},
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
		if !bytes.Equal(created.ConflictToken, []byte{1, 0, 0, 0, 0, 0, 0, 0}) || !bytes.Equal(d.ConflictToken, created.ConflictToken) || len(d.GetInfo().GetFutureActionTimes()) != 1 || !proto.Equal(d.GetSchedule().GetState(), request.Schedule.State) {
			return fmt.Errorf("before fire: %v", d)
		}
		fire = d.Info.CreateTime.AsTime().Truncate(period).Add(period)
		if !fire.Equal(d.Info.FutureActionTimes[0].AsTime()) {
			return fmt.Errorf("unexpected fire time %v", d)
		}
		target = id + "-target-" + fire.UTC().Format(time.RFC3339)
		run, _, err = migrationRows(ctx, ns, id)
		if err != nil || run == "" {
			return fmt.Errorf("seed %s %v", run, err)
		}
		return nil
	}
	verify := func(ctx context.Context, env *Env) error {
		if request == nil || run == "" || !time.Now().Before(fire) {
			return fmt.Errorf("replacement missed first boundary %v", fire)
		}
		w := worker.New(env.Client, id, worker.Options{})
		w.RegisterWorkflowWithOptions(bufferedWorkflow, workflow.RegisterOptions{Name: "once"})
		if err := w.Start(); err != nil {
			return err
		}
		defer w.Stop()
		var rid string
		if err := eventually(ctx, 45*time.Second, func() error {
			scheduleRun, s, err := schedulerRoot(ctx, ns, id, true)
			if err != nil {
				return err
			}
			if scheduleRun != run || s.GetConflictToken() != 2 || s.GetSchedule().GetState().GetPaused() || s.GetSchedule().GetState().GetRemainingActions() != 0 || s.GetInfo().GetActionCount() != 1 || len(s.GetInfo().GetRecentActions()) != 1 {
				return fmt.Errorf("waiting for recorded action %s %v", scheduleRun, s)
			}
			a := s.Info.RecentActions[0]
			rid = a.GetStartWorkflowResult().GetRunId()
			if rid == "" || a.GetStartWorkflowResult().GetWorkflowId() != target || !a.GetScheduleTime().AsTime().Equal(fire) {
				return fmt.Errorf("wrong action %v", a)
			}
			return singleSchedulerTarget(ctx, ns, id)
		}); err != nil {
			return err
		}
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
		if _, err := env.Client.WorkflowService().CreateSchedule(ctx, request); err != nil {
			return err
		}
		// Observe the following boundary before asserting that the limit held.
		if wait := time.Until(fire.Add(16 * time.Second)); wait > 0 {
			time.Sleep(wait)
		}
		d, err := describe(ctx, env)
		if err != nil {
			return err
		}
		info := d.GetInfo()
		if !bytes.Equal(d.ConflictToken, []byte{2, 0, 0, 0, 0, 0, 0, 0}) || info.GetActionCount() != 1 || len(info.GetFutureActionTimes()) != 0 || len(info.GetRecentActions()) != 1 || info.RecentActions[0].GetStartWorkflowResult().GetRunId() != rid || len(info.GetRunningWorkflows()) != 0 || info.GetBufferSize() != 0 || d.GetSchedule().GetState().GetRemainingActions() != 0 || d.GetSchedule().GetState().GetPaused() {
			return fmt.Errorf("after replay %v", d)
		}
		fmt.Printf("single active schedule=%s target=%s run=%s token=2 actions=1 remaining=0\n", run, target, rid)
		return singleSchedulerTarget(ctx, ns, id)
	}
	return []Scenario{{Name: "scheduler_once", Once: true, Run: create}, {Name: "scheduler_once_replay", Once: true, Run: verify}}
}
