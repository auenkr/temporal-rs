package scenarios

import (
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
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func schedulerDueHandoff(name, from, to string) Scenario {
	return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
		return schedulerDue(ctx, env, from, to)
	}}
}

// schedulerDue keeps Frontend down until the actions of several boundaries wait, some of them for longer than
// their catch-up window, then replaces History. No action may be missed.
func schedulerDue(ctx context.Context, env *Env, from, to string) error {
	const period, window, waiting, actions = 10 * time.Second, 20 * time.Second, 4, 6
	if err := env.Cluster.SwapHistory(ctx, from); err != nil {
		return err
	}
	defer func() {
		// Either fails if the service is running. A scenario that failed must not stop the next one.
		ctx := context.WithoutCancel(ctx)
		_ = env.Cluster.StartService(ctx, "frontend")
		_ = env.Cluster.RecoverHistory(ctx, from)
	}()
	id := "due-" + uuid.NewString()
	ns, err := dueSchedule(ctx, env, id, period, window, actions)
	if err != nil {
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
	time.Sleep(time.Until(fire.Add((waiting-1)*period + 1500*time.Millisecond)))
	if err := env.Cluster.StopService("history"); err != nil {
		return err
	}
	stopped := time.Now()
	_, invoker, _, err := schedulerCallbackRows(ctx, ns, id)
	if err != nil {
		return err
	}
	_, s, err = schedulerRoot(ctx, ns, id, true)
	if err != nil {
		return err
	}
	starts := invoker.GetBufferedStarts()
	if len(starts) != waiting || s.GetSchedule().GetState().GetRemainingActions() != actions-waiting || s.GetInfo().GetActionCount() != 0 || s.GetInfo().GetMissedCatchupWindow() != 0 {
		return fmt.Errorf("%d starts are waiting, want %d: %v %v", len(starts), waiting, starts, s)
	}
	late := 0
	for n, start := range starts {
		at := fire.Add(time.Duration(n) * period)
		if !start.GetActualTime().AsTime().Equal(at) || start.GetRunId() != "" || start.GetAttempt() < 1 || n < waiting-1 && start.GetAttempt() < 4 {
			return fmt.Errorf("wrong start %d for %v: %v", n, at, start)
		}
		if stopped.Sub(at) > window {
			late++
		}
		fmt.Printf("due %s to %s start %d has attempt %d after %s\n", from, to, n+1, start.GetAttempt(), stopped.Sub(at))
	}
	if late < 2 {
		return fmt.Errorf("only %d starts are older than the window", late)
	}
	if err := env.Cluster.StartService(ctx, "frontend"); err != nil {
		return err
	}
	if err := env.Cluster.RecoverHistory(ctx, to); err != nil {
		return err
	}
	if err := eventually(ctx, time.Until(fire.Add(actions*period+30*time.Second)), func() error {
		_, s, err = schedulerRoot(ctx, ns, id, true)
		if err != nil {
			return err
		}
		if s.GetInfo().GetActionCount() != actions {
			return fmt.Errorf("waiting for %d starts %v", actions, s)
		}
		return nil
	}); err != nil {
		return err
	}
	if _, invoker, _, err = schedulerCallbackRows(ctx, ns, id); err != nil {
		return err
	}
	info := s.GetInfo()
	if len(invoker.GetBufferedStarts()) != 0 || len(info.GetRecentActions()) != actions || info.GetMissedCatchupWindow() != 0 || info.GetBufferDropped() != 0 || s.GetSchedule().GetState().GetRemainingActions() != 0 {
		return fmt.Errorf("wrong schedule after the outage %v %v", invoker, s)
	}
	started := map[time.Time]time.Time{}
	for _, action := range info.RecentActions {
		if action.GetStartWorkflowResult().GetRunId() == "" {
			return fmt.Errorf("action without a run %v", action)
		}
		started[action.GetScheduleTime().AsTime()] = action.GetActualTime().AsTime()
	}
	for n := range actions {
		at := fire.Add(time.Duration(n) * period)
		earliest := at
		if n < waiting && starts[n].GetBackoffTime() != nil {
			earliest = starts[n].GetBackoffTime().AsTime()
		}
		if started[at].Before(earliest) {
			return fmt.Errorf("action %d started at %v, not after %v: %v", n+1, started[at], earliest, s)
		}
		fmt.Printf("due %s to %s action %d started %s after its boundary\n", from, to, n+1, started[at].Sub(at))
	}
	return schedulerTargetCount(ctx, ns, id, actions)
}

// dueSchedule warms History up, creates the schedule early enough to stop Frontend before the next boundary, and
// returns the namespace ID. It has its own connection, as that of env can still be backing off after an outage.
func dueSchedule(ctx context.Context, env *Env, id string, period, window time.Duration, actions int64) (string, error) {
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return "", err
	}
	defer conn.Close()
	c := workflowservice.NewWorkflowServiceClient(conn)
	ns := ""
	if err := eventually(ctx, 5*time.Second, func() error {
		n, err := c.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		ns = n.GetNamespaceInfo().GetId()
		return err
	}); err != nil {
		return "", err
	}
	if err := retryWarm(ctx, env, ns); err != nil {
		return "", err
	}
	if wait := time.Until(time.Now().Truncate(period).Add(period)); wait < period-time.Second {
		time.Sleep(wait + 100*time.Millisecond)
	}
	_, err = c.CreateSchedule(ctx, &workflowservice.CreateScheduleRequest{Namespace: env.Namespace, ScheduleId: id, RequestId: id, Schedule: &schedulepb.Schedule{
		Spec:     &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(period)}}},
		Policies: &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL, CatchupWindow: durationpb.New(window)},
		State:    &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: actions},
		Action:   &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{WorkflowId: id + "-target", WorkflowType: &commonpb.WorkflowType{Name: "due"}, TaskQueue: &taskqueuepb.TaskQueue{Name: id}}}},
	}})
	return ns, err
}
