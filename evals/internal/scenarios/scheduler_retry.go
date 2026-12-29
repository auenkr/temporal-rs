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
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// The longest delay in config/scheduler-update.yaml, and the attempt that Go drops without a call.
const (
	retryMaximum = 20 * time.Second
	retryDropped = 11
)

// SchedulerRetryHandoff moves a start that is waiting for its next attempt between Go and the given History.
// The baseline runs the same four with Go on both sides.
func SchedulerRetryHandoff(owner string) []Scenario {
	scenario := func(name, from, to string, limit bool) Scenario {
		return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
			return schedulerRetry(ctx, env, from, to, limit)
		}}
	}
	due := func(name, from, to string) Scenario {
		return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
			return schedulerDue(ctx, env, from, to)
		}}
	}
	// The cluster stops after the last one. Those with a limit have only just restarted Frontend by then.
	return []Scenario{
		scenario("scheduler_retry_limit_return", owner, cluster.Go, true),
		scenario("scheduler_retry_limit_takeover", cluster.Go, owner, true),
		due("scheduler_retry_due_return", owner, cluster.Go),
		due("scheduler_retry_due_takeover", cluster.Go, owner),
		scenario("scheduler_retry_return", owner, cluster.Go, false),
		scenario("scheduler_retry_takeover", cluster.Go, owner, false),
	}
}

// schedulerRetry keeps Frontend down until attempt 7 is waiting, then replaces History.
// With limit, Frontend goes down again before that attempt is due, and stays down until the start is dropped.
func schedulerRetry(ctx context.Context, env *Env, from, to string, limit bool) error {
	// The second action checks that the schedule goes on after the retried start.
	period, lead, actions := time.Minute, 15*time.Second, int64(2)
	if limit {
		period, lead, actions = 15*time.Second, 12*time.Second, 1
	}
	defer retryCleanup(ctx, env, from)
	ns, id, fire, err := retryOutage(ctx, env, from, period, lead, 0, actions)
	if err != nil {
		return err
	}

	// Each new attempt must be later than the one before it by Go's delay.
	var last *schedulespb.BufferedStart
	pending := func() ([]*schedulespb.BufferedStart, error) {
		_, invoker, _, err := schedulerCallbackRows(ctx, ns, id)
		if err != nil {
			return nil, err
		}
		starts := invoker.GetBufferedStarts()
		if len(starts) > 1 {
			return nil, fmt.Errorf("more than one start %v", starts)
		}
		if len(starts) == 1 && starts[0].GetAttempt() > last.GetAttempt() {
			next := starts[0]
			if last.GetBackoffTime() != nil && next.GetAttempt() == last.GetAttempt()+1 {
				delay := min(retryMaximum, time.Second<<(last.GetAttempt()-1))
				if gap := next.GetBackoffTime().AsTime().Sub(last.GetBackoffTime().AsTime()); gap < delay*8/10 {
					return nil, fmt.Errorf("attempt %d is only %s after the one before it", next.GetAttempt(), gap)
				}
			}
			if last != nil && next.GetRequestId() != last.GetRequestId() {
				return nil, fmt.Errorf("request changed from %v to %v", last, next)
			}
			last = next
			if next.GetBackoffTime() != nil {
				fmt.Printf("retry %s to %s attempt %d due %s after the boundary\n", from, to, next.GetAttempt(), next.GetBackoffTime().AsTime().Sub(fire))
			}
		}
		return starts, nil
	}
	if err := eventually(ctx, time.Until(fire.Add(50*time.Second)), func() error {
		if _, err := pending(); err != nil {
			return err
		}
		if last.GetAttempt() < 7 {
			return fmt.Errorf("waiting for attempt 7: %v", last)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := env.Cluster.StopService("history"); err != nil {
		return err
	}
	// Attempt 7 has not been made, so what is stored now is what the next History finds.
	if _, err := pending(); err != nil {
		return err
	}
	handed := last
	due := handed.GetBackoffTime().AsTime()
	if handed.GetAttempt() != 7 || handed.GetRunId() != "" || !handed.GetActualTime().AsTime().Equal(fire) {
		return fmt.Errorf("wrong start to hand over %v", handed)
	}
	if err := env.Cluster.StartService(ctx, "frontend"); err != nil {
		return err
	}
	if err := env.Cluster.RecoverHistory(ctx, to); err != nil {
		return err
	}
	if limit {
		if err := retryWarm(ctx, env, ns); err != nil {
			return err
		}
		if err := env.Cluster.StopService("frontend"); err != nil {
			return err
		}
	}
	starts, err := pending()
	if err != nil {
		return err
	}
	if left := time.Until(due); left <= 0 {
		return fmt.Errorf("the new History was ready %s after attempt 7 was due", -left)
	}
	if len(starts) != 1 || !proto.Equal(starts[0], handed) {
		return fmt.Errorf("start changed before it was due: %v, was %v", starts, handed)
	}
	fmt.Printf("retry %s to %s ready %s before attempt 7 is due\n", from, to, time.Until(due))

	if limit {
		if err := eventually(ctx, 110*time.Second, func() error {
			starts, err := pending()
			if err != nil {
				return err
			}
			if len(starts) != 0 {
				return fmt.Errorf("waiting for the start to be dropped: %v", starts)
			}
			return nil
		}); err != nil {
			return err
		}
		if last.GetAttempt() != retryDropped || time.Now().Before(last.GetBackoffTime().AsTime()) {
			return fmt.Errorf("dropped too early at %v", last)
		}
		if err := env.Cluster.StartService(ctx, "frontend"); err != nil {
			return err
		}
		time.Sleep(2 * time.Second)
		if starts, err := pending(); err != nil || len(starts) != 0 {
			return fmt.Errorf("start came back: %v %v", starts, err)
		}
		_, s, err := schedulerRoot(ctx, ns, id, true)
		if err != nil {
			return err
		}
		if s.GetInfo().GetActionCount() != 0 || s.GetInfo().GetMissedCatchupWindow() != 0 || len(s.GetInfo().GetRecentActions()) != 0 || s.GetSchedule().GetState().GetRemainingActions() != 0 {
			return fmt.Errorf("wrong schedule after the drop %v", s)
		}
		fmt.Printf("retry %s to %s dropped the start at attempt %d\n", from, to, last.GetAttempt())
		return schedulerTargetCount(ctx, ns, id, 0)
	}

	if err := eventually(ctx, time.Until(fire.Add(period+20*time.Second)), func() error {
		_, s, err := schedulerRoot(ctx, ns, id, true)
		if err != nil {
			return err
		}
		if s.GetInfo().GetActionCount() != actions || len(s.GetInfo().GetRecentActions()) != int(actions) {
			return fmt.Errorf("waiting for both starts %v", s)
		}
		return nil
	}); err != nil {
		return err
	}
	_, s, err := schedulerRoot(ctx, ns, id, true)
	if err != nil {
		return err
	}
	for n, action := range s.Info.RecentActions {
		earliest := due
		if n > 0 {
			earliest = fire.Add(period)
		}
		late := action.GetActualTime().AsTime().Sub(earliest)
		if !action.GetScheduleTime().AsTime().Equal(fire.Add(time.Duration(n)*period)) || late < 0 || action.GetStartWorkflowResult().GetRunId() == "" {
			return fmt.Errorf("wrong action %d, %s after it was due: %v", n, late, s)
		}
		fmt.Printf("retry %s to %s action %d started %s after it was due\n", from, to, n+1, late)
	}
	if s.Info.MissedCatchupWindow != 0 || s.GetSchedule().GetState().GetRemainingActions() != 0 {
		return fmt.Errorf("wrong schedule after the retry %v", s)
	}
	return schedulerTargetCount(ctx, ns, id, int(actions))
}

// schedulerDue keeps Frontend down until the actions of several boundaries wait, some of them for longer than
// their catch-up window, then replaces History. No action may be missed.
func schedulerDue(ctx context.Context, env *Env, from, to string) error {
	const period, window, waiting, actions = 10 * time.Second, 20 * time.Second, 4, 6
	defer retryCleanup(ctx, env, from)
	ns, id, fire, err := retryOutage(ctx, env, from, period, 9*time.Second, window, actions)
	if err != nil {
		return err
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
	_, s, err := schedulerRoot(ctx, ns, id, true)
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

// retryOutage creates a schedule on History and stops Frontend before the first boundary, which it returns.
func retryOutage(ctx context.Context, env *Env, from string, period, lead, window time.Duration, actions int64) (string, string, time.Time, error) {
	var fire time.Time
	id := "retry-" + uuid.NewString()
	if err := env.Cluster.SwapHistory(ctx, from); err != nil {
		return "", id, fire, err
	}
	n, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return "", id, fire, err
	}
	ns := n.NamespaceInfo.Id
	if err := retryWarm(ctx, env, ns); err != nil {
		return ns, id, fire, err
	}
	// Frontend must have stopped before the boundary.
	if wait := time.Until(time.Now().Truncate(period).Add(period)); wait < lead {
		time.Sleep(wait + 100*time.Millisecond)
	}
	if err := retrySchedule(ctx, env, id, period, window, actions); err != nil {
		return ns, id, fire, err
	}
	_, s, err := schedulerRoot(ctx, ns, id, true)
	if err != nil || s == nil {
		return ns, id, fire, fmt.Errorf("created schedule %v %v", s, err)
	}
	fire = s.GetInfo().GetCreateTime().AsTime().Truncate(period).Add(period)
	if err := env.Cluster.StopService("frontend"); err != nil {
		return ns, id, fire, err
	}
	if !time.Now().Before(fire) {
		return ns, id, fire, fmt.Errorf("frontend stopped after the boundary %v", fire)
	}
	return ns, id, fire, nil
}

// retryCleanup leaves both services running. A scenario that failed must not stop the next one.
func retryCleanup(ctx context.Context, env *Env, history string) {
	// Either fails if the service is running.
	ctx = context.WithoutCancel(ctx)
	_ = env.Cluster.StartService(ctx, "frontend")
	_ = env.Cluster.RecoverHistory(ctx, history)
}

// retryWarm lets History start one workflow. Without a connection from before, a call of Go to a stopped
// Frontend waits for an address and does not fail, so that no attempt is counted.
// Rust creates no schedule with a shorter interval.
func retryWarm(ctx context.Context, env *Env, ns string) error {
	id := "warm-" + uuid.NewString()
	if err := retrySchedule(ctx, env, id, 5*time.Second, 0, 1); err != nil {
		return err
	}
	return eventually(ctx, 15*time.Second, func() error {
		_, s, err := schedulerRoot(ctx, ns, id, true)
		if err != nil {
			return err
		}
		if s.GetInfo().GetActionCount() != 1 {
			return fmt.Errorf("waiting for the first start %v", s)
		}
		return nil
	})
}

// retrySchedule has its own connection. That of env can still be backing off after Frontend was down.
func retrySchedule(ctx context.Context, env *Env, id string, period, window time.Duration, actions int64) error {
	policies := &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL}
	if window > 0 {
		policies.CatchupWindow = durationpb.New(window)
	}
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	c := workflowservice.NewWorkflowServiceClient(conn)
	return eventually(ctx, 5*time.Second, func() error {
		_, err := c.CreateSchedule(ctx, &workflowservice.CreateScheduleRequest{Namespace: env.Namespace, ScheduleId: id, RequestId: id, Schedule: &schedulepb.Schedule{
			Spec:     &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(period)}}},
			Policies: policies,
			State:    &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: actions},
			Action:   &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{WorkflowId: id + "-target", WorkflowType: &commonpb.WorkflowType{Name: "retry"}, TaskQueue: &taskqueuepb.TaskQueue{Name: id}}}},
		}})
		return err
	})
}
