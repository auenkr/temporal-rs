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
// The baseline runs the same scenarios with Go on both sides.
func SchedulerRetryHandoff(owner string) []Scenario {
	scenario := func(name, from, to string, limit bool) Scenario {
		return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
			return schedulerRetry(ctx, env, from, to, limit)
		}}
	}
	// The cluster stops after the last one. Those with a limit have only just restarted Frontend by then.
	return []Scenario{
		scenario("scheduler_retry_limit_return", owner, cluster.Go, true),
		scenario("scheduler_retry_limit_takeover", cluster.Go, owner, true),
		schedulerDueHandoff("scheduler_retry_due_return", owner, cluster.Go),
		schedulerDueHandoff("scheduler_retry_due_takeover", cluster.Go, owner),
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
	if err := env.Cluster.SwapHistory(ctx, from); err != nil {
		return err
	}
	defer func() {
		// Either fails if the service is running. A scenario that failed must not stop the next one.
		ctx := context.WithoutCancel(ctx)
		_ = env.Cluster.StartService(ctx, "frontend")
		_ = env.Cluster.RecoverHistory(ctx, from)
	}()
	id := "retry-" + uuid.NewString()
	ns, err := retryNamespaceID(ctx, env.Namespace)
	if err != nil {
		return fmt.Errorf("retry %s to %s limit=%t: describe namespace %q during setup: %w", from, to, limit, env.Namespace, err)
	}
	if err := retryWarm(ctx, env, ns); err != nil {
		return err
	}
	// Frontend must have stopped before the boundary.
	if wait := time.Until(time.Now().Truncate(period).Add(period)); wait < lead {
		time.Sleep(wait + 100*time.Millisecond)
	}
	if err := retrySchedule(ctx, env, id, period, actions); err != nil {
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
		_, s, err = schedulerRoot(ctx, ns, id, true)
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

// The previous case may have just restarted Frontend. Its SDK connection
// can still be backing off. Bound readiness to this setup read alone.
func retryNamespaceID(ctx context.Context, namespace string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return "", err
	}
	defer conn.Close()
	client := workflowservice.NewWorkflowServiceClient(conn)
	resp, err := client.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: namespace}, grpc.WaitForReady(true))
	if err != nil {
		return "", err
	}
	id := resp.GetNamespaceInfo().GetId()
	if id == "" {
		return "", fmt.Errorf("Frontend returned an empty namespace ID")
	}
	return id, nil
}

// retryWarm lets History start one workflow. Without a connection from before, a call of Go to a stopped
// Frontend waits for an address and does not fail, so that no attempt is counted.
// Rust creates no schedule with a shorter interval.
func retryWarm(ctx context.Context, env *Env, ns string) error {
	id := "warm-" + uuid.NewString()
	if err := retrySchedule(ctx, env, id, 5*time.Second, 1); err != nil {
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
func retrySchedule(ctx context.Context, env *Env, id string, period time.Duration, actions int64) error {
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	c := workflowservice.NewWorkflowServiceClient(conn)
	return eventually(ctx, 5*time.Second, func() error {
		_, err := c.CreateSchedule(ctx, &workflowservice.CreateScheduleRequest{Namespace: env.Namespace, ScheduleId: id, RequestId: id, Schedule: &schedulepb.Schedule{
			Spec:     &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(period)}}},
			Policies: &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL},
			State:    &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: actions},
			Action:   &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{WorkflowId: id + "-target", WorkflowType: &commonpb.WorkflowType{Name: "retry"}, TaskQueue: &taskqueuepb.TaskQueue{Name: id}}}},
		}})
		return err
	})
}
