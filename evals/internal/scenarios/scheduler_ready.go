package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// SchedulerReadyHandoff lets more starts become ready at once than one task sends, which is five.
// In the mixed ones the owner before the last has buffered a part of them. With Go alone it is the first owner.
func SchedulerReadyHandoff(owner string) []Scenario {
	scenario := func(name, from, middle, to string) Scenario {
		return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
			return schedulerReady(ctx, env, from, middle, to)
		}}
	}
	return []Scenario{
		scenario("scheduler_ready_return", owner, owner, cluster.Go),
		scenario("scheduler_ready_takeover", cluster.Go, cluster.Go, owner),
		scenario("scheduler_ready_mixed_return", cluster.Go, owner, cluster.Go),
		scenario("scheduler_ready_mixed_takeover", owner, cluster.Go, owner),
	}
}

// schedulerReady keeps Frontend down for several boundaries, and History after them until every backoff has
// ended. The last owner then finds all starts ready. Each action must run once.
func schedulerReady(ctx context.Context, env *Env, from, middle, to string) error {
	const period, window, waiting, actions = 5 * time.Second, 5 * time.Minute, 8, 10
	owners := fmt.Sprintf("%s, %s, %s", from, middle, to)
	if err := env.Cluster.SwapHistory(ctx, from); err != nil {
		return err
	}
	defer func() {
		// Either fails if the service is running. A scenario that failed must not stop the next one.
		ctx := context.WithoutCancel(ctx)
		_ = env.Cluster.StartService(ctx, "frontend")
		_ = env.Cluster.RecoverHistory(ctx, from)
	}()
	id := "ready-" + uuid.NewString()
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
	if middle != from {
		time.Sleep(time.Until(fire.Add(waiting/2*period - period + 1500*time.Millisecond)))
		if err := env.Cluster.StopService("history"); err != nil {
			return err
		}
		_, invoker, _, err := schedulerCallbackRows(ctx, ns, id)
		if err != nil {
			return err
		}
		fmt.Printf("ready %s: the first owner leaves %d starts\n", owners, len(invoker.GetBufferedStarts()))
		if err := env.Cluster.StartHistoryAlone(ctx, middle); err != nil {
			return err
		}
	}
	time.Sleep(time.Until(fire.Add((waiting-1)*period + 1500*time.Millisecond)))
	if err := env.Cluster.StopService("history"); err != nil {
		return err
	}
	_, invoker, _, err := schedulerCallbackRows(ctx, ns, id)
	if err != nil {
		return err
	}
	if _, s, err = schedulerRoot(ctx, ns, id, true); err != nil {
		return err
	}
	// Frontend can still have taken the first action while it stopped.
	starts := invoker.GetBufferedStarts()
	first := int(s.GetInfo().GetActionCount())
	if len(starts) <= 5 || first+len(starts) != waiting || s.GetSchedule().GetState().GetRemainingActions() != actions-waiting || s.GetInfo().GetMissedCatchupWindow() != 0 {
		return fmt.Errorf("%d starts are waiting: %v %v", len(starts), starts, s)
	}
	ready := time.Now()
	for n, start := range starts {
		at := fire.Add(time.Duration(first+n) * period)
		if !start.GetActualTime().AsTime().Equal(at) || start.GetRunId() != "" || start.GetAttempt() < 1 {
			return fmt.Errorf("wrong start %d for %v: %v", n, at, start)
		}
		if end := start.GetBackoffTime(); end != nil && end.AsTime().After(ready) {
			ready = end.AsTime()
		}
		fmt.Printf("ready %s: start %d has attempt %d\n", owners, n+1, start.GetAttempt())
	}
	if err := env.Cluster.StartService(ctx, "frontend"); err != nil {
		return err
	}
	time.Sleep(time.Until(ready.Add(100 * time.Millisecond)))
	launched := time.Now()
	fmt.Printf("ready %s: %d starts are ready before the last owner\n", owners, len(starts))
	if err := env.Cluster.RecoverHistory(ctx, to); err != nil {
		return err
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		if _, s, err = schedulerRoot(ctx, ns, id, true); err != nil {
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
	runs := map[string]bool{}
	for _, action := range info.RecentActions {
		runs[action.GetStartWorkflowResult().GetRunId()] = true
		started[action.GetScheduleTime().AsTime()] = action.GetActualTime().AsTime()
	}
	if len(runs) != actions || runs[""] {
		return fmt.Errorf("wrong runs %v", info.RecentActions)
	}
	for n := range actions {
		at, ok := started[fire.Add(time.Duration(n)*period)]
		if !ok || n >= first && at.Before(launched) {
			return fmt.Errorf("action %d started at %v, last owner launched at %v: %v", n+1, at, launched, s)
		}
		fmt.Printf("ready %s: action %d started %s after the launch\n", owners, n+1, at.Sub(launched))
	}
	return schedulerTargetCount(ctx, ns, id, actions)
}
