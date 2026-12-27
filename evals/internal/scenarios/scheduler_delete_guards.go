package scenarios

import (
	"context"
	"fmt"
	"sync"

	"go.temporal.io/api/workflowservice/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func SchedulerDeleteGuards(owner string) Scenario {
	return schedulerScenario(owner, "scheduler_delete_guards")
}

// Release both callers together. Keep the two outcomes associated with their requests.
func schedulerRace(a, b func() error) [2]error {
	var results [2]error
	var ready, done sync.WaitGroup
	start := make(chan struct{})
	for i, call := range []func() error{a, b} {
		ready.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			results[i] = call()
		}()
	}
	ready.Wait()
	close(start)
	done.Wait()
	return results
}

func checkDeleteGuards(ctx context.Context, c schedulerpb.SchedulerServiceClient, reserve *schedulerpb.CreateSentinelRequest, blocked, live *schedulerpb.CreateFromMigrationStateRequest) error {
	ns, sentinel := reserve.NamespaceId, reserve.ScheduleId
	remove := func(id string) error {
		_, err := c.DeleteSchedule(ctx, &schedulerpb.DeleteScheduleRequest{NamespaceId: ns, FrontendRequest: &workflowservice.DeleteScheduleRequest{Namespace: reserve.Namespace, ScheduleId: id}})
		return err
	}
	migrate := func(req *schedulerpb.CreateFromMigrationStateRequest) error {
		_, err := c.CreateFromMigrationState(ctx, req)
		return err
	}
	unchanged := func(id, run string, before *schedulerpb.SchedulerState) error {
		current, after, err := migrationRows(ctx, ns, id)
		if err != nil || current != run || !proto.Equal(before, after) {
			return fmt.Errorf("guard changed %s run=%s current=%s before=%v after=%v err=%v", id, run, current, before, after, err)
		}
		return schedulerTargetCount(ctx, ns, id, 0)
	}
	if _, err := c.CreateSentinel(ctx, reserve); err != nil {
		return err
	}
	seed, root, err := migrationRows(ctx, ns, sentinel)
	if err != nil || seed == "" || !root.GetSentinel() || root.GetClosed() {
		return fmt.Errorf("sentinel seed %v %v", root, err)
	}
	pair := schedulerRace(func() error { return remove(sentinel) }, func() error { return migrate(blocked) })
	fmt.Printf("sentinel run=%s delete=%v migration=%v\n", seed, pair[0], pair[1])
	if err := unchanged(sentinel, seed, root); err != nil {
		return err
	}
	if status.Code(pair[0]) != codes.NotFound || status.Convert(pair[0]).Message() != "scheduler not found for ID: "+sentinel || status.Code(pair[1]) != codes.Unavailable || status.Convert(pair[1]).Message() != "schedule is a sentinel; please retry after sentinel expires" {
		return fmt.Errorf("sentinel collision: %v", pair)
	}
	id := live.State.SchedulerState.ScheduleId
	other := proto.Clone(live).(*schedulerpb.CreateFromMigrationStateRequest)
	other.State.SchedulerState.Schedule.State.Notes = "other contender"
	requests := [2]*schedulerpb.CreateFromMigrationStateRequest{live, other}
	out := schedulerRace(func() error { return migrate(live) }, func() error { return migrate(other) })
	winner := 0
	if out[0] != nil {
		winner = 1
	}
	loser := out[1-winner]
	if out[winner] != nil || status.Code(loser) != codes.AlreadyExists || status.Convert(loser).Message() != fmt.Sprintf("schedule %q is already registered", id) {
		return fmt.Errorf("competing migration: %v", out)
	}
	run, state, err := migrationRows(ctx, ns, id)
	if err != nil || run == "" || state == nil || state.Closed || state.Sentinel || !state.Schedule.GetState().GetPaused() || state.Schedule.GetState().GetNotes() != requests[winner].State.SchedulerState.Schedule.State.Notes || state.GetInfo().GetActionCount() != 0 {
		return fmt.Errorf("migration winner=%d root=%v err=%v", winner, state, err)
	}
	if err := remove(id); err != nil {
		return err
	}
	closedRun, closed, err := migrationRows(ctx, ns, id)
	if err != nil || closedRun != run || !closed.GetClosed() || closed.GetInfo().GetActionCount() != 0 {
		return fmt.Errorf("migration close %v %v", closed, err)
	}
	replays := schedulerRace(func() error { return remove(id) }, func() error { return remove(id) })
	for _, replay := range replays {
		if status.Code(replay) != codes.FailedPrecondition || status.Convert(replay).Message() != "schedule closed" {
			return fmt.Errorf("closed migration replay: %v", replay)
		}
	}
	if err := unchanged(id, run, closed); err != nil {
		return err
	}
	fmt.Printf("migration winner=%d run=%s loser=%v replays=%v no targets\n", winner, run, loser, replays)
	return unchanged(sentinel, seed, root)
}
