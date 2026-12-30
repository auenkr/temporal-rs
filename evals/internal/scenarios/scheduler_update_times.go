package scenarios

import (
	"context"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/workflowservice/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func SchedulerUpdateTimes(owner string) Scenario {
	return schedulerScenario(owner, "scheduler_update_times")
}

func SchedulerUpdateHandoff(owner string) Scenario {
	return schedulerScenario(owner, "scheduler_update_handoff")
}

func updatePendingState(ctx context.Context, client schedulerpb.SchedulerServiceClient, namespace, ns, id string, paused bool) (func(schedulerpb.SchedulerServiceClient) error, error) {
	run, before, err := schedulerRoot(ctx, ns, id, true)
	if err != nil {
		return nil, err
	}
	if before.GetSchedule().GetState() == nil {
		return nil, fmt.Errorf("missing pending schedule state")
	}
	replacement := proto.Clone(before.Schedule).(*schedulepb.Schedule)
	replacement.State.Paused = paused
	replacement.State.Notes = "updated while awaiting start acknowledgment"
	req := &schedulerpb.UpdateScheduleRequest{NamespaceId: ns, FrontendRequest: &workflowservice.UpdateScheduleRequest{
		Namespace: namespace, ScheduleId: id, RequestId: uuid.NewString(), Schedule: replacement,
		ConflictToken: binary.LittleEndian.AppendUint64(nil, uint64(before.ConflictToken)),
	}}
	if _, err := client.UpdateSchedule(ctx, req); err != nil {
		return nil, fmt.Errorf("update pending schedule: %w", err)
	}
	var updated *timestamppb.Timestamp
	replay := func(owner schedulerpb.SchedulerServiceClient) error {
		if _, err := owner.UpdateSchedule(ctx, req); err != nil {
			return fmt.Errorf("replay pending update: %w", err)
		}
		current, state, err := schedulerRoot(ctx, ns, id, true)
		if err != nil {
			return err
		}
		at := state.GetInfo().GetUpdateTime()
		if current != run || state.GetConflictToken() != before.ConflictToken+1 || !proto.Equal(state.GetSchedule(), replacement) || at == nil || (updated != nil && !proto.Equal(at, updated)) {
			return fmt.Errorf("pending update changed on replay: %v", state)
		}
		updated = at
		return nil
	}
	stale := proto.Clone(req).(*schedulerpb.UpdateScheduleRequest)
	stale.FrontendRequest.RequestId = uuid.NewString()
	if _, err := client.UpdateSchedule(ctx, stale); status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "mismatched conflict token" {
		return nil, fmt.Errorf("stale pending update: %v", err)
	}
	return replay, replay(client)
}

type updateHandoff struct {
	env      *Env
	from, to string
}

func checkScheduleUpdateTimes(ctx context.Context, c schedulerpb.SchedulerServiceClient, reserve *schedulerpb.CreateSentinelRequest, live *schedulerpb.CreateFromMigrationStateRequest, swap *updateHandoff) error {
	ns, id := reserve.NamespaceId, live.State.SchedulerState.ScheduleId
	replaceHistory := func(owner string) (*grpc.ClientConn, error) {
		if err := swap.env.Cluster.SwapHistory(ctx, owner); err != nil {
			return nil, err
		}
		conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		c = schedulerpb.NewSchedulerServiceClient(conn)
		return conn, nil
	}
	replacement := proto.Clone(live.State.SchedulerState.Schedule).(*schedulepb.Schedule)
	replacement.State.Notes = "replacement"
	replacement.Spec.Interval[0].Interval = durationpb.New(15 * time.Minute)
	// Stored as it is. Describe raises it to the configured minimum. The handoff runs with
	// config/scheduler-update.yaml, the other scenario with the defaults.
	minimum, unset := 10*time.Second, 365*24*time.Hour
	if swap != nil {
		minimum, unset = 11500*time.Millisecond, 2*time.Hour
	}
	window := replacement.Policies.CatchupWindow
	replacement.Policies.CatchupWindow = durationpb.New(9500 * time.Millisecond)
	u := &workflowservice.UpdateScheduleRequest{Namespace: reserve.Namespace, ScheduleId: id, RequestId: uuid.NewString(), Schedule: replacement, Memo: &commonpb.Memo{Fields: map[string]*commonpb.Payload{"test": {Data: []byte("saved")}}}}
	update := func() error {
		r, e := c.UpdateSchedule(ctx, &schedulerpb.UpdateScheduleRequest{NamespaceId: ns, FrontendRequest: u})
		if e == nil && r.GetFrontendResponse() == nil {
			return fmt.Errorf("missing update response")
		}
		return e
	}
	at := func(seconds int64) *timestamppb.Timestamp { return timestamppb.New(time.Unix(1704067200+seconds, 0)) }
	q := &workflowservice.ListScheduleMatchingTimesRequest{Namespace: reserve.Namespace, ScheduleId: id, StartTime: at(0), EndTime: at(3600)}
	list := func(count int, step int64) error {
		r, e := c.ListScheduleMatchingTimes(ctx, &schedulerpb.ListScheduleMatchingTimesRequest{NamespaceId: ns, FrontendRequest: q})
		if e != nil {
			return e
		}
		times := r.GetFrontendResponse().GetStartTime()
		if r.GetFrontendResponse() == nil || len(times) != count {
			return fmt.Errorf("got %d times want %d", len(times), count)
		}
		for i, t := range times {
			if !proto.Equal(t, at(int64(i+1)*step)) {
				return fmt.Errorf("time %d=%v", i, t)
			}
		}
		return nil
	}
	guard := func(key string, code codes.Code) error {
		u.ScheduleId, q.ScheduleId = key, key
		a, b := update(), list(0, 0)
		if status.Code(a) != code || status.Code(b) != code {
			return fmt.Errorf("guard %s update=%v list=%v", code, a, b)
		}
		return nil
	}
	if err := guard(id, codes.NotFound); err != nil {
		return err
	}
	if _, err := c.CreateSentinel(ctx, reserve); err != nil {
		return err
	}
	if err := guard(reserve.ScheduleId, codes.NotFound); err != nil {
		return err
	}
	u.ScheduleId, q.ScheduleId = id, id
	if _, err := c.CreateFromMigrationState(ctx, live); err != nil {
		return err
	}
	run, before, e := migrationRows(ctx, ns, id)
	if e != nil || before == nil || run == "" {
		return fmt.Errorf("seed %v %v", before, e)
	}
	if err := list(1, 3600); err != nil {
		return fmt.Errorf("original: %w", err)
	}
	q.EndTime = nil
	if e := list(0, 0); status.Code(e) != codes.InvalidArgument || status.Convert(e).Message() != "missing or invalid query" {
		return fmt.Errorf("missing end %v", e)
	}
	u.ConflictToken = binary.LittleEndian.AppendUint64(nil, uint64(before.ConflictToken))
	if e := update(); e != nil {
		return fmt.Errorf("replace: %w", e)
	}
	current, after, e := migrationRows(ctx, ns, id)
	if e != nil || current != run || after.GetConflictToken() != before.ConflictToken+1 || after.GetInfo().GetUpdateTime() == nil || !proto.Equal(after.GetSchedule(), replacement) {
		return fmt.Errorf("replace persisted %v %v", after, e)
	}
	if swap != nil {
		conn, err := replaceHistory(swap.to)
		if err != nil {
			return err
		}
		defer conn.Close()
		fmt.Printf("paused replay %s -> %s run=%s\n", swap.from, swap.to, run)
	}
	replacement.State.Notes = "must not apply"
	if e := update(); e != nil {
		return fmt.Errorf("replay: %w", e)
	}
	u.RequestId = uuid.NewString()
	if e := update(); status.Code(e) != codes.FailedPrecondition || status.Convert(e).Message() != "mismatched conflict token" {
		return fmt.Errorf("stale %v", e)
	}
	for _, pair := range [][2]int64{{3600, 4}, {3599, 3}, {0, 0}, {-1, 0}, {1001 * 900, 1000}} {
		q.EndTime = at(pair[0])
		if e := list(int(pair[1]), 900); e != nil {
			return fmt.Errorf("end %d: %w", pair[0], e)
		}
	}
	current, stable, e := migrationRows(ctx, ns, id)
	if e != nil || current != run || !proto.Equal(stable.GetSchedule(), after.Schedule) || stable.GetConflictToken() != after.ConflictToken || !proto.Equal(stable.GetInfo().GetUpdateTime(), after.Info.UpdateTime) {
		return fmt.Errorf("guard mutated schedule %v %v", stable, e)
	}
	d, e := c.DescribeSchedule(ctx, &schedulerpb.DescribeScheduleRequest{NamespaceId: ns, FrontendRequest: &workflowservice.DescribeScheduleRequest{Namespace: reserve.Namespace, ScheduleId: id}})
	if e != nil || string(d.GetFrontendResponse().GetMemo().GetFields()["test"].GetData()) != "saved" || d.GetFrontendResponse().GetSchedule().GetState().GetNotes() != "replacement" {
		return fmt.Errorf("describe %v %v", d, e)
	}
	if w := d.GetFrontendResponse().GetSchedule().GetPolicies().GetCatchupWindow(); !proto.Equal(w, durationpb.New(minimum)) {
		return fmt.Errorf("described catch-up window %v", w)
	}
	fmt.Printf("persisted catch-up window 9.5s described as %s run=%s\n", minimum, run)
	if e := schedulerTargetCount(ctx, ns, id, 0); e != nil {
		return e
	}
	// Reuse the rejected request ID without a token. A failed attempt must
	// neither consume the ID nor leave behind a partially applied update.
	period := 5 * time.Second
	if swap != nil {
		period = 10 * time.Second
	}
	u.ConflictToken = nil
	u.Memo = &commonpb.Memo{}
	replacement.State = &schedulepb.ScheduleState{LimitedActions: true, RemainingActions: 1}
	replacement.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
	replacement.Policies.CatchupWindow = window
	replacement.Spec.Interval[0].Interval = durationpb.New(period)
	if e := update(); e != nil {
		return fmt.Errorf("activate: %w", e)
	}
	deadline := time.Now().Add(30 * time.Second)
	var fire time.Time
	var consumed *schedulerpb.SchedulerState
	for {
		current, active, err := schedulerRoot(ctx, ns, id, true)
		if err != nil || current != run || active.GetInfo().GetUpdateTime() == nil {
			return fmt.Errorf("active root %v %v", active, err)
		}
		fire = active.Info.UpdateTime.AsTime().Truncate(period).Add(period)
		if active.Info.ActionCount == 1 {
			actions := active.Info.RecentActions
			if active.ConflictToken != after.ConflictToken+2 || active.Schedule.State.RemainingActions != 0 || len(actions) != 1 || !actions[0].GetScheduleTime().AsTime().Equal(fire) || actions[0].GetStartWorkflowResult().GetWorkflowId() != id+"-target-"+fire.Format(time.RFC3339) || actions[0].GetStartWorkflowResult().GetRunId() == "" {
				return fmt.Errorf("unexpected action %v", active)
			}
			consumed = active
			break
		}
		if active.Info.ActionCount != 0 || time.Now().After(deadline) {
			return fmt.Errorf("waiting for activation %v", active)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if swap != nil {
		conn, err := replaceHistory(swap.from)
		if err != nil {
			return err
		}
		defer conn.Close()
		fmt.Printf("consumed replay %s -> %s run=%s target=%s\n", swap.to, swap.from, run, consumed.Info.RecentActions[0].GetStartWorkflowResult().GetRunId())
	}
	if e := update(); e != nil {
		return fmt.Errorf("replay after fire: %w", e)
	}
	if swap != nil {
		q.EndTime = at(30)
		if err := list(3, 10); err != nil {
			return fmt.Errorf("matching after consumption: %w", err)
		}
		// Observe a full boundary even when membership convergence took longer
		// than the first interval following the start.
		next := time.Now().UTC().Truncate(period).Add(period + time.Second)
		time.Sleep(time.Until(next))
		current, final, err := schedulerRoot(ctx, ns, id, true)
		if err != nil || current != run || final.GetConflictToken() != consumed.ConflictToken || !proto.Equal(final.GetSchedule(), consumed.Schedule) || !proto.Equal(final.GetInfo().GetUpdateTime(), consumed.Info.UpdateTime) || final.GetInfo().GetActionCount() != 1 || len(final.Info.RecentActions) != 1 || !proto.Equal(final.Info.RecentActions[0], consumed.Info.RecentActions[0]) {
			return fmt.Errorf("consumed replay changed persisted state %v %v", final, err)
		}
		if err := schedulerTargetCount(ctx, ns, id, 1); err != nil {
			return err
		}
		fmt.Printf("handoff verified run=%s token=%d target-count=1 observed=%s\n", run, final.ConflictToken, next)
	}
	time.Sleep(time.Until(fire.Add(period + time.Second)))
	d, e = c.DescribeSchedule(ctx, &schedulerpb.DescribeScheduleRequest{NamespaceId: ns, FrontendRequest: &workflowservice.DescribeScheduleRequest{Namespace: reserve.Namespace, ScheduleId: id}})
	if e != nil || d.GetFrontendResponse().GetInfo().GetActionCount() != 1 || len(d.GetFrontendResponse().GetMemo().GetFields()) != 0 || d.GetFrontendResponse().GetSchedule().GetState().GetRemainingActions() != 0 {
		return fmt.Errorf("after next boundary %v %v", d, e)
	}
	if w := d.GetFrontendResponse().GetSchedule().GetPolicies().GetCatchupWindow(); !proto.Equal(w, durationpb.New(unset)) {
		return fmt.Errorf("described default catch-up window %v", w)
	}
	fmt.Printf("unset catch-up window described as %s run=%s\n", unset, run)
	u.RequestId = uuid.NewString()
	if _, e := c.DeleteSchedule(ctx, &schedulerpb.DeleteScheduleRequest{NamespaceId: ns, FrontendRequest: &workflowservice.DeleteScheduleRequest{Namespace: reserve.Namespace, ScheduleId: id}}); e != nil {
		return e
	}
	if e := guard(id, codes.FailedPrecondition); e != nil {
		return e
	}
	fmt.Printf("scheduler update run=%s token=%d->%d replay stale memo bounds cap sentinel closed checked\n", run, before.ConflictToken, after.ConflictToken)
	fmt.Printf("activation fire=%s replayed after consumption and observed next boundary\n", fire)
	return schedulerTargetCount(ctx, ns, id, 1)
}
