package scenarios

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/google/uuid"
	activity "go.temporal.io/api/activity/v1"
	common "go.temporal.io/api/common/v1"
	e "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	schedule "go.temporal.io/api/schedule/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	workflow "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	schedules "go.temporal.io/server/api/schedule/v1"
	a "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	fc "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	op "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	s "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/chasm/lib/scheduler/migration"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type methodProbe struct {
	env        *Env
	owner, ns  string
	conn       *grpc.ClientConn
	trace      *json.Encoder
	phase      string
	recoveries []func(context.Context) error
}

func CHASMMethods(owner string) Scenario {
	return Scenario{Name: "chasm_methods", Once: true, Run: func(ctx context.Context, env *Env) error {
		db := os.Getenv("DBNAME")
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || db != map[string]string{"go": "temporal_baseline", "rust": "temporal_rust_history"}[owner] {
			return fmt.Errorf("requires isolated Actions owner")
		}
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		file, err := os.Create(filepath.Join(os.Getenv("RESULTS"), owner+".jsonl"))
		if err != nil {
			return err
		}
		defer file.Close()
		p := &methodProbe{env: env, owner: owner, ns: ns.NamespaceInfo.Id, trace: json.NewEncoder(file), phase: "initial"}
		if err := p.open(ctx); err != nil {
			return err
		}
		var failures []error
		for _, probe := range []struct {
			name string
			run  func(context.Context) error
		}{{"activity", p.activities}, {"limiter", p.limiter}, {"schedules", p.schedules}, {"migration", p.migration}, {"nexus", p.nexus}} {
			if err := probe.run(ctx); err != nil {
				fmt.Printf("FAILED %s: %v\n", probe.name, err)
				failures = append(failures, fmt.Errorf("%s: %w", probe.name, err))
			} else {
				fmt.Println("CHECKED", probe.name)
			}
		}
		p.conn.Close()
		old := env.Cluster.PIDs()["history"]
		if err := env.Cluster.SwapHistory(ctx, owner); err != nil {
			return err
		}
		if old == env.Cluster.PIDs()["history"] {
			return fmt.Errorf("history pid unchanged")
		}
		p.phase = "recovered"
		if err := p.open(ctx); err != nil {
			return err
		}
		defer p.conn.Close()
		for _, check := range p.recoveries {
			if err := check(ctx); err != nil {
				failures = append(failures, fmt.Errorf("recovery: %w", err))
			}
		}
		fmt.Printf("recovered %d checks owner %s\n", len(p.recoveries), owner)
		return errors.Join(errors.Join(failures...), p.crossOwners(ctx))
	}}
}

func (p *methodProbe) open(ctx context.Context) error {
	pid := p.env.Cluster.PIDs()["history"]
	exe, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil || exe != os.Getenv(strings.ToUpper(p.owner)+"_SERVER") {
		return fmt.Errorf("wrong History executable %q %v", exe, err)
	}
	p.conn, err = historyConn(ctx, grpc.WithDisableRetry(), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, in, out any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		var remote peer.Peer
		call, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		err := invoke(call, method, in, out, cc, append(opts, grpc.Peer(&remote))...)
		if remote.Addr == nil || remote.Addr.String() != "127.0.0.1:7234" || p.env.Cluster.PIDs()["history"] != pid {
			return fmt.Errorf("unproven History peer %s %v", method, err)
		}
		if logErr := p.trace.Encode(map[string]any{"method": method, "phase": p.phase, "pid": pid, "owner": p.owner, "peer": remote.Addr.String(), "code": status.Code(err).String(), "message": status.Convert(err).Message()}); logErr != nil {
			return logErr
		}
		return err
	}))
	return err
}

func (p *methodProbe) activities(ctx context.Context) error {
	c := a.NewActivityServiceClient(p.conn)
	id := uuid.NewString()
	ns := p.env.Namespace
	start := &a.StartActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: &wf.StartActivityExecutionRequest{
		Namespace: ns, ActivityId: id, RequestId: uuid.NewString(), Identity: "probe", ActivityType: &common.ActivityType{Name: "probe"}, TaskQueue: &tq.TaskQueue{Name: id}, StartDelay: durationpb.New(time.Hour), StartToCloseTimeout: durationpb.New(time.Minute), ScheduleToCloseTimeout: durationpb.New(2 * time.Hour), RetryPolicy: &common.RetryPolicy{MaximumAttempts: 1}, IdReusePolicy: e.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE, IdConflictPolicy: e.ACTIVITY_ID_CONFLICT_POLICY_FAIL}}
	delayed, err := c.StartActivityExecution(ctx, start)
	if err != nil || !delayed.GetFrontendResponse().GetStarted() || delayed.GetFrontendResponse().GetRunId() == "" {
		return fmt.Errorf("delayed start %v %v", delayed, err)
	}
	delayedDesc := &a.DescribeActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: &wf.DescribeActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: delayed.GetFrontendResponse().GetRunId()}}
	checkDelay := func(ctx context.Context) error {
		d, err := a.NewActivityServiceClient(p.conn).DescribeActivityExecution(ctx, delayedDesc)
		info := d.GetFrontendResponse().GetInfo()
		due := info.GetScheduleTime().AsTime().Add(time.Hour)
		if err != nil || info.GetStartDelay().AsDuration() != time.Hour || !info.GetExecutionTime().AsTime().Equal(due) || !info.GetNextAttemptScheduleTime().AsTime().Equal(due) || info.GetAttempt() != 1 || info.GetCurrentRetryInterval() != nil {
			return fmt.Errorf("delayed state %v %v", info, err)
		}
		return nil
	}
	if err := checkDelay(ctx); err != nil {
		return err
	}
	p.recoveries = append(p.recoveries, checkDelay)
	// Verify actual delayed delivery without waiting for the long recovery control.
	shortID := uuid.NewString()
	start.FrontendRequest.ActivityId = shortID
	start.FrontendRequest.TaskQueue.Name = shortID
	start.FrontendRequest.RequestId = uuid.NewString()
	start.FrontendRequest.StartDelay = durationpb.New(3 * time.Second)
	before := time.Now()
	short, err := c.StartActivityExecution(ctx, start)
	if err != nil || !short.GetFrontendResponse().GetStarted() {
		return fmt.Errorf("short delay %v %v", short, err)
	}
	call, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	picked, err := p.env.Client.WorkflowService().PollActivityTaskQueue(call, &wf.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: &tq.TaskQueue{Name: shortID}, Identity: "probe"})
	if err != nil || picked.GetActivityRunId() != short.GetFrontendResponse().GetRunId() || time.Since(before) < 3*time.Second || picked.GetAttempt() != 1 {
		return fmt.Errorf("delayed delivery %v %v", picked, err)
	}
	if _, err := p.env.Client.WorkflowService().RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: ns, TaskToken: picked.TaskToken, Identity: "probe"}); err != nil {
		return err
	}
	id = uuid.NewString()
	start.FrontendRequest.ActivityId = id
	start.FrontendRequest.TaskQueue.Name = id
	start.FrontendRequest.RequestId = uuid.NewString()
	start.FrontendRequest.StartDelay = nil
	first, err := c.StartActivityExecution(ctx, start)
	run := first.GetFrontendResponse().GetRunId()
	if err != nil || run == "" || !first.GetFrontendResponse().GetStarted() {
		return fmt.Errorf("start: %v %v", first, err)
	}
	again, err := c.StartActivityExecution(ctx, start)
	if err != nil || again.GetFrontendResponse().GetRunId() != run {
		return fmt.Errorf("start replay: %v %v", again, err)
	}
	pause := func() error {
		_, err := c.PauseActivityExecution(ctx, &a.PauseActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: &wf.PauseActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run, RequestId: uuid.NewString(), Identity: "probe", Reason: "pause"}})
		return err
	}
	err = pause()
	if err != nil {
		return fmt.Errorf("first dispatch pause %w", err)
	}
	pausedDesc := &a.DescribeActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: &wf.DescribeActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run}}
	checkFirst := func(ctx context.Context) error {
		d, err := a.NewActivityServiceClient(p.conn).DescribeActivityExecution(ctx, pausedDesc)
		info := d.GetFrontendResponse().GetInfo()
		if err != nil || info.GetStatus() != e.ACTIVITY_EXECUTION_STATUS_PAUSED || info.GetAttempt() != 1 || info.GetNextAttemptScheduleTime() != nil {
			return fmt.Errorf("first pause %v %v", info, err)
		}
		return nil
	}
	if err := checkFirst(ctx); err != nil {
		return err
	}
	p.recoveries = append(p.recoveries, checkFirst)

	// Establish the same retry state on both owners, independent of first-dispatch pause.
	id = uuid.NewString()
	start.FrontendRequest.ActivityId = id
	start.FrontendRequest.TaskQueue.Name = id
	start.FrontendRequest.RequestId = uuid.NewString()
	start.FrontendRequest.RequestEagerExecution = true
	start.FrontendRequest.RetryPolicy = &common.RetryPolicy{InitialInterval: durationpb.New(time.Minute), MaximumInterval: durationpb.New(time.Minute), BackoffCoefficient: 2, MaximumAttempts: 2}
	retry, err := c.StartActivityExecution(ctx, start)
	run = retry.GetFrontendResponse().GetRunId()
	task := retry.GetFrontendResponse().GetEagerActivityTask()
	if err != nil || run == "" || len(task.GetTaskToken()) == 0 || task.GetAttempt() != 1 {
		return fmt.Errorf("eager start %v %v", retry, err)
	}
	cause := &failure.Failure{Message: "retry me", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Transient"}}}
	_, err = p.env.Client.WorkflowService().RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: ns, TaskToken: task.TaskToken, Identity: "probe", Failure: cause})
	if err != nil {
		return fmt.Errorf("retry failure %w", err)
	}
	desc := &a.DescribeActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: &wf.DescribeActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run, IncludeOutcome: true}}
	retrying, err := c.DescribeActivityExecution(ctx, desc)
	info := retrying.GetFrontendResponse().GetInfo()
	if err != nil || info.GetAttempt() != 2 || info.GetCurrentRetryInterval().AsDuration() != time.Minute {
		return fmt.Errorf("retry %v %v", info, err)
	}
	if err := pause(); err != nil {
		return fmt.Errorf("pause retry %w", err)
	}
	queue := uuid.NewString()
	changed, err := c.UpdateActivityExecutionOptions(ctx, &a.UpdateActivityExecutionOptionsRequest{NamespaceId: p.ns, FrontendRequest: &wf.UpdateActivityExecutionOptionsRequest{Namespace: ns, ActivityId: id, RunId: run, Identity: "probe", RequestId: uuid.NewString(), ActivityOptions: &activity.ActivityOptions{TaskQueue: &tq.TaskQueue{Name: queue}}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"task_queue.name"}}}})
	if err != nil || changed.GetFrontendResponse().GetActivityOptions().GetTaskQueue().GetName() != queue {
		return fmt.Errorf("queue update %v %v", changed, err)
	}
	up, err := c.UpdateActivityExecutionOptions(ctx, &a.UpdateActivityExecutionOptionsRequest{NamespaceId: p.ns, FrontendRequest: &wf.UpdateActivityExecutionOptionsRequest{Namespace: ns, ActivityId: id, RunId: run, Identity: "probe", ActivityOptions: &activity.ActivityOptions{HeartbeatTimeout: durationpb.New(20 * time.Second)}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"heartbeat_timeout"}}}})
	if err != nil || up.GetFrontendResponse().GetActivityOptions().GetHeartbeatTimeout().AsDuration() != 20*time.Second {
		return fmt.Errorf("update %v %v", up, err)
	}
	_, err = c.ResetActivityExecution(ctx, &a.ResetActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: &wf.ResetActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run, KeepPaused: true, Identity: "probe"}})
	if err != nil {
		return err
	}
	check := func(ctx context.Context) error {
		c := a.NewActivityServiceClient(p.conn)
		state, err := c.DescribeActivityExecution(ctx, desc)
		if err != nil || state.GetFrontendResponse().GetInfo().GetStatus() != e.ACTIVITY_EXECUTION_STATUS_PAUSED || state.GetFrontendResponse().GetInfo().GetAttempt() != 1 || state.GetFrontendResponse().GetInfo().GetHeartbeatTimeout().AsDuration() != 20*time.Second {
			return fmt.Errorf("paused reset %v %v", state, err)
		}
		return nil
	}
	if err := check(ctx); err != nil {
		return err
	}
	p.recoveries = append(p.recoveries, func(ctx context.Context) error {
		if err := check(ctx); err != nil {
			return err
		}
		c := a.NewActivityServiceClient(p.conn)
		_, err := c.UnpauseActivityExecution(ctx, &a.UnpauseActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: &wf.UnpauseActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run, Identity: "probe"}})
		if err != nil {
			return err
		}
		state, err := c.DescribeActivityExecution(ctx, desc)
		if err != nil || state.GetFrontendResponse().GetInfo().GetStatus() == e.ACTIVITY_EXECUTION_STATUS_PAUSED {
			return fmt.Errorf("unpause %v %v", state, err)
		}
		_, err = c.RequestCancelActivityExecution(ctx, &a.RequestCancelActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: &wf.RequestCancelActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run, RequestId: uuid.NewString(), Identity: "probe", Reason: "cancel"}})
		if err != nil {
			return err
		}
		poll, err := c.PollActivityExecution(ctx, &a.PollActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: &wf.PollActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run}})
		if err != nil || poll.GetFrontendResponse().GetRunId() != run || poll.GetFrontendResponse().GetOutcome().GetFailure() == nil {
			return fmt.Errorf("poll %v %v", poll, err)
		}
		closed, err := c.DescribeActivityExecution(ctx, desc)
		if err != nil || closed.GetFrontendResponse().GetInfo().GetStatus() != e.ACTIVITY_EXECUTION_STATUS_CANCELED {
			return fmt.Errorf("cancel %v %v", closed, err)
		}
		if _, err = c.DeleteActivityExecution(ctx, &a.DeleteActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: &wf.DeleteActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run}}); err != nil {
			return err
		}
		return eventually(ctx, 15*time.Second, func() error {
			_, err := c.DescribeActivityExecution(ctx, desc)
			if status.Code(err) != codes.NotFound {
				return fmt.Errorf("after delete %v", err)
			}
			return nil
		})
	})
	return nil
}

func (p *methodProbe) limiter(ctx context.Context) error {
	c := fc.NewConcurrencyServiceClient(p.conn)
	key, slot := uuid.NewString(), uuid.NewString()
	release := &slotBatch{NamespaceId: p.ns, Key: key, ReleaseSlots: []string{slot}}
	if _, err := c.Batch(ctx, release); status.Code(err) != codes.NotFound {
		return fmt.Errorf("release missing %v", err)
	}
	res, err := c.Batch(ctx, &slotBatch{NamespaceId: p.ns, Key: key, ReserveSlots: []string{slot}, ConfigUpdate: &tq.ConcurrencyLimit{ConcurrentTasks: 1}, ConfigUpdateVersion: 1})
	if err != nil || len(res.ReserveSuccess) != 1 || !res.ReserveSuccess[0] || res.AvailableSlotsHint != 0 {
		return fmt.Errorf("reserve %v %v", res, err)
	}
	commit := &slotBatch{NamespaceId: p.ns, Key: key, CommitSlots: []string{slot, "missing"}}
	persist := func(ctx context.Context) error {
		res, err := fc.NewConcurrencyServiceClient(p.conn).Batch(ctx, commit)
		if err != nil || len(res.CommitSuccess) != 2 || !res.CommitSuccess[0] || res.CommitSuccess[1] {
			return fmt.Errorf("commit %v %v", res, err)
		}
		return nil
	}
	if err := persist(ctx); err != nil {
		return err
	}
	wait := &fc.ConcurrencyServiceWaitRequest{NamespaceId: p.ns, Key: key}
	call, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	full, err := c.Wait(call, wait)
	if err != nil || full.GetWakeTokens() != 0 || full.GetGeneration() != 1 {
		return fmt.Errorf("full %v %v", full, err)
	}
	p.recoveries = append(p.recoveries, func(ctx context.Context) error {
		if err := persist(ctx); err != nil {
			return err
		}
		c := fc.NewConcurrencyServiceClient(p.conn)
		for range 2 {
			if _, err := c.Batch(ctx, release); err != nil {
				return err
			}
		}
		got, err := c.Wait(ctx, wait)
		if err != nil || got.GetWakeTokens() != 1 || got.GetGeneration() < 1 {
			return fmt.Errorf("wake %v %v", got, err)
		}
		return nil
	})
	return nil
}

func probeSchedule(id string) *schedule.Schedule {
	return &schedule.Schedule{
		Spec:  &schedule.ScheduleSpec{Interval: []*schedule.IntervalSpec{{Interval: durationpb.New(time.Hour)}}},
		State: &schedule.ScheduleState{}, Policies: &schedule.SchedulePolicies{OverlapPolicy: e.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL},
		Action: &schedule.ScheduleAction{Action: &schedule.ScheduleAction_StartWorkflow{StartWorkflow: &workflow.NewWorkflowExecutionInfo{WorkflowId: id + "-target", WorkflowType: &common.WorkflowType{Name: "waiting"}, TaskQueue: &tq.TaskQueue{Name: "sentinel-test"}}}},
	}
}
func (p *methodProbe) schedules(ctx context.Context) error {
	c := s.NewSchedulerServiceClient(p.conn)
	id := uuid.NewString()
	ns := p.env.Namespace
	req := &s.CreateScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.CreateScheduleRequest{Namespace: ns, ScheduleId: id, Schedule: probeSchedule(id), RequestId: uuid.NewString(), Identity: "probe"}}
	if _, err := c.CreateSchedule(ctx, req); err != nil {
		return err
	}
	req.FrontendRequest.RequestId = uuid.NewString()
	if _, err := c.CreateSchedule(ctx, req); status.Code(err) != codes.AlreadyExists {
		return fmt.Errorf("duplicate %v", err)
	}
	desc := &s.DescribeScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.DescribeScheduleRequest{Namespace: ns, ScheduleId: id}}
	check := func(ctx context.Context, paused bool) error {
		d, err := s.NewSchedulerServiceClient(p.conn).DescribeSchedule(ctx, desc)
		sch := d.GetFrontendResponse().GetSchedule()
		run, root, sqlErr := migrationRows(ctx, p.ns, id)
		state := root.GetSchedule().GetState()
		if err != nil || sqlErr != nil || run == "" || root.GetClosed() || sch.GetAction().GetStartWorkflow().GetWorkflowId() != id+"-target" || sch.GetState().GetPaused() != paused || state.GetPaused() != paused || paused && (state.GetNotes() != "audit pause" || sch.GetState().GetNotes() != "audit pause" || root.GetConflictToken() != 2 || root.GetInfo().GetUpdateTime() == nil) {
			return fmt.Errorf("schedule %v %v %v %v", sch, state, err, sqlErr)
		}
		return nil
	}
	if err := check(ctx, false); err != nil {
		return err
	}
	patch := &s.PatchScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.PatchScheduleRequest{Namespace: ns, ScheduleId: id, RequestId: uuid.NewString(), Patch: &schedule.SchedulePatch{Pause: "audit pause"}}}
	for range 2 {
		if _, err := c.PatchSchedule(ctx, patch); err != nil {
			return fmt.Errorf("pause patch %w", err)
		}
		if err := check(ctx, true); err != nil {
			return err
		}
	}
	p.recoveries = append(p.recoveries, func(ctx context.Context) error {
		if err := check(ctx, true); err != nil {
			return err
		}
		c := s.NewSchedulerServiceClient(p.conn)
		// Delete a fresh active schedule so PatchSchedule cannot affect the comparison.
		active := uuid.NewString()
		if _, err := c.CreateSchedule(ctx, &s.CreateScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.CreateScheduleRequest{Namespace: ns, ScheduleId: active, Schedule: probeSchedule(active), RequestId: uuid.NewString(), Identity: "probe"}}); err != nil {
			return err
		}
		activeDesc := &s.DescribeScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.DescribeScheduleRequest{Namespace: ns, ScheduleId: active}}
		d, err := c.DescribeSchedule(ctx, activeDesc)
		if err != nil || d.GetFrontendResponse().GetSchedule().GetState().GetPaused() || d.GetFrontendResponse().GetSchedule().GetAction().GetStartWorkflow().GetWorkflowId() != active+"-target" {
			return fmt.Errorf("active control %v %v", d, err)
		}
		if _, err := c.DeleteSchedule(ctx, &s.DeleteScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.DeleteScheduleRequest{Namespace: ns, ScheduleId: active}}); err != nil {
			return err
		}
		_, err = c.DescribeSchedule(ctx, activeDesc)
		want, message := codes.FailedPrecondition, "schedule closed"
		if status.Code(err) != want || status.Convert(err).Message() != message {
			return fmt.Errorf("deleted schedule %v", err)
		}
		return nil
	})
	return nil
}
func (p *methodProbe) migration(ctx context.Context) error {
	c := s.NewSchedulerServiceClient(p.conn)
	id, sentinel := uuid.NewString(), uuid.NewString()
	reserve := func(id string) *s.CreateSentinelRequest {
		return &s.CreateSentinelRequest{NamespaceId: p.ns, Namespace: p.env.Namespace, ScheduleId: id, RequestId: uuid.NewString()}
	}
	seed := func(id string) *s.CreateFromMigrationStateRequest {
		now := time.Now()
		sch := probeSchedule(id)
		sch.State = &schedule.ScheduleState{Paused: true, Notes: "keep original"}
		sch.Policies.OverlapPolicy = e.SCHEDULE_OVERLAP_POLICY_SKIP
		r := migration.LegacyToCreateFromMigrationStateRequest(sch, &schedule.ScheduleInfo{CreateTime: timestamppb.New(now)}, &schedules.InternalState{Namespace: p.env.Namespace, NamespaceId: p.ns, ScheduleId: id, LastProcessedTime: timestamppb.New(now)}, nil, nil, now)
		r.State.SchedulerState.ConflictToken = 37
		return r
	}
	for range 2 {
		if _, err := c.CreateSentinel(ctx, reserve(sentinel)); err != nil {
			return err
		}
	}
	if _, err := c.DescribeSchedule(ctx, &s.DescribeScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.DescribeScheduleRequest{Namespace: p.env.Namespace, ScheduleId: sentinel}}); status.Code(err) != codes.NotFound {
		return fmt.Errorf("visible sentinel %v", err)
	}
	if _, err := c.CreateFromMigrationState(ctx, seed(sentinel)); status.Code(err) != codes.Unavailable {
		return fmt.Errorf("sentinel collision %v", err)
	}
	if _, err := c.CreateFromMigrationState(ctx, seed(id)); err != nil {
		return err
	}
	if _, err := c.CreateSentinel(ctx, reserve(id)); status.Code(err) != codes.AlreadyExists {
		return fmt.Errorf("real collision %v", err)
	}
	old, root, err := migrationRows(ctx, p.ns, id)
	if err != nil || old == "" || root.GetClosed() || !root.GetSchedule().GetState().GetPaused() || root.GetConflictToken() != 37 {
		return fmt.Errorf("initial migration %v %v", root, err)
	}
	req := &s.MigrateToWorkflowRequest{NamespaceId: p.ns, ScheduleId: id}
	if _, err := c.MigrateToWorkflow(ctx, req); err != nil {
		return err
	}
	wid := "temporal-sys-scheduler:" + id
	var legacy string
	check := func() error {
		run, root, err := migrationRows(ctx, p.ns, id)
		if err != nil || run != old || !root.GetClosed() || root.GetWorkflowMigration() != nil {
			return fmt.Errorf("source %v %v", root, err)
		}
		rid, err := legacyOwner(ctx, p.ns, wid)
		if err != nil || rid == "" || legacy != "" && rid != legacy {
			return fmt.Errorf("legacy %s %v", rid, err)
		}
		legacy = rid
		return nil
	}
	if err := eventually(ctx, 30*time.Second, check); err != nil {
		return err
	}
	p.recoveries = append(p.recoveries, func(ctx context.Context) error {
		_, err := s.NewSchedulerServiceClient(p.conn).MigrateToWorkflow(ctx, req)
		if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "schedule closed" {
			return fmt.Errorf("closed replay %v", err)
		}
		return check()
	})
	return nil
}

type captureStart struct {
	op.NexusOperationServiceClient
	id, run string
}

func (c *captureStart) StartNexusOperation(ctx context.Context, r *op.StartNexusOperationRequest, opts ...grpc.CallOption) (*op.StartNexusOperationResponse, error) {
	out, err := c.NexusOperationServiceClient.StartNexusOperation(ctx, r, opts...)
	if err == nil {
		c.id = r.FrontendRequest.OperationId
		c.run = out.GetFrontendResponse().GetRunId()
	}
	return out, err
}
func (p *methodProbe) nexus(ctx context.Context) error {
	c := &captureStart{NexusOperationServiceClient: op.NewNexusOperationServiceClient(p.conn)}
	if err := directStandalone(ctx, p.env, p.ns, c, historyservice.NewHistoryServiceClient(p.conn)); err != nil {
		return err
	}
	check := func(ctx context.Context) error {
		client := op.NewNexusOperationServiceClient(p.conn)
		req := &op.DescribeNexusOperationRequest{NamespaceId: p.ns, FrontendRequest: &wf.DescribeNexusOperationExecutionRequest{Namespace: p.env.Namespace, OperationId: c.id, RunId: c.run, IncludeInput: true}}
		d, err := client.DescribeNexusOperation(ctx, req)
		info := d.GetFrontendResponse().GetInfo()
		ci := info.GetCancellationInfo()
		if err != nil || info.GetOperationId() != c.id || info.GetRunId() != c.run || info.GetOperationToken() != "async-token" || info.GetStatus() != e.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING || ci.GetReason() != cancelReason || ci.GetState() != e.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED || d.GetFrontendResponse().GetInput() == nil {
			return fmt.Errorf("describe Nexus %v %v", info, err)
		}
		req.FrontendRequest.LongPollToken = []byte{0xff}
		_, err = client.DescribeNexusOperation(ctx, req)
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "invalid long poll token" {
			return fmt.Errorf("invalid token %v", err)
		}
		return nil
	}
	if err := check(ctx); err != nil {
		return err
	}
	p.recoveries = append(p.recoveries, check)
	return nil
}
