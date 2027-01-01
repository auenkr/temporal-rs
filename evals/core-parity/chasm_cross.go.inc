package scenarios

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	activity "go.temporal.io/api/activity/v1"
	common "go.temporal.io/api/common/v1"
	e "go.temporal.io/api/enums/v1"
	schedule "go.temporal.io/api/schedule/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	a "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	s "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

// Each case keeps its original IDs, worker tokens and request IDs across both exits.
type crossCase func(context.Context, string) error

func (p *methodProbe) crossOwners(ctx context.Context) error {
	original := p.owner
    stop,err:=p.dispatchRelay()
    if err!=nil{return err}
    defer stop()
	other := map[string]string{"go": "rust", "rust": "go"}[original]
	file, err := os.Create(filepath.Join(os.Getenv("RESULTS"), original+"-cross.jsonl"))
	if err != nil {
		return err
	}
	defer file.Close()
	p.trace = json.NewEncoder(file)
	cases := []struct {
		name  string
		check crossCase
	}{
		{"interval",p.intervalCase(original)},
        {"tracked", p.trackedCase(original)},
		{"manual", p.manualCase(original)},
		{"schedule", p.crossSchedule()}, {"deleted", p.crossDeleted()}, {"paused", p.crossActivity("paused")}, {"delayed", p.crossActivity("delayed")}, {"running", p.crossActivity("running")},
		{"oversized", p.oversizedCase(original)},
	}
	var failures []error
	for i, phase := range []string{"seed", "takeover", "return"} {
		p.phase = phase
		if i > 0 {
			p.conn.Close()
			previous := p.env.Cluster.PIDs()["history"]
			p.owner = []string{original, other, original}[i]
			if err := p.env.Cluster.SwapHistory(ctx, p.owner); err != nil {
				return err
			}
			if _, err := os.Stat(fmt.Sprintf("/proc/%d", previous)); !os.IsNotExist(err) {
				return fmt.Errorf("previous History PID %d still present", previous)
			}
			if err := p.open(ctx); err != nil {
				return err
			}
		}
		for j, c := range cases {
			if c.check == nil {
				continue
			}
			if err := c.check(ctx, phase); err != nil {
				fmt.Printf("FAILED cross %s %s %s %v\n", p.owner, phase, c.name, err)
				failures = append(failures, fmt.Errorf("%s %s: %w", phase, c.name, err))
				cases[j].check = nil
			} else {
				fmt.Println("CROSS", p.owner, phase, c.name)
			}
		}
	}
	p.conn.Close()
	return errors.Join(failures...)
}

func (p *methodProbe) crossActivity(mode string) crossCase {
	id, ns := uuid.NewString(), p.env.Namespace
	var run string
	var token []byte
	var due time.Time
	wantHeartbeat := 80 * time.Second
	if mode == "running" {
		wantHeartbeat = 100 * time.Second
	}
	pause := &wf.PauseActivityExecutionRequest{Namespace: ns, ActivityId: id, RequestId: uuid.NewString(), Reason: "handoff"}
	edit := &wf.UpdateActivityExecutionOptionsRequest{Namespace: ns, ActivityId: id, RequestId: uuid.NewString(), Identity: "probe", ActivityOptions: &activity.ActivityOptions{HeartbeatTimeout: durationpb.New(80 * time.Second), StartToCloseTimeout: durationpb.New(100 * time.Second)}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"heartbeat_timeout", "start_to_close_timeout"}}}
	return func(ctx context.Context, phase string) error {
		c := a.NewActivityServiceClient(p.conn)
		api := p.env.Client.WorkflowService()
		if phase == "seed" {
			req := &wf.StartActivityExecutionRequest{Namespace: ns, ActivityId: id, RequestId: uuid.NewString(), ActivityType: &common.ActivityType{Name: "handoff"}, TaskQueue: &tq.TaskQueue{Name: id}, Identity: "probe", StartToCloseTimeout: durationpb.New(60 * time.Second), ScheduleToCloseTimeout: durationpb.New(5 * time.Minute), RetryPolicy: &common.RetryPolicy{MaximumAttempts: 1}, IdReusePolicy: e.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE, IdConflictPolicy: e.ACTIVITY_ID_CONFLICT_POLICY_FAIL, RequestEagerExecution: mode == "running"}
			if mode == "delayed" {
				req.StartDelay = durationpb.New(20 * time.Second)
			}
			if mode == "running" {
				req.HeartbeatTimeout = durationpb.New(10 * time.Second)
			}
			started, err := c.StartActivityExecution(ctx, &a.StartActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: req})
			out := started.GetFrontendResponse()
			run = out.GetRunId()
			if err != nil || !out.GetStarted() || run == "" {
				return fmt.Errorf("start %v %v", out, err)
			}
			pause.RunId = run
			edit.RunId = run
			token = out.GetEagerActivityTask().GetTaskToken()
			if mode == "running" && len(token) == 0 {
				return fmt.Errorf("missing eager token")
			}
		}
		read := func() (*activity.ActivityExecutionInfo, error) {
			d, err := c.DescribeActivityExecution(ctx, &a.DescribeActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: &wf.DescribeActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run}})
			info := d.GetFrontendResponse().GetInfo()
			if err != nil || info.GetRunId() != run || info.GetAttempt() != 1 {
				return nil, fmt.Errorf("read %v %v", info, err)
			}
			return info, nil
		}
		if phase == "return" {
			info, err := read()
			if err != nil || info.GetStatus() != e.ACTIVITY_EXECUTION_STATUS_COMPLETED {
				return fmt.Errorf("completion %v %v", info, err)
			}
			return nil
		}
		if phase == "seed" && mode == "paused" {
			if _, err := c.PauseActivityExecution(ctx, &a.PauseActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: pause}); err != nil {
				return err
			}
		}
		if mode == "running" && phase == "seed" {
			edit.ActivityOptions.HeartbeatTimeout = durationpb.New(120 * time.Second)
		}
		if mode != "delayed" {
			if phase == "takeover" {
				before, err := read()
				if err != nil || before.GetHeartbeatTimeout().AsDuration() != wantHeartbeat || before.GetStartToCloseTimeout().AsDuration() != 100*time.Second {
					return fmt.Errorf("persisted timers %v %v", before, err)
				}
				if mode == "paused" {
					if _, err := c.PauseActivityExecution(ctx, &a.PauseActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: pause}); err != nil {
						return err
					}
				}
			}
			// Reuse the ID with a different payload. A replay must return the saved values.
			resp, err := c.UpdateActivityExecutionOptions(ctx, &a.UpdateActivityExecutionOptionsRequest{NamespaceId: p.ns, FrontendRequest: edit})
			opts := resp.GetFrontendResponse().GetActivityOptions()
			if err != nil || opts.GetHeartbeatTimeout().AsDuration() != wantHeartbeat || opts.GetStartToCloseTimeout().AsDuration() != 100*time.Second {
				return fmt.Errorf("edit %v %v", opts, err)
			}
			if mode == "running" && phase == "seed" {
				bad := &wf.UpdateActivityExecutionOptionsRequest{Namespace: ns, ActivityId: id, RunId: run, RequestId: uuid.NewString(), Identity: "probe", ActivityOptions: &activity.ActivityOptions{HeartbeatTimeout: durationpb.New(-time.Second)}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"heartbeat_timeout"}}}
				_, err := c.UpdateActivityExecutionOptions(ctx, &a.UpdateActivityExecutionOptionsRequest{NamespaceId: p.ns, FrontendRequest: bad})
				if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "invalid HeartbeatTimeout: negative duration" {
					return fmt.Errorf("invalid timeout %v", err)
				}
			}
			edit.ActivityOptions.HeartbeatTimeout = durationpb.New(time.Second)
		}
		info, err := read()
		if err != nil {
			return err
		}
		if mode != "delayed" && (info.GetHeartbeatTimeout().AsDuration() != wantHeartbeat || info.GetStartToCloseTimeout().AsDuration() != 100*time.Second) {
			return fmt.Errorf("edited timeout changed %v", info)
		}
		switch mode {
		case "delayed":
			if phase == "seed" {
				due = info.GetScheduleTime().AsTime().Add(20 * time.Second)
			}
			if !info.GetExecutionTime().AsTime().Equal(due) || !info.GetNextAttemptScheduleTime().AsTime().Equal(due) || !time.Now().Before(due) {
				return fmt.Errorf("delayed deadline %v %v", due, info)
			}
		case "paused":
			if info.GetStatus() != e.ACTIVITY_EXECUTION_STATUS_PAUSED {
				return fmt.Errorf("pause %v", info)
			}
		case "running":
			if info.GetRunState() != e.PENDING_ACTIVITY_STATE_STARTED {
				return fmt.Errorf("running %v", info)
			}
		}
		if phase == "seed" {
			return nil
		}
		if mode == "paused" {
			if _, err := c.UnpauseActivityExecution(ctx, &a.UnpauseActivityExecutionRequest{NamespaceId: p.ns, FrontendRequest: &wf.UnpauseActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run, RequestId: uuid.NewString()}}); err != nil {
				return err
			}
		}
		if mode == "running" {
			if _, err := api.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: ns, TaskToken: token, Identity: "probe"}); err != nil {
				return fmt.Errorf("original token heartbeat %w", err)
			}
		} else {
			call, cancel := context.WithTimeout(ctx, 40*time.Second)
			defer cancel()
			task, err := api.PollActivityTaskQueue(call, &wf.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: &tq.TaskQueue{Name: id}, Identity: "probe"})
			if err != nil || task.GetActivityRunId() != run || task.GetAttempt() != 1 || time.Now().Before(due) {
				return fmt.Errorf("delivery %v %v", task, err)
			}
			token = task.GetTaskToken()
		}
		_, err = api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: ns, TaskToken: token, Identity: "probe"})
		return err
	}
}

func (p *methodProbe) crossDeleted() crossCase {
	id, ns := uuid.NewString(), p.env.Namespace
	var run string
	return func(ctx context.Context, phase string) error {
		c := s.NewSchedulerServiceClient(p.conn)
		if phase == "seed" {
			if _, err := c.CreateSchedule(ctx, &s.CreateScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.CreateScheduleRequest{Namespace: ns, ScheduleId: id, Schedule: probeSchedule(id), RequestId: uuid.NewString()}}); err != nil {
				return err
			}
			if _, err := c.DeleteSchedule(ctx, &s.DeleteScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.DeleteScheduleRequest{Namespace: ns, ScheduleId: id}}); err != nil {
				return err
			}
		}
		_, err := c.DescribeSchedule(ctx, &s.DescribeScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.DescribeScheduleRequest{Namespace: ns, ScheduleId: id}})
		if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "schedule closed" {
			return fmt.Errorf("closed %v", err)
		}
		rid, root, err := migrationRows(ctx, p.ns, id)
		if phase == "seed" {
			run = rid
		}
		if err != nil || run == "" || rid != run || !root.GetClosed() {
			return fmt.Errorf("closed SQL %v %v", root, err)
		}
		return nil
	}
}

func (p *methodProbe) crossSchedule() crossCase {
	id, ns := uuid.NewString(), p.env.Namespace
	var run string
	var modified time.Time
	makePatch := func(pause, unpause string) *s.PatchScheduleRequest {
		return &s.PatchScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.PatchScheduleRequest{Namespace: ns, ScheduleId: id, RequestId: uuid.NewString(), Patch: &schedule.SchedulePatch{Pause: pause, Unpause: unpause}}}
	}
	pause, resume, both := makePatch("held", ""), makePatch("", "resumed"), makePatch("held again", "combined")
	return func(ctx context.Context, phase string) error {
		c := s.NewSchedulerServiceClient(p.conn)
		check := func(token int64, notes string, replay bool) error {
			d, err := c.DescribeSchedule(ctx, &s.DescribeScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.DescribeScheduleRequest{Namespace: ns, ScheduleId: id}})
			rid, root, sqlErr := migrationRows(ctx, p.ns, id)
			state := root.GetSchedule().GetState()
			when := root.GetInfo().GetUpdateTime().AsTime()
			if run == "" {
				run = rid
			}
			if err != nil || sqlErr != nil || rid == "" || rid != run || root.GetConflictToken() != token || state.GetPaused() != (token == 2) || state.GetNotes() != notes || d.GetFrontendResponse().GetSchedule().GetState().GetNotes() != notes || root.GetInfo().GetUpdateTime() == nil || replay && !when.Equal(modified) {
				return fmt.Errorf("schedule token=%d got %v %v %v", token, root, err, sqlErr)
			}
			modified = when
			return nil
		}
		apply := func(req *s.PatchScheduleRequest, token int64, notes string, replay bool) error {
			if _, err := c.PatchSchedule(ctx, req); err != nil {
				return err
			}
			return check(token, notes, replay)
		}
		switch phase {
		case "seed":
			if _, err := c.CreateSchedule(ctx, &s.CreateScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.CreateScheduleRequest{Namespace: ns, ScheduleId: id, Schedule: probeSchedule(id), RequestId: uuid.NewString()}}); err != nil {
				return err
			}
			return apply(pause, 2, "held", false)
		case "takeover":
			if err := check(2, "held", true); err != nil {
				return err
			}
			if err := apply(pause, 2, "held", true); err != nil {
				return err
			}
			if err := apply(resume, 3, "resumed", false); err != nil {
				return err
			}
			if err := apply(resume, 3, "resumed", true); err != nil {
				return err
			}
			return apply(both, 4, "combined", false)
		default:
			if err := check(4, "combined", true); err != nil {
				return err
			}
			return apply(both, 4, "combined", true)
		}
	}
}
