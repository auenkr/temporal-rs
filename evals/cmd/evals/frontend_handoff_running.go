package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/google/uuid"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	session "go.temporal.io/api/session/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	workerpb "go.temporal.io/api/worker/v1"
	workflow "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Activity IDs name the state each one holds during the handoff. The session
// ones follow the workflow's worker and the others use the normal queue.
const (
	runSeed          = "seed" // completed during setup to produce a workflow task
	runQueuedSession = "queued-session"
	runQueuedPlain   = "queued-plain"
	runActiveSession = "started-session"
	runActivePlain   = "started-plain"
	runCanceling     = "canceling-session"
	runRetrySession  = "backoff-session"
	runRetryPlain    = "backoff-plain"

	// Long enough for the whole recovery. A retry that falls due earlier could
	// release a stranded run by itself.
	runBackoff = 4 * time.Minute
)

func runIsSession(id string) bool {
	return id == runQueuedSession || id == runActiveSession || id == runCanceling || id == runRetrySession
}

func runHasToken(id string) bool {
	return id == runActiveSession || id == runActivePlain || id == runCanceling
}

func runIsRetry(id string) bool { return id == runRetrySession || id == runRetryPlain }

// What DescribeWorkflowExecution reports for one pending activity. Times are
// exact, so a rescheduled retry or a restarted attempt is a mismatch.
type runningView struct {
	state                              enums.PendingActivityState
	attempt                            int32
	scheduled, started, next, finished time.Time
	failure, heartbeat                 string
}

type runningManifest map[string]map[string]runningView

func (m runningManifest) clone() runningManifest {
	c := runningManifest{}
	for run, views := range m {
		c[run] = maps.Clone(views)
	}
	return c
}

type runningGroup struct {
	handoffActivityGroup
	views  runningManifest
	tokens map[string]map[string][]byte // original task tokens by run and activity
}

func runTime(t *timestamppb.Timestamp) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.AsTime()
}

func runPayload(s string) *common.Payloads {
	return &common.Payloads{Payloads: []*common.Payload{{Metadata: map[string][]byte{"encoding": []byte("binary/plain")}, Data: []byte(s)}}}
}

func runText(p *common.Payloads) string {
	if len(p.GetPayloads()) != 1 {
		return ""
	}
	return string(p.Payloads[0].Data)
}

func (g *runningGroup) observe(ctx context.Context, ns string, api wf.WorkflowServiceClient, ex *common.WorkflowExecution) (map[string]runningView, error) {
	r, err := api.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: ex})
	if err != nil {
		return nil, err
	}
	views := map[string]runningView{}
	for _, a := range r.PendingActivities {
		views[a.ActivityId] = runningView{
			state: a.State, attempt: a.Attempt, scheduled: runTime(a.ScheduledTime), started: runTime(a.LastStartedTime),
			next: runTime(a.NextAttemptScheduleTime), finished: runTime(a.LastAttemptCompleteTime),
			failure: a.GetLastFailure().GetMessage(), heartbeat: runText(a.HeartbeatDetails),
		}
	}
	if len(views) != len(r.PendingActivities) {
		return nil, fmt.Errorf("duplicate activity ID run=%s", ex.RunId)
	}
	return views, nil
}

// Require the state that the activity's name promises.
func (v runningView) verify(id string) error {
	ok := v.attempt == 1 && v.failure == "" && v.next.IsZero()
	switch {
	case runIsRetry(id):
		wait := v.next.Sub(v.finished)
		ok = v.state == enums.PENDING_ACTIVITY_STATE_SCHEDULED && v.attempt == 2 && v.started.IsZero() && v.failure == "fixture failure" &&
			v.heartbeat == "before failure" && v.scheduled.Equal(v.next) && wait > runBackoff-time.Second && wait < runBackoff+time.Second
	case id == runCanceling:
		ok = ok && v.state == enums.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED && !v.started.IsZero()
	case runHasToken(id):
		ok = ok && v.state == enums.PENDING_ACTIVITY_STATE_STARTED && !v.started.IsZero()
	case id == runQueuedSession || id == runQueuedPlain:
		ok = ok && v.state == enums.PENDING_ACTIVITY_STATE_SCHEDULED && v.started.IsZero() && v.heartbeat == ""
	default:
		ok = false
	}
	if !ok {
		return fmt.Errorf("activity %s is not in its expected state: %+v", id, v)
	}
	return nil
}

func (g *runningGroup) capture(ctx context.Context, ns string, api wf.WorkflowServiceClient) error {
	g.views = runningManifest{}
	for id, ex := range g.runs {
		views, err := g.observe(ctx, ns, api, ex)
		if err != nil {
			return err
		}
		if len(views) != 7 {
			return fmt.Errorf("run=%s has %d pending activities", id, len(views))
		}
		for activity, v := range views {
			if err := v.verify(activity); err != nil {
				return fmt.Errorf("run=%s: %w", id, err)
			}
		}
		g.views[id] = views
	}
	return nil
}

// Every run must match through both listeners. Started work also needs its
// original token, because nothing else can finish that attempt.
func (g *runningGroup) check(ctx context.Context, ns string, manifest runningManifest, tokens map[string]map[string][]byte, apis []wf.WorkflowServiceClient) error {
	if len(manifest) != len(g.runs) {
		return fmt.Errorf("%w: activities for %d of %d runs", errInventory, len(manifest), len(g.runs))
	}
	for id, ex := range g.runs {
		for activity, v := range manifest[id] {
			if !v.started.IsZero() && len(tokens[id][activity]) == 0 {
				return fmt.Errorf("%w: no token run=%s activity=%s", errInventory, id, activity)
			}
		}
		for _, api := range apis {
			got, err := g.observe(ctx, ns, api, ex)
			if err != nil {
				return err
			}
			if !maps.Equal(got, manifest[id]) {
				return fmt.Errorf("%w: run=%s activities=%+v expected=%+v", errInventory, id, got, manifest[id])
			}
		}
	}
	return nil
}

// One explicit submission after the runs, key, request and activities match.
func (g *runningGroup) replay(ctx context.Context, p handoffProbe, ns string, manifest runningManifest, tokens map[string]map[string][]byte, saved []byte, apis []wf.WorkflowServiceClient, send func(*wf.ShutdownWorkerRequest) error) error {
	if err := g.check(ctx, ns, manifest, tokens, apis); err != nil {
		return err
	}
	return p.replay(ctx, &g.drainGroup, saved, false, send)
}

func (g *runningGroup) refuse(ctx context.Context, p handoffProbe, ns string, saved []byte, apis []wf.WorkflowServiceClient) error {
	if err := p.refuseUnsafe(ctx, &g.drainGroup, saved); err != nil {
		return err
	}
	var run string
	for run = range g.runs {
		break
	}
	edit := func(activity string, change func(*runningView)) func(runningManifest, map[string][]byte) {
		return func(m runningManifest, _ map[string][]byte) {
			v := m[run][activity]
			change(&v)
			m[run][activity] = v
		}
	}
	cases := []struct {
		name string
		edit func(runningManifest, map[string][]byte)
	}{
		{"missing run", func(m runningManifest, _ map[string][]byte) { delete(m, run) }},
		{"missing activity", func(m runningManifest, _ map[string][]byte) { delete(m[run], runActiveSession) }},
		{"missing token", func(_ runningManifest, t map[string][]byte) { delete(t, runActiveSession) }},
		{"started as queued", edit(runActiveSession, func(v *runningView) {
			v.state, v.started = enums.PENDING_ACTIVITY_STATE_SCHEDULED, time.Time{}
		})},
		{"backoff as queued", edit(runRetrySession, func(v *runningView) { v.next = time.Time{} })},
		{"changed retry time", edit(runRetryPlain, func(v *runningView) { v.next = v.next.Add(time.Millisecond) })},
		{"wrong attempt", edit(runRetryPlain, func(v *runningView) { v.attempt = 1 })},
		{"cancellation omitted", edit(runCanceling, func(v *runningView) { v.state = enums.PENDING_ACTIVITY_STATE_STARTED })},
	}
	sends := 0
	for _, c := range cases {
		manifest, tokens := g.views.clone(), maps.Clone(g.tokens)
		tokens[run] = maps.Clone(g.tokens[run])
		c.edit(manifest, tokens[run])
		err := g.replay(ctx, p, ns, manifest, tokens, saved, apis, func(*wf.ShutdownWorkerRequest) error {
			sends++
			return nil
		})
		if !errors.Is(err, errInventory) || sends != 0 {
			return fmt.Errorf("unsafe activity state %q sends=%d: %v", c.name, sends, err)
		}
	}
	fmt.Printf("Handoff running refused cases=%d sends=%d\n", len(cases), sends)
	return nil
}

// Take one activity without choosing it. A session activity must come from the
// sticky queue, but Matching also lets a sticky poll take an ordinary activity
// from the normal queue. Callers decide which ones they expect. An empty poll is allowed until
// the deadline, since a retry only becomes available when its backoff ends.
func (g *runningGroup) take(ctx context.Context, ns string, api wf.WorkflowServiceClient, queue *tq.TaskQueue, key, identity string, limit time.Duration) (*wf.PollActivityTaskQueueResponse, error) {
	req := &wf.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: identity, WorkerInstanceKey: key, DeploymentOptions: g.worker}
	if queue.Kind == enums.TASK_QUEUE_KIND_STICKY {
		req.SessionOptions = handoffSessionOptions()
	}
	deadline := time.Now().Add(limit)
	for {
		call, stop := context.WithTimeout(ctx, 20*time.Second)
		task, err := api.PollActivityTaskQueue(call, req)
		stop()
		if len(task.GetTaskToken()) > 0 {
			ex := task.GetWorkflowExecution()
			if known := g.runs[ex.GetRunId()]; known == nil || !proto.Equal(known, ex) || runIsSession(task.ActivityId) && queue.Kind != enums.TASK_QUEUE_KIND_STICKY {
				return nil, fmt.Errorf("unexpected activity %s queue=%s execution=%v", task.ActivityId, queue.Name, ex)
			}
			return task, nil
		}
		if err != nil && status.Code(err) != codes.DeadlineExceeded || ctx.Err() != nil || time.Now().After(deadline) {
			return nil, fmt.Errorf("activity pickup queue=%s key=%s: %v", queue.Name, key, err)
		}
	}
}

// Take exactly one of each listed activity per run.
func (g *runningGroup) takeAll(ctx context.Context, ns string, api wf.WorkflowServiceClient, queue *tq.TaskQueue, key, identity string, limit time.Duration, ids ...string) (map[string]map[string]*wf.PollActivityTaskQueueResponse, error) {
	got := map[string]map[string]*wf.PollActivityTaskQueueResponse{}
	for _, id := range ids {
		got[id] = map[string]*wf.PollActivityTaskQueueResponse{}
	}
	for range len(ids) * len(g.runs) {
		task, err := g.take(ctx, ns, api, queue, key, identity, limit)
		if err != nil {
			return nil, err
		}
		run := task.WorkflowExecution.RunId
		if got[task.ActivityId] == nil || got[task.ActivityId][run] != nil {
			return nil, fmt.Errorf("unexpected or duplicate activity %s run=%s", task.ActivityId, run)
		}
		got[task.ActivityId][run] = task
	}
	return got, nil
}

func (g *runningGroup) complete(ctx context.Context, ns string, api wf.WorkflowServiceClient, token []byte, identity, result string) error {
	_, err := api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: ns, Identity: identity, TaskToken: token, DeploymentOptions: g.worker, Result: runPayload(result)})
	return err
}

func (g *runningGroup) prepare(ctx context.Context, ns string, nsID uuid.UUID, first, peer wf.WorkflowServiceClient, mq matching.MatchingServiceClient, count int) error {
	key := uuid.NewString()
	g.identity, g.key, g.runs = key, key, map[string]*common.WorkflowExecution{}
	g.q = &tq.TaskQueue{Name: "running-" + key, Kind: enums.TASK_QUEUE_KIND_NORMAL}
	g.tokens = map[string]map[string][]byte{}
	sticky := handoffSticky(key, g.q)
	for range count {
		req := smokeStartRequest(ns)
		req.TaskQueue = g.q
		req.WorkflowExecutionTimeout = durationpb.New(16 * time.Minute)
		var r *wf.StartWorkflowExecutionResponse
		var err error
		if g.worker != nil {
			req.VersioningOverride = &workflow.VersioningOverride{Override: &workflow.VersioningOverride_Pinned{Pinned: &workflow.VersioningOverride_PinnedOverride{
				Behavior: workflow.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED,
				Version:  &deployment.WorkerDeploymentVersion{DeploymentName: g.worker.DeploymentName, BuildId: g.worker.BuildId},
			}}}
		}
		if g.worker != nil && len(g.runs) == 0 {
			r, err = g.startVersioned(ctx, ns, first, peer, req)
		} else {
			r, err = first.StartWorkflowExecution(ctx, req)
		}
		if err != nil {
			return err
		}
		g.runs[r.RunId] = &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: r.RunId}
		g.tokens[r.RunId] = map[string][]byte{}
	}
	schedule := func(id string) *cmd.Command {
		a := &cmd.ScheduleActivityTaskCommandAttributes{
			ActivityId: id, ActivityType: &common.ActivityType{Name: id}, TaskQueue: g.q,
			StartToCloseTimeout: durationpb.New(15 * time.Minute), ScheduleToCloseTimeout: durationpb.New(15 * time.Minute),
			RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(runBackoff), MaximumInterval: durationpb.New(runBackoff), BackoffCoefficient: 1, MaximumAttempts: 3},
		}
		if runHasToken(id) {
			a.HeartbeatTimeout = durationpb.New(5 * time.Minute)
		}
		if runIsSession(id) {
			a.SessionOptions = &session.ActivitySessionOptions{Placement: &session.ActivitySessionOptions_WorkflowSession{WorkflowSession: &emptypb.Empty{}}}
		}
		return &cmd.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}}
	}
	step := func(queue *tq.TaskQueue, commands func(*common.WorkflowExecution) ([]*cmd.Command, error)) error {
		seen := map[string]bool{}
		for range count {
			task, err := g.pollWorkflow(ctx, ns, peer, queue, key, g.identity)
			if err != nil {
				return err
			}
			if run := task.WorkflowExecution.RunId; seen[run] {
				return fmt.Errorf("duplicate setup workflow task run=%s", run)
			}
			seen[task.WorkflowExecution.RunId] = true
			list, err := commands(task.WorkflowExecution)
			if err != nil {
				return err
			}
			if err := g.respond(ctx, ns, first, task, key, g.identity, list...); err != nil {
				return err
			}
		}
		return nil
	}
	if err := g.register(ctx, ns, peer, sticky, key, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	if err := step(g.q, func(*common.WorkflowExecution) ([]*cmd.Command, error) {
		return []*cmd.Command{schedule(runSeed), schedule(runActivePlain), schedule(runRetryPlain), schedule(runActiveSession), schedule(runCanceling), schedule(runRetrySession)}, nil
	}); err != nil {
		return err
	}
	tasks, err := g.takeAll(ctx, ns, peer, g.q, key, g.identity, 20*time.Second, runSeed, runActivePlain, runRetryPlain)
	if err != nil {
		return err
	}
	sessions, err := g.takeAll(ctx, ns, peer, sticky, key, g.identity, 20*time.Second, runActiveSession, runCanceling, runRetrySession)
	if err != nil {
		return err
	}
	maps.Copy(tasks, sessions)
	for id, byRun := range tasks {
		for run, task := range byRun {
			if task.Attempt != 1 {
				return fmt.Errorf("first delivery of %s run=%s attempt=%d", id, run, task.Attempt)
			}
			g.tokens[run][id] = task.TaskToken
			if !runIsRetry(id) {
				continue
			}
			if _, err := first.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: ns, Identity: g.identity, TaskToken: task.TaskToken, Details: runPayload("before failure")}); err != nil {
				return err
			}
			if _, err := first.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{
				Namespace: ns, Identity: g.identity, TaskToken: task.TaskToken, DeploymentOptions: g.worker,
				Failure: &failure.Failure{Message: "fixture failure", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "fixture"}}},
			}); err != nil {
				return err
			}
		}
	}
	// The normal workflow queue is empty now, so these polls stay empty.
	if err := g.register(ctx, ns, peer, sticky, key, enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	for run := range g.runs {
		if err := g.complete(ctx, ns, first, g.tokens[run][runSeed], g.identity, key); err != nil {
			return err
		}
	}
	if err := step(sticky, func(ex *common.WorkflowExecution) ([]*cmd.Command, error) {
		h, err := fullLocalHistory(ctx, first, ns, ex)
		if err != nil {
			return nil, err
		}
		for _, e := range h.Events {
			if e.GetActivityTaskScheduledEventAttributes().GetActivityId() == runCanceling {
				return []*cmd.Command{
					{CommandType: enums.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK, Attributes: &cmd.Command_RequestCancelActivityTaskCommandAttributes{RequestCancelActivityTaskCommandAttributes: &cmd.RequestCancelActivityTaskCommandAttributes{ScheduledEventId: e.EventId}}},
					schedule(runQueuedSession), schedule(runQueuedPlain),
				}, nil
			}
		}
		return nil, fmt.Errorf("no activity to cancel run=%s", ex.RunId)
	}); err != nil {
		return err
	}
	for _, ex := range g.runs {
		if _, err := first.SignalWorkflowExecution(ctx, &wf.SignalWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: ex, RequestId: uuid.NewString(), SignalName: "drain"}); err != nil {
			return err
		}
	}
	if err := g.backlogs(ctx, nsID, mq, count); err != nil {
		return err
	}
	g.req = &wf.ShutdownWorkerRequest{
		Namespace: ns, Identity: g.identity, WorkerInstanceKey: key, TaskQueue: g.q.Name, StickyTaskQueue: key,
		WorkerHeartbeat: &workerpb.WorkerHeartbeat{WorkerInstanceKey: key, TaskQueue: g.q.Name, Status: enums.WORKER_STATUS_SHUTDOWN, SessionOptions: handoffSessionOptions()},
	}
	return g.capture(ctx, ns, first)
}

func (g *runningGroup) respond(ctx context.Context, ns string, api wf.WorkflowServiceClient, task *wf.PollWorkflowTaskQueueResponse, key, identity string, commands ...*cmd.Command) error {
	_, err := api.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: ns, TaskToken: task.TaskToken, Identity: identity, WorkerInstanceKey: key, Commands: commands,
		DeploymentOptions: g.worker, VersioningBehavior: g.behavior(),
		StickyAttributes: &tq.StickyExecutionAttributes{WorkerTaskQueue: handoffSticky(key, g.q), ScheduleToStartTimeout: durationpb.New(time.Second)},
	})
	return err
}

func runGone(err error) bool { return status.Code(err) == codes.NotFound }

// Heartbeat every started attempt with its original token, and show that the
// tokens of failed attempts are dead. Listeners alternate by run.
func (g *runningGroup) beat(ctx context.Context, ns, phase string, apis []wf.WorkflowServiceClient) error {
	i, live, stale := 0, 0, 0
	for run, views := range g.views {
		api := apis[i%len(apis)]
		i++
		for id, v := range views {
			if !runHasToken(id) && !runIsRetry(id) {
				continue
			}
			r, err := api.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: ns, Identity: g.identity, TaskToken: g.tokens[run][id], Details: runPayload(phase)})
			if runIsRetry(id) {
				if !runGone(err) {
					return fmt.Errorf("failed attempt still accepts heartbeats run=%s activity=%s: %v", run, id, err)
				}
				stale++
				continue
			}
			if err != nil || r.CancelRequested != (id == runCanceling) || r.ActivityPaused || r.ActivityReset {
				return fmt.Errorf("original token heartbeat run=%s activity=%s %v: %v", run, id, r, err)
			}
			v.heartbeat = phase
			views[id] = v
			live++
		}
	}
	if err := g.check(ctx, ns, g.views, g.tokens, apis); err != nil {
		return err
	}
	fmt.Printf("Handoff running heartbeats phase=%q accepted=%d rejected_failed_attempts=%d\n", phase, live, stale)
	return nil
}

// Finish one started activity per run with its original token. A second use of
// the token must fail without another event.
func (g *runningGroup) settle(ctx context.Context, ns, id string, apis []wf.WorkflowServiceClient) error {
	send := func(api wf.WorkflowServiceClient, token []byte) error {
		if id != runCanceling {
			return g.complete(ctx, ns, api, token, g.identity, g.key)
		}
		_, err := api.RespondActivityTaskCanceled(ctx, &wf.RespondActivityTaskCanceledRequest{Namespace: ns, Identity: g.identity, TaskToken: token, DeploymentOptions: g.worker, Details: runPayload(g.key)})
		return err
	}
	i := 0
	for run := range g.runs {
		token := g.tokens[run][id]
		if err := send(apis[i%len(apis)], token); err != nil {
			return fmt.Errorf("original token %s run=%s: %w", id, run, err)
		}
		i++
		if err := send(apis[i%len(apis)], token); !runGone(err) {
			return fmt.Errorf("token reused %s run=%s: %v", id, run, err)
		}
		delete(g.views[run], id)
	}
	if err := g.check(ctx, ns, g.views, g.tokens, apis); err != nil {
		return err
	}
	fmt.Printf("Handoff running original token finished activity=%s runs=%d duplicates_rejected=%d\n", id, i, i)
	return nil
}

// A fresh session worker rebinds each run, receives the queued activities, and
// then receives each retry no earlier than its original schedule.
func (g *runningGroup) finish(ctx context.Context, ns string, first, peer wf.WorkflowServiceClient) error {
	key, count := uuid.NewString(), len(g.runs)
	identity, sticky := "fresh-"+g.key, handoffSticky(key, g.q)
	// Empty the normal activity queue first, so that no sticky poll takes from it.
	plain, err := g.takeAll(ctx, ns, peer, g.q, key, identity, 20*time.Second, runQueuedPlain)
	if err != nil {
		return err
	}
	if err := g.register(ctx, ns, peer, sticky, key, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	rebound := map[string]bool{}
	for range count {
		task, err := g.pollWorkflow(ctx, ns, peer, g.q, key, identity)
		if err != nil {
			return err
		}
		run := task.WorkflowExecution.RunId
		if rebound[run] {
			return fmt.Errorf("duplicate workflow task run=%s", run)
		}
		rebound[run] = true
		if err := g.respond(ctx, ns, first, task, key, identity); err != nil {
			return err
		}
	}
	held, err := g.takeAll(ctx, ns, peer, sticky, key, identity, 20*time.Second, runQueuedSession)
	if err != nil {
		return err
	}
	// Rebinding must not move a retry. Compare it again before it falls due.
	for run, ex := range g.runs {
		views, err := g.observe(ctx, ns, peer, ex)
		if err != nil {
			return err
		}
		for _, id := range []string{runRetrySession, runRetryPlain} {
			if views[id] != g.views[run][id] {
				return fmt.Errorf("rebind changed retry run=%s activity=%s %+v expected=%+v", run, id, views[id], g.views[run][id])
			}
		}
	}
	// This poll also keeps the worker live on its sticky queue until the timers fire.
	// Both kinds of retry fall due together, so it may receive either one.
	retries, forwarded := map[string]map[string]*wf.PollActivityTaskQueueResponse{runRetrySession: {}, runRetryPlain: {}}, 0
	collect := func(queue *tq.TaskQueue, limit time.Duration, until string) error {
		for len(retries[until]) < count {
			task, err := g.take(ctx, ns, peer, queue, key, identity, limit)
			if err != nil {
				return err
			}
			run := task.WorkflowExecution.RunId
			if retries[task.ActivityId] == nil || retries[task.ActivityId][run] != nil {
				return fmt.Errorf("unexpected or duplicate retry %s run=%s", task.ActivityId, run)
			}
			if queue == sticky && task.ActivityId == runRetryPlain {
				forwarded++
			}
			retries[task.ActivityId][run] = task
		}
		return nil
	}
	if err := collect(sticky, runBackoff+30*time.Second, runRetrySession); err != nil {
		return err
	}
	if err := collect(g.q, 30*time.Second, runRetryPlain); err != nil {
		return err
	}
	maps.Copy(held, plain)
	maps.Copy(held, retries)
	var latest time.Duration
	for id, byRun := range held {
		for run, task := range byRun {
			v := g.views[run][id]
			if task.Attempt != v.attempt || !runTime(task.CurrentAttemptScheduledTime).Equal(v.scheduled) || runText(task.HeartbeatDetails) != v.heartbeat {
				return fmt.Errorf("delivery changed run=%s activity=%s attempt=%d scheduled=%v heartbeat=%q expected=%+v", run, id, task.Attempt, runTime(task.CurrentAttemptScheduledTime), runText(task.HeartbeatDetails), v)
			}
			if runIsRetry(id) {
				late := runTime(task.StartedTime).Sub(v.next)
				if late < 0 {
					return fmt.Errorf("retry started early run=%s activity=%s by %s", run, id, -late)
				}
				latest = max(latest, late)
			}
		}
	}
	if err := g.register(ctx, ns, peer, sticky, key, enums.TASK_QUEUE_TYPE_WORKFLOW); err != nil {
		return err
	}
	// The first completion creates the last workflow task and the rest join it.
	for _, id := range []string{runQueuedSession, runQueuedPlain, runRetrySession, runRetryPlain} {
		for run := range g.runs {
			if err := g.complete(ctx, ns, first, held[id][run].TaskToken, identity, key); err != nil {
				return err
			}
		}
	}
	finished := map[string]bool{}
	for range count {
		task, err := g.pollWorkflow(ctx, ns, peer, sticky, key, identity)
		if err != nil {
			return err
		}
		ex := task.WorkflowExecution
		if finished[ex.RunId] {
			return fmt.Errorf("duplicate final workflow task run=%s", ex.RunId)
		}
		finished[ex.RunId] = true
		if err := g.respond(ctx, ns, first, task, key, identity, &cmd.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}); err != nil {
			return err
		}
		if err := g.checkHistory(ctx, ns, ex, key, first, peer); err != nil {
			return err
		}
	}
	if err := shutdownOK(ctx, peer, &wf.ShutdownWorkerRequest{
		Namespace: ns, Identity: identity, WorkerInstanceKey: key, TaskQueue: g.q.Name, StickyTaskQueue: key,
		WorkerHeartbeat: &workerpb.WorkerHeartbeat{WorkerInstanceKey: key, TaskQueue: g.q.Name, Status: enums.WORKER_STATUS_SHUTDOWN, SessionOptions: handoffSessionOptions()},
	}); err != nil {
		return err
	}
	fmt.Printf("Handoff running verified versioned=%t runs=%d retries=%d latest_retry_start=%s ordinary_from_sticky_poll=%d\n", g.worker != nil, len(finished), 2*len(finished), latest, forwarded)
	return nil
}

func (g *runningGroup) checkHistory(ctx context.Context, ns string, ex *common.WorkflowExecution, key string, first, peer wf.WorkflowServiceClient) error {
	h, err := fullLocalHistory(ctx, first, ns, ex)
	if err != nil {
		return err
	}
	other, err := fullLocalHistory(ctx, peer, ns, ex)
	if err != nil || !proto.Equal(h, other) {
		return fmt.Errorf("running history mismatch: %v", err)
	}
	var bindings []string
	events, ids, outcomes := map[enums.EventType]int{}, map[int64]string{}, map[string]string{}
	for _, e := range h.Events {
		events[e.EventType]++
		if a := e.GetWorkflowTaskStartedEventAttributes(); a != nil {
			bindings = append(bindings, a.GetSessionInfo().GetWorkerQueue())
		}
		if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
			if a.VersioningBehavior != g.behavior() || a.GetDeploymentVersion().GetBuildId() != g.worker.GetBuildId() || a.GetDeploymentVersion().GetDeploymentName() != g.worker.GetDeploymentName() {
				return fmt.Errorf("run=%s completed on %v %v", ex.RunId, a.VersioningBehavior, a.DeploymentVersion)
			}
		}
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
			ids[e.EventId] = a.ActivityId
		}
		if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
			attempt, message := int32(1), ""
			if runIsRetry(ids[a.ScheduledEventId]) {
				attempt, message = 2, "fixture failure"
			}
			if a.Attempt != attempt || a.GetLastFailure().GetMessage() != message {
				return fmt.Errorf("run=%s activity=%s started attempt=%d failure=%q", ex.RunId, ids[a.ScheduledEventId], a.Attempt, a.GetLastFailure().GetMessage())
			}
		}
		if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
			outcomes[ids[a.ScheduledEventId]] = "completed " + runText(a.Result)
		}
		if a := e.GetActivityTaskCanceledEventAttributes(); a != nil {
			outcomes[ids[a.ScheduledEventId]] = "canceled " + runText(a.Details)
		}
	}
	want := map[enums.EventType]int{
		enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED: 1, enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED: 1, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED: 1,
		enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED: 4, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED: 4, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED: 4,
		enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED: 8, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED: 8, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED: 7,
		enums.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED: 1, enums.EVENT_TYPE_ACTIVITY_TASK_CANCELED: 1,
	}
	wantOutcomes := map[string]string{
		runSeed: "completed " + g.key, runActivePlain: "completed " + g.key, runActiveSession: "completed " + g.key, runCanceling: "canceled " + g.key,
		runQueuedSession: "completed " + key, runQueuedPlain: "completed " + key, runRetrySession: "completed " + key, runRetryPlain: "completed " + key,
	}
	if !maps.Equal(events, want) || !maps.Equal(outcomes, wantOutcomes) || fmt.Sprint(bindings) != fmt.Sprint([]string{g.key, g.key, key, key}) {
		return fmt.Errorf("unexpected running history run=%s events=%v bindings=%v outcomes=%v", ex.RunId, events, bindings, outcomes)
	}
	return nil
}
