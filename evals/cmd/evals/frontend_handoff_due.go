package main

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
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
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	dueRuns = 24
	// Starts when attempt 1 fails, just before the shutdown. Both replacements
	// fit inside it and the retry falls due during the recovery.
	dueBackoff = 90 * time.Second
)

// A group is one retired worker key. In a retry group each run has an ordinary
// retry, and every second run also has a session retry. In a cancel group the
// retiring worker holds a started workflow task for each run. It cancels every
// activity by completing that task during the handoff.
type dueGroup struct {
	runningGroup
	cancel     bool
	order      []string // run IDs, in start order
	held       map[string][]byte
	scheduled  map[string]map[string]int64 // event IDs by run and activity
	deliveries int                         // activity tasks handed to a worker
}

func (g *dueGroup) name() string {
	return fmt.Sprintf("cancel=%t versioned=%t", g.cancel, g.worker != nil)
}

func (g *dueGroup) hasSessionRetry(run string) bool {
	return g.cancel || slices.Index(g.order, run)%2 == 0
}

func (g *dueGroup) schedule(id string) *cmd.Command {
	a := &cmd.ScheduleActivityTaskCommandAttributes{
		ActivityId: id, ActivityType: &common.ActivityType{Name: id}, TaskQueue: g.q,
		StartToCloseTimeout: durationpb.New(15 * time.Minute), ScheduleToCloseTimeout: durationpb.New(15 * time.Minute),
		RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(dueBackoff), MaximumInterval: durationpb.New(dueBackoff), BackoffCoefficient: 1, MaximumAttempts: 3},
	}
	if runHasToken(id) {
		a.HeartbeatTimeout = durationpb.New(5 * time.Minute)
	}
	if runIsSession(id) {
		a.SessionOptions = &session.ActivitySessionOptions{Placement: &session.ActivitySessionOptions_WorkflowSession{WorkflowSession: &emptypb.Empty{}}}
	}
	return &cmd.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}}
}

// Take n distinct activities and count the deliveries.
func (g *dueGroup) collect(ctx context.Context, ns string, api wf.WorkflowServiceClient, queue *tq.TaskQueue, key, identity string, limit time.Duration, n int) ([]*wf.PollActivityTaskQueueResponse, error) {
	var tasks []*wf.PollActivityTaskQueueResponse
	seen := map[string]bool{}
	for range n {
		task, err := g.take(ctx, ns, api, queue, key, identity, limit)
		if err != nil {
			return nil, fmt.Errorf("%s after %d of %d: %w", g.name(), len(tasks), n, err)
		}
		id := task.WorkflowExecution.RunId + task.ActivityId
		if seen[id] {
			return nil, fmt.Errorf("duplicate delivery %s run=%s", task.ActivityId, task.WorkflowExecution.RunId)
		}
		seen[id] = true
		tasks = append(tasks, task)
	}
	g.deliveries += n
	return tasks, nil
}

// Leave one started or queued workflow task per run on the worker's sticky queue.
func (g *dueGroup) prepare(ctx context.Context, ns string, first, peer wf.WorkflowServiceClient) error {
	key := uuid.NewString()
	g.identity, g.key, g.runs = key, key, map[string]*common.WorkflowExecution{}
	g.q = &tq.TaskQueue{Name: "due-" + key, Kind: enums.TASK_QUEUE_KIND_NORMAL}
	g.tokens, g.held, g.scheduled = map[string]map[string][]byte{}, map[string][]byte{}, map[string]map[string]int64{}
	sticky := handoffSticky(key, g.q)
	for range dueRuns {
		req := smokeStartRequest(ns)
		req.TaskQueue = g.q
		req.WorkflowExecutionTimeout = durationpb.New(16 * time.Minute)
		req.WorkflowTaskTimeout = durationpb.New(2 * time.Minute)
		if g.worker != nil {
			req.VersioningOverride = &workflow.VersioningOverride{Override: &workflow.VersioningOverride_Pinned{Pinned: &workflow.VersioningOverride_PinnedOverride{
				Behavior: workflow.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED,
				Version:  &deployment.WorkerDeploymentVersion{DeploymentName: g.worker.DeploymentName, BuildId: g.worker.BuildId},
			}}}
		}
		var r *wf.StartWorkflowExecutionResponse
		var err error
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
		g.order = append(g.order, r.RunId)
	}
	step := func(queue *tq.TaskQueue, commands func(string) []*cmd.Command) error {
		for range dueRuns {
			task, err := g.pollWorkflow(ctx, ns, peer, queue, key, g.identity)
			if err != nil {
				return err
			}
			if err := g.respond(ctx, ns, first, task, key, g.identity, commands(task.WorkflowExecution.RunId)...); err != nil {
				return err
			}
		}
		return nil
	}
	if err := g.register(ctx, ns, peer, sticky, key, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	if err := step(g.q, func(run string) []*cmd.Command {
		ids := []string{runActiveSession, runRetryPlain}
		if g.hasSessionRetry(run) {
			ids = append(ids, runRetrySession)
		}
		if g.cancel {
			ids = append(ids, runSeed, runActivePlain, runCanceling)
		}
		var list []*cmd.Command
		for _, id := range ids {
			list = append(list, g.schedule(id))
		}
		return list
	}); err != nil {
		return err
	}
	plain, sessions := dueRuns, dueRuns+dueRuns/2
	if g.cancel {
		plain, sessions = 3*dueRuns, 3*dueRuns
	}
	tasks, err := g.collect(ctx, ns, peer, g.q, key, g.identity, 20*time.Second, plain)
	if err != nil {
		return err
	}
	more, err := g.collect(ctx, ns, peer, sticky, key, g.identity, 20*time.Second, sessions)
	if err != nil {
		return err
	}
	for _, task := range append(tasks, more...) {
		if task.Attempt != 1 {
			return fmt.Errorf("first delivery of %s attempt=%d", task.ActivityId, task.Attempt)
		}
		g.tokens[task.WorkflowExecution.RunId][task.ActivityId] = task.TaskToken
	}
	if err := g.register(ctx, ns, peer, sticky, key, enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	if g.cancel {
		for run := range g.runs {
			if err := g.complete(ctx, ns, first, g.tokens[run][runSeed], g.identity, key); err != nil {
				return err
			}
		}
		if err := step(sticky, func(string) []*cmd.Command {
			return []*cmd.Command{g.schedule(runQueuedSession), g.schedule(runQueuedPlain)}
		}); err != nil {
			return err
		}
	}
	for _, run := range g.order {
		if _, err := first.SignalWorkflowExecution(ctx, &wf.SignalWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: g.runs[run], RequestId: uuid.NewString(), SignalName: "drain"}); err != nil {
			return err
		}
	}
	g.req = &wf.ShutdownWorkerRequest{
		Namespace: ns, Identity: g.identity, WorkerInstanceKey: key, TaskQueue: g.q.Name, StickyTaskQueue: key,
		WorkerHeartbeat: &workerpb.WorkerHeartbeat{WorkerInstanceKey: key, TaskQueue: g.q.Name, Status: enums.WORKER_STATUS_SHUTDOWN, SessionOptions: handoffSessionOptions()},
	}
	return nil
}

// Hold the cancel group's workflow tasks, then fail each retry's first attempt
// so that its real backoff timer starts now.
func (g *dueGroup) arm(ctx context.Context, ns string, first, peer wf.WorkflowServiceClient) error {
	if g.cancel {
		for range dueRuns {
			task, err := g.pollWorkflow(ctx, ns, peer, handoffSticky(g.key, g.q), g.key, g.identity)
			if err != nil {
				return err
			}
			run := task.WorkflowExecution.RunId
			if g.held[run] != nil {
				return fmt.Errorf("duplicate held workflow task run=%s", run)
			}
			g.held[run], g.scheduled[run] = task.TaskToken, map[string]int64{}
			h, err := fullLocalHistory(ctx, first, ns, task.WorkflowExecution)
			if err != nil {
				return err
			}
			for _, e := range h.Events {
				if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
					g.scheduled[run][a.ActivityId] = e.EventId
				}
			}
		}
	}
	for _, run := range g.order {
		for id, token := range g.tokens[run] {
			if !runIsRetry(id) {
				continue
			}
			if _, err := first.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: ns, Identity: g.identity, TaskToken: token, Details: runPayload("before failure")}); err != nil {
				return err
			}
			if err := g.fail(ctx, ns, first, token); err != nil {
				return err
			}
		}
	}
	g.views = runningManifest{}
	for run, ex := range g.runs {
		views, err := g.observe(ctx, ns, first, ex)
		if err != nil {
			return err
		}
		want := 2
		if g.cancel {
			want = 7
		} else if g.hasSessionRetry(run) {
			want = 3
		}
		if len(views) != want {
			return fmt.Errorf("run=%s has %d pending activities, expected %d", run, len(views), want)
		}
		for id, v := range views {
			wait := v.next.Sub(v.finished)
			ok := v.attempt == 1 && v.next.IsZero() && v.failure == ""
			switch {
			case runIsRetry(id):
				ok = v.state == enums.PENDING_ACTIVITY_STATE_SCHEDULED && v.attempt == 2 && v.started.IsZero() && v.failure == "fixture failure" &&
					v.heartbeat == "before failure" && v.scheduled.Equal(v.next) && wait > dueBackoff-time.Second && wait < dueBackoff+time.Second
			case runHasToken(id):
				ok = ok && v.state == enums.PENDING_ACTIVITY_STATE_STARTED && !v.started.IsZero()
			default:
				ok = ok && v.state == enums.PENDING_ACTIVITY_STATE_SCHEDULED && v.started.IsZero()
			}
			if !ok {
				return fmt.Errorf("run=%s activity %s is not in its expected state: %+v", run, id, v)
			}
		}
		g.views[run] = views
	}
	return nil
}

func (g *dueGroup) fail(ctx context.Context, ns string, api wf.WorkflowServiceClient, token []byte) error {
	_, err := api.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{
		Namespace: ns, Identity: g.identity, TaskToken: token, DeploymentOptions: g.worker,
		Failure: &failure.Failure{Message: "fixture failure", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "fixture"}}},
	})
	return err
}

func (g *dueGroup) canceled(ctx context.Context, ns string, api wf.WorkflowServiceClient, token []byte) error {
	_, err := api.RespondActivityTaskCanceled(ctx, &wf.RespondActivityTaskCanceledRequest{Namespace: ns, Identity: g.identity, TaskToken: token, DeploymentOptions: g.worker, Details: runPayload(g.key)})
	return err
}

// The bound runs, read from SQL without loading a queue or a run. Unlike the
// guard's read, this allows the started workflow tasks of a cancel group.
func (g *dueGroup) bound(ctx context.Context, db *sql.DB, nsID uuid.UUID) (map[string]bool, error) {
	query := memberSQL("SELECT data FROM executions WHERE namespace_id=? AND workflow_id=? AND run_id=?")
	got := map[string]bool{}
	for run, ex := range g.runs {
		id := uuid.MustParse(run)
		var raw []byte
		if err := db.QueryRowContext(ctx, query, nsID[:], ex.WorkflowId, id[:]).Scan(&raw); err != nil {
			return nil, err
		}
		var info persistence.WorkflowExecutionInfo
		if err := proto.Unmarshal(raw, &info); err != nil {
			return nil, err
		}
		if info.SessionState != nil {
			if info.StickyTaskQueue != g.key {
				return nil, fmt.Errorf("run=%s bound to %q", run, info.StickyTaskQueue)
			}
			got[run] = true
		}
	}
	return got, nil
}

// The old token of a failed attempt must be dead for every kind of answer.
// Every one tries a completion, and the other answers take turns.
func (g *dueGroup) stale(ctx context.Context, ns, run, id string, turn int, apis []wf.WorkflowServiceClient) error {
	token, api := g.tokens[run][id], apis[turn%len(apis)]
	if err := g.complete(ctx, ns, api, token, g.identity, "stale"); !runGone(err) {
		return fmt.Errorf("failed attempt completed run=%s activity=%s: %v", run, id, err)
	}
	var err error
	switch turn / len(apis) % 3 {
	case 0:
		err = g.fail(ctx, ns, api, token)
	case 1:
		err = g.canceled(ctx, ns, api, token)
	default:
		_, err = api.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: ns, Identity: g.identity, TaskToken: token, Details: runPayload("stale")})
	}
	if !runGone(err) {
		return fmt.Errorf("failed attempt answered turn=%d run=%s activity=%s: %v", turn, run, id, err)
	}
	return nil
}

// Heartbeat started attempts with their original tokens, try every failed
// attempt's token, and require that nothing else changed.
func (g *dueGroup) probe(ctx context.Context, ns, phase string, apis []wf.WorkflowServiceClient) error {
	live, canceling, stale := 0, 0, 0
	for i, run := range g.order {
		for id, v := range g.views[run] {
			if !runHasToken(id) {
				continue
			}
			r, err := apis[i%len(apis)].RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: ns, Identity: g.identity, TaskToken: g.tokens[run][id], Details: runPayload(phase)})
			requested := v.state == enums.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED
			if err != nil || r.CancelRequested != requested || r.ActivityPaused || r.ActivityReset {
				return fmt.Errorf("original token heartbeat run=%s activity=%s %v: %v", run, id, r, err)
			}
			v.heartbeat = phase
			g.views[run][id] = v
			live++
			if requested {
				canceling++
			}
		}
		for id := range g.tokens[run] {
			if runIsRetry(id) {
				if err := g.stale(ctx, ns, run, id, i, apis); err != nil {
					return err
				}
				stale++
			}
		}
	}
	if err := g.check(ctx, ns, g.views, g.tokens, apis); err != nil {
		return err
	}
	fmt.Printf("Handoff due probe phase=%q %s heartbeats=%d cancel_seen=%d stale_tokens_rejected=%d\n", phase, g.name(), live, canceling, stale)
	return nil
}

// The retiring worker completes its held workflow tasks with a cancellation for
// every activity. It gives no sticky queue, because its cache is going away.
func (g *dueGroup) requestCancels(ctx context.Context, ns string, api wf.WorkflowServiceClient, runs []string) error {
	ids := []string{runQueuedSession, runQueuedPlain, runRetrySession, runRetryPlain, runActiveSession, runActivePlain, runCanceling}
	for _, run := range runs {
		var list []*cmd.Command
		for _, id := range ids {
			list = append(list, &cmd.Command{CommandType: enums.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK, Attributes: &cmd.Command_RequestCancelActivityTaskCommandAttributes{
				RequestCancelActivityTaskCommandAttributes: &cmd.RequestCancelActivityTaskCommandAttributes{ScheduledEventId: g.scheduled[run][id]},
			}})
		}
		if _, err := api.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: ns, TaskToken: g.held[run], Identity: g.identity, WorkerInstanceKey: g.key, Commands: list,
			DeploymentOptions: g.worker, VersioningBehavior: g.behavior(),
		}); err != nil {
			return fmt.Errorf("held workflow task run=%s: %w", run, err)
		}
		delete(g.held, run)
		for _, id := range ids {
			if v := g.views[run][id]; runHasToken(id) {
				v.state = enums.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED
				g.views[run][id] = v
			} else {
				delete(g.views[run], id)
			}
		}
	}
	return nil
}

// Close a started activity with its original token, once.
func (g *dueGroup) settleOnce(ctx context.Context, ns, id string, apis []wf.WorkflowServiceClient, send func(wf.WorkflowServiceClient, []byte) error) error {
	for i, run := range g.order {
		token := g.tokens[run][id]
		if err := send(apis[i%len(apis)], token); err != nil {
			return fmt.Errorf("original token %s run=%s: %w", id, run, err)
		}
		if err := send(apis[(i+1)%len(apis)], token); !runGone(err) {
			return fmt.Errorf("token reused %s run=%s: %v", id, run, err)
		}
		delete(g.views[run], id)
	}
	return g.check(ctx, ns, g.views, g.tokens, apis)
}

// Verify one retry delivery, then complete it. The first attempt's token must be
// dead while attempt 2 runs and after it completes.
func (g *dueGroup) finishRetry(ctx context.Context, ns string, task *wf.PollActivityTaskQueueResponse, due time.Time, turn int, apis []wf.WorkflowServiceClient) (time.Duration, error) {
	run, id := task.WorkflowExecution.RunId, task.ActivityId
	late := runTime(task.StartedTime).Sub(due)
	if !runIsRetry(id) || task.Attempt != 2 || !runTime(task.CurrentAttemptScheduledTime).Equal(due) || late < 0 || runText(task.HeartbeatDetails) != "before failure" {
		return 0, fmt.Errorf("unexpected retry run=%s activity=%s attempt=%d scheduled=%v started=%v due=%v", run, id, task.Attempt, runTime(task.CurrentAttemptScheduledTime), runTime(task.StartedTime), due)
	}
	if err := g.stale(ctx, ns, run, id, turn, apis); err != nil {
		return 0, err
	}
	if err := g.complete(ctx, ns, apis[turn%len(apis)], task.TaskToken, g.identity, "attempt 2"); err != nil {
		return 0, fmt.Errorf("retry completion run=%s activity=%s: %w", run, id, err)
	}
	return late, g.stale(ctx, ns, run, id, turn+1, apis)
}

// A fresh session worker takes over. It must receive the session retries that
// waited for a binding and none of the canceled activities.
func (g *dueGroup) finish(ctx context.Context, ns string, due map[string]time.Time, first, peer wf.WorkflowServiceClient) error {
	key := uuid.NewString()
	identity, sticky := "fresh-"+g.key, handoffSticky(key, g.q)
	if err := g.register(ctx, ns, peer, sticky, key, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	final := map[string]*wf.PollWorkflowTaskQueueResponse{}
	again := 0
	for range dueRuns {
		task, err := g.pollWorkflow(ctx, ns, peer, g.q, key, identity)
		if err != nil {
			return err
		}
		run := task.WorkflowExecution.RunId
		if final[run] != nil {
			return fmt.Errorf("duplicate workflow task run=%s", run)
		}
		final[run] = task
		if !g.cancel && g.hasSessionRetry(run) {
			again++
			if err := g.respond(ctx, ns, first, task, key, identity); err != nil {
				return err
			}
		}
	}
	retries, err := g.collect(ctx, ns, peer, sticky, key, identity, 20*time.Second, again)
	if err != nil {
		return err
	}
	// Nothing else may arrive, including stale copies of canceled activities.
	if err := g.register(ctx, ns, peer, g.q, key, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	if err := g.register(ctx, ns, peer, sticky, key, enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	for i, task := range retries {
		run := task.WorkflowExecution.RunId
		if task.ActivityId != runRetrySession {
			return fmt.Errorf("unexpected session delivery %s run=%s", task.ActivityId, run)
		}
		if _, err := g.finishRetry(ctx, ns, task, due[run], i, []wf.WorkflowServiceClient{first, peer}); err != nil {
			return err
		}
	}
	for range retries {
		task, err := g.pollWorkflow(ctx, ns, peer, sticky, key, identity)
		if err != nil {
			return err
		}
		final[task.WorkflowExecution.RunId] = task
	}
	events := map[string]int{}
	for run, task := range final {
		if err := g.respond(ctx, ns, first, task, key, identity, &cmd.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}); err != nil {
			return fmt.Errorf("final workflow task run=%s: %w", run, err)
		}
		if err := g.checkHistory(ctx, ns, run, key, events, first, peer); err != nil {
			return err
		}
	}
	if err := shutdownOK(ctx, peer, &wf.ShutdownWorkerRequest{
		Namespace: ns, Identity: identity, WorkerInstanceKey: key, TaskQueue: g.q.Name, StickyTaskQueue: key,
		WorkerHeartbeat: &workerpb.WorkerHeartbeat{WorkerInstanceKey: key, TaskQueue: g.q.Name, Status: enums.WORKER_STATUS_SHUTDOWN, SessionOptions: handoffSessionOptions()},
	}); err != nil {
		return err
	}
	fmt.Printf("Handoff due verified %s runs=%d deliveries=%d started_events=%d terminal_events=%d\n", g.name(), len(final), g.deliveries, events["started"], events["terminal"])
	return nil
}

func (g *dueGroup) checkHistory(ctx context.Context, ns, run, key string, total map[string]int, first, peer wf.WorkflowServiceClient) error {
	h, err := fullLocalHistory(ctx, first, ns, g.runs[run])
	if err != nil {
		return err
	}
	other, err := fullLocalHistory(ctx, peer, ns, g.runs[run])
	if err != nil || !proto.Equal(h, other) {
		return fmt.Errorf("due history mismatch: %v", err)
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
				return fmt.Errorf("run=%s completed on %v %v", run, a.VersioningBehavior, a.DeploymentVersion)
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
				return fmt.Errorf("run=%s activity=%s started attempt=%d failure=%q", run, ids[a.ScheduledEventId], a.Attempt, a.GetLastFailure().GetMessage())
			}
		}
		if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
			outcomes[ids[a.ScheduledEventId]] = "completed " + runText(a.Result)
		}
		if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
			outcomes[ids[a.ScheduledEventId]] = "failed " + a.GetFailure().GetMessage()
		}
		if a := e.GetActivityTaskCanceledEventAttributes(); a != nil {
			if a.StartedEventId == 0 {
				outcomes[ids[a.ScheduledEventId]] = "canceled before start"
			} else {
				outcomes[ids[a.ScheduledEventId]] = "canceled " + runText(a.Details)
			}
		}
	}
	tasks, started := 2, 2
	want := map[enums.EventType]int{
		enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED: 1, enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED: 1, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED: 1,
	}
	wantBindings := []string{g.key, key}
	wantOutcomes := map[string]string{runActiveSession: "completed " + g.key, runRetryPlain: "completed attempt 2"}
	if g.cancel {
		tasks, started, wantBindings = 4, 4, []string{g.key, g.key, g.key, key}
		wantOutcomes = map[string]string{
			runSeed: "completed " + g.key, runActivePlain: "completed " + g.key, runActiveSession: "canceled " + g.key, runCanceling: "failed fixture failure",
			runQueuedSession: "canceled before start", runQueuedPlain: "canceled before start", runRetrySession: "canceled before start", runRetryPlain: "canceled before start",
		}
		want[enums.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED] = 7
		want[enums.EVENT_TYPE_ACTIVITY_TASK_CANCELED] = 5
		want[enums.EVENT_TYPE_ACTIVITY_TASK_FAILED] = 1
		want[enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED] = 2
	} else {
		if g.hasSessionRetry(run) {
			tasks, started, wantBindings = 3, 3, []string{g.key, key, key}
			wantOutcomes[runRetrySession] = "completed attempt 2"
		}
		want[enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED] = started
	}
	want[enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED] = tasks
	want[enums.EVENT_TYPE_WORKFLOW_TASK_STARTED] = tasks
	want[enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED] = tasks
	want[enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED] = len(wantOutcomes)
	want[enums.EVENT_TYPE_ACTIVITY_TASK_STARTED] = started
	if !maps.Equal(events, want) || !maps.Equal(outcomes, wantOutcomes) || !slices.Equal(bindings, wantBindings) {
		return fmt.Errorf("unexpected due history %s run=%s events=%v bindings=%v outcomes=%v", g.name(), run, events, bindings, outcomes)
	}
	total["started"] += started
	total["terminal"] += len(outcomes)
	return nil
}
