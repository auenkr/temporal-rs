package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	workerpb "go.temporal.io/api/worker/v1"
	workflow "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	offRuns  = 24
	offFirst = 0 // the first replaced service is offline
	offGap   = 1 // between the replacements, with both services up
	offLast  = 2 // the second replaced service is offline
	offAfter = 3 // after both replacements
)

var (
	offSlots = []string{"first offline", "between", "second offline", "after"}
	// Backoff from the first failure. A last attempt in the gap is retried with
	// the same backoff, by the owners of that moment, and falls due after both.
	offBackoffs = []time.Duration{40 * time.Second, 62 * time.Second, 82 * time.Second}
	offPlain    = []string{"retry-first", "retry-between", "retry-last"}
)

// One activity whose first attempt failed. due, attempt and token belong to the
// next delivery and to the attempt that failed before it.
type offlineRetry struct {
	run, id  string
	slot     int
	exhaust  bool
	due      time.Time
	attempt  int32
	token    []byte
	armed    runningView
	done     bool
	dropped  bool // the workflow closed before the retry fell due
	attempts int32
}

type offlineDelivery struct {
	slot                  int
	due, started, arrived time.Time
}

// A group is one worker key. In a stranded group the session worker retires with
// an interrupted drain. Each run has an ordinary retry in every slot and a
// started session activity. In a live group the worker keeps its session, as a
// replacement worker would, and each run has one session retry.
type offlineGroup struct {
	dueGroup
	live    bool
	list    []*offlineRetry
	mu      sync.Mutex // the fields below, which the worker loops share
	failed  error
	got     []offlineDelivery
	dead    int
	outages map[codes.Code]int
	closed  map[string]bool
	rebinds []int
	expired int // sticky tasks that no poll took in time
}

func (g *offlineGroup) name() string {
	return fmt.Sprintf("live=%t versioned=%t", g.live, g.worker != nil)
}

func (g *offlineGroup) cancels(run string) bool {
	i := slices.Index(g.order, run)
	if g.live {
		return i%4 == 3
	}
	return i%4 >= 2
}

func (g *offlineGroup) plan(run string) []*offlineRetry {
	i := slices.Index(g.order, run)
	if !g.live {
		var list []*offlineRetry
		for slot, id := range offPlain {
			list = append(list, &offlineRetry{run: run, id: id, slot: slot, exhaust: i%2 == 1})
		}
		return list
	}
	if g.cancels(run) {
		return []*offlineRetry{{run: run, id: runRetrySession, slot: offLast}}
	}
	return []*offlineRetry{{run: run, id: runRetrySession, slot: i % 4, exhaust: i/4%2 == 1}}
}

// The exhausted ones in the gap get a third attempt, so that one real backoff is
// created after the first replacement and fires after the second.
func (r *offlineRetry) limit() int32 {
	if r.exhaust && r.slot != offGap {
		return 2
	}
	return 3
}

func (g *offlineGroup) command(r *offlineRetry) *cmd.Command {
	c := g.schedule(r.id)
	p := c.GetScheduleActivityTaskCommandAttributes().RetryPolicy
	p.InitialInterval, p.MaximumInterval = durationpb.New(offBackoffs[r.slot]), durationpb.New(offBackoffs[r.slot])
	p.MaximumAttempts = r.limit()
	return c
}

func (g *offlineGroup) find(run, id string) *offlineRetry {
	for _, r := range g.list {
		if r.run == run && r.id == id {
			return r
		}
	}
	return nil
}

func (g *offlineGroup) start(ctx context.Context, ns string, first, peer wf.WorkflowServiceClient) error {
	key := uuid.NewString()
	g.identity, g.key, g.runs = key, key, map[string]*common.WorkflowExecution{}
	g.q = &tq.TaskQueue{Name: "offline-" + key, Kind: enums.TASK_QUEUE_KIND_NORMAL}
	g.tokens, g.views = map[string]map[string][]byte{}, runningManifest{}
	g.outages, g.closed = map[codes.Code]int{}, map[string]bool{}
	for range offRuns {
		req := smokeStartRequest(ns)
		req.TaskQueue = g.q
		req.WorkflowExecutionTimeout = durationpb.New(16 * time.Minute)
		req.WorkflowTaskTimeout = durationpb.New(2 * time.Minute)
		start := first.StartWorkflowExecution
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
			r, err = start(ctx, req)
		}
		if err != nil {
			return err
		}
		g.runs[r.RunId] = &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: r.RunId}
		g.tokens[r.RunId] = map[string][]byte{}
		g.order = append(g.order, r.RunId)
	}
	for _, run := range g.order {
		g.list = append(g.list, g.plan(run)...)
	}
	g.req = &wf.ShutdownWorkerRequest{
		Namespace: ns, Identity: g.identity, WorkerInstanceKey: key, TaskQueue: g.q.Name, StickyTaskQueue: key,
		WorkerHeartbeat: &workerpb.WorkerHeartbeat{WorkerInstanceKey: key, TaskQueue: g.q.Name, Status: enums.WORKER_STATUS_SHUTDOWN, SessionOptions: handoffSessionOptions()},
	}
	return g.register(ctx, ns, peer, handoffSticky(key, g.q), key, enums.TASK_QUEUE_TYPE_ACTIVITY)
}

// Bind every run of a stranded group and take the first attempts.
func (g *offlineGroup) bind(ctx context.Context, ns string, first, peer wf.WorkflowServiceClient) error {
	sticky := handoffSticky(g.key, g.q)
	for range offRuns {
		task, err := g.pollWorkflow(ctx, ns, peer, g.q, g.key, g.identity)
		if err != nil {
			return err
		}
		list := []*cmd.Command{g.schedule(runActiveSession)}
		for _, id := range offPlain {
			list = append(list, g.command(g.find(task.WorkflowExecution.RunId, id)))
		}
		if err := g.respond(ctx, ns, first, task, g.key, g.identity, list...); err != nil {
			return err
		}
	}
	// Ordinary tasks first, because a sticky poll could take them too.
	tasks, err := g.collect(ctx, ns, peer, g.q, g.key, g.identity, 20*time.Second, offRuns*len(offPlain))
	if err != nil {
		return err
	}
	more, err := g.collect(ctx, ns, peer, sticky, g.key, g.identity, 20*time.Second, offRuns)
	if err != nil {
		return err
	}
	for _, task := range append(tasks, more...) {
		if task.Attempt != 1 {
			return fmt.Errorf("first delivery of %s attempt=%d", task.ActivityId, task.Attempt)
		}
		g.tokens[task.WorkflowExecution.RunId][task.ActivityId] = task.TaskToken
	}
	if err := g.register(ctx, ns, peer, sticky, g.key, enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	for _, run := range g.order {
		if err := g.signal(ctx, ns, first, run, "drain"); err != nil {
			return err
		}
	}
	return nil
}

func (g *offlineGroup) signal(ctx context.Context, ns string, api wf.WorkflowServiceClient, run, name string) error {
	_, err := api.SignalWorkflowExecution(ctx, &wf.SignalWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: g.runs[run], RequestId: uuid.NewString(), SignalName: name})
	return err
}

// Fail the first attempts, which starts the real timers.
func (g *offlineGroup) arm(ctx context.Context, ns string, first wf.WorkflowServiceClient) error {
	for _, r := range g.list {
		token := g.tokens[r.run][r.id]
		if _, err := first.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: ns, Identity: g.identity, TaskToken: token, Details: runPayload("before failure")}); err != nil {
			return err
		}
		if err := g.fail(ctx, ns, first, token); err != nil {
			return err
		}
	}
	for _, run := range g.order {
		views, err := g.observe(ctx, ns, first, g.runs[run])
		if err != nil {
			return err
		}
		g.views[run] = map[string]runningView{}
		if !g.live {
			v := views[runActiveSession]
			if len(views) != 1+len(offPlain) || v.state != enums.PENDING_ACTIVITY_STATE_STARTED || v.attempt != 1 {
				return fmt.Errorf("unexpected activities run=%s %+v", run, views)
			}
			g.views[run][runActiveSession] = v
		} else if len(views) != 1 {
			return fmt.Errorf("unexpected activities run=%s %+v", run, views)
		}
		g.mu.Lock()
		for _, r := range g.list {
			if r.run == run && err == nil {
				err = r.rearm(views[r.id], 2, g.tokens[run][r.id])
				r.armed = views[r.id]
			}
		}
		g.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// Record the next real deadline after a failure.
func (r *offlineRetry) rearm(v runningView, attempt int32, token []byte) error {
	wait := v.next.Sub(v.finished)
	if v.state != enums.PENDING_ACTIVITY_STATE_SCHEDULED || v.attempt != attempt || !v.started.IsZero() || v.failure != "fixture failure" ||
		v.heartbeat != "before failure" || !v.scheduled.Equal(v.next) || wait < offBackoffs[r.slot]-time.Second || wait > offBackoffs[r.slot]+time.Second {
		return fmt.Errorf("run=%s activity %s is not backing off for attempt %d: %+v", r.run, r.id, attempt, v)
	}
	r.due, r.attempt, r.token = v.next, attempt, token
	return nil
}

func (g *offlineGroup) deadlines(slot int) (earliest, latest time.Time) {
	for _, r := range g.list {
		if r.slot != slot {
			continue
		}
		if earliest.IsZero() || r.armed.next.Before(earliest) {
			earliest = r.armed.next
		}
		if r.armed.next.After(latest) {
			latest = r.armed.next
		}
	}
	return earliest, latest
}

func (g *offlineGroup) failure(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.failed = errors.Join(g.failed, fmt.Errorf("worker %s: %w", g.name(), err))
}

// Poll as one worker thread would, also while a service is offline. Tasks are
// handled aside, so that slow handling does not look like a late delivery.
func (g *offlineGroup) serve(ctx context.Context, wait *sync.WaitGroup, poll func(context.Context) (func() error, error)) {
	for ctx.Err() == nil {
		call, stop := context.WithTimeout(ctx, 50*time.Second)
		work, err := poll(call)
		stop()
		if ctx.Err() != nil {
			return
		}
		switch code := status.Code(err); code {
		case codes.OK:
			if work != nil {
				wait.Go(func() {
					if err := work(); err != nil && ctx.Err() == nil {
						g.failure(err)
					}
				})
			}
		case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
			g.mu.Lock()
			g.outages[code]++
			g.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-time.After(200 * time.Millisecond):
			}
		default:
			g.failure(err)
			return
		}
	}
}

// The group's only pollers. A stranded group has an ordinary activity worker,
// and a live group has a session worker with its three usual polls.
func (g *offlineGroup) work(ctx context.Context, ns string, wait *sync.WaitGroup, apis []wf.WorkflowServiceClient) {
	peer, key, identity := apis[1], g.key, g.identity
	sticky := handoffSticky(g.key, g.q)
	if !g.live {
		key, identity, sticky = uuid.NewString(), "ordinary-"+g.key, nil
	}
	activities := func(queue *tq.TaskQueue) func(context.Context) (func() error, error) {
		req := &wf.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: identity, WorkerInstanceKey: key, DeploymentOptions: g.worker}
		if queue.Kind == enums.TASK_QUEUE_KIND_STICKY {
			req.SessionOptions = handoffSessionOptions()
		}
		return func(call context.Context) (func() error, error) {
			task, err := peer.PollActivityTaskQueue(call, req)
			if err != nil || len(task.GetTaskToken()) == 0 {
				return nil, err
			}
			return func() error { return g.deliver(ctx, ns, task, time.Now(), apis) }, nil
		}
	}
	workflows := func(queue *tq.TaskQueue) func(context.Context) (func() error, error) {
		return func(call context.Context) (func() error, error) {
			task, err := peer.PollWorkflowTaskQueue(call, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: identity, WorkerInstanceKey: key, SessionOptions: handoffSessionOptions(), DeploymentOptions: g.worker})
			if err != nil || len(task.GetTaskToken()) == 0 {
				return nil, err
			}
			return func() error { return g.decide(ctx, ns, task, apis) }, nil
		}
	}
	if !g.live {
		wait.Go(func() { g.serve(ctx, wait, activities(g.q)) })
		return
	}
	wait.Go(func() { g.serve(ctx, wait, activities(sticky)) })
	wait.Go(func() { g.serve(ctx, wait, workflows(sticky)) })
	wait.Go(func() { g.serve(ctx, wait, workflows(g.q)) })
}

// The live worker's workflow code: run one activity, then close.
func (g *offlineGroup) decide(ctx context.Context, ns string, task *wf.PollWorkflowTaskQueueResponse, apis []wf.WorkflowServiceClient) error {
	run := task.WorkflowExecution.RunId
	if ex := g.runs[run]; ex == nil || !proto.Equal(ex, task.WorkflowExecution) {
		return fmt.Errorf("unexpected workflow task %v", task.WorkflowExecution)
	}
	h, err := fullLocalHistory(ctx, apis[0], ns, task.WorkflowExecution)
	if err != nil {
		return err
	}
	list, closing := []*cmd.Command{g.command(g.find(run, runRetrySession))}, false
	for _, e := range h.Events {
		switch e.EventType {
		case enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
			list = nil
		case enums.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, enums.EVENT_TYPE_ACTIVITY_TASK_FAILED:
			list, closing = []*cmd.Command{g.closing(run)}, true
		}
	}
	if err := g.respond(ctx, ns, apis[0], task, g.key, g.identity, list...); err != nil {
		return fmt.Errorf("workflow task run=%s closing=%t: %w", run, closing, err)
	}
	if closing {
		g.mu.Lock()
		g.closed[run] = true
		g.mu.Unlock()
	}
	return nil
}

func (g *offlineGroup) closing(run string) *cmd.Command {
	if g.cancels(run) {
		return &cmd.Command{CommandType: enums.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CancelWorkflowExecutionCommandAttributes{CancelWorkflowExecutionCommandAttributes: &cmd.CancelWorkflowExecutionCommandAttributes{Details: runPayload("canceled by " + g.key)}}}
	}
	return &cmd.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}
}

// Every kind of answer with this token must be refused.
func (g *offlineGroup) refused(ctx context.Context, ns, what string, token []byte, turn int, apis []wf.WorkflowServiceClient) error {
	api := apis[turn%len(apis)]
	_, beat := api.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: ns, Identity: g.identity, TaskToken: token, Details: runPayload("stale")})
	for i, err := range []error{g.complete(ctx, ns, api, token, g.identity, "stale"), g.fail(ctx, ns, api, token), g.canceled(ctx, ns, api, token), beat} {
		if !runGone(err) {
			return fmt.Errorf("%s: dead token accepted answer=%d: %v", what, i, err)
		}
	}
	g.mu.Lock()
	g.dead++
	g.mu.Unlock()
	return nil
}

// Handle one activity delivery. The result goes back at once.
func (g *offlineGroup) deliver(ctx context.Context, ns string, task *wf.PollActivityTaskQueueResponse, arrived time.Time, apis []wf.WorkflowServiceClient) error {
	run, id := task.WorkflowExecution.GetRunId(), task.ActivityId
	r := g.find(run, id)
	if r == nil {
		return fmt.Errorf("unexpected delivery %s run=%s", id, run)
	}
	g.mu.Lock()
	g.deliveries++
	turn, want, due, old, over := g.deliveries, r.attempt, r.due, r.token, r.done || r.dropped
	if want == 0 && g.tokens[run][id] == nil {
		g.tokens[run][id] = task.TaskToken
		g.mu.Unlock()
		if task.Attempt != 1 {
			return fmt.Errorf("first delivery of %s attempt=%d", id, task.Attempt)
		}
		return nil
	}
	slot := r.slot
	if want == 3 {
		slot = offAfter
	}
	started := runTime(task.StartedTime)
	g.got = append(g.got, offlineDelivery{slot, due, started, arrived})
	g.mu.Unlock()
	what := fmt.Sprintf("run=%s activity=%s attempt=%d", run, id, task.Attempt)
	if over || task.Attempt != want || started.Before(due) || !runTime(task.CurrentAttemptScheduledTime).Equal(due) || runText(task.HeartbeatDetails) != "before failure" {
		return fmt.Errorf("unexpected retry %s expected=%d over=%t scheduled=%v started=%v due=%v heartbeat=%q", what, want, over, runTime(task.CurrentAttemptScheduledTime), started, due, runText(task.HeartbeatDetails))
	}
	if err := g.refused(ctx, ns, what+" while running", old, turn, apis); err != nil {
		return err
	}
	api, final := apis[turn%len(apis)], !r.exhaust || want == r.limit()
	var err error
	if r.exhaust {
		err = g.fail(ctx, ns, api, task.TaskToken)
	} else {
		err = g.complete(ctx, ns, api, task.TaskToken, g.identity, fmt.Sprintf("attempt %d", want))
	}
	if err != nil {
		return fmt.Errorf("answer %s: %w", what, err)
	}
	for _, token := range [][]byte{old, task.TaskToken} {
		if err := g.refused(ctx, ns, what+" after answer", token, turn+1, apis); err != nil {
			return err
		}
	}
	var next runningView
	if !final {
		views, err := g.observe(ctx, ns, api, g.runs[run])
		if err != nil {
			return err
		}
		next = views[id]
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !final {
		return r.rearm(next, want+1, task.TaskToken)
	}
	r.done, r.attempts, r.token = true, want, task.TaskToken
	return nil
}

func (g *offlineGroup) err() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.failed
}

func (g *offlineGroup) await(ctx context.Context, until time.Time, label string, check func() error) error {
	for {
		if err := g.err(); err != nil {
			return err
		}
		err := check()
		if err == nil {
			return nil
		}
		if time.Now().After(until) {
			return fmt.Errorf("%s %s: %w", label, g.name(), err)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s %s: %w", label, g.name(), errors.Join(ctx.Err(), err))
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// Wait for the slot's deliveries. Matching forgets its pollers when it restarts,
// so a session retry may find the live worker missing. History then releases the
// run and adds a workflow task, with which the worker binds it again.
func (g *offlineGroup) settled(ctx context.Context, slot int, until time.Time) error {
	if err := g.await(ctx, until, "waiting for retries due "+offSlots[slot], func() error {
		g.mu.Lock()
		defer g.mu.Unlock()
		missing := 0
		for _, r := range g.list {
			pending := r.slot == slot && r.attempt < 3
			if slot == offAfter {
				pending = r.attempt == 3
			}
			if pending && !r.done && !r.dropped {
				missing++
			}
		}
		if missing > 0 {
			return fmt.Errorf("%d undelivered", missing)
		}
		return nil
	}); err != nil {
		return err
	}
	fmt.Printf("Handoff offline settled due=%q %s\n", offSlots[slot], g.name())
	return nil
}

// Show what History holds for the undelivered retries. Matching allows one second
// for recording the start of a task that it hands straight to a poller. If History
// answers later, the attempt is started although no worker received it.
func (g *offlineGroup) explain(ctx context.Context, ns string, api wf.WorkflowServiceClient, slot int) {
	g.mu.Lock()
	var missing []offlineRetry
	for _, r := range g.list {
		if (r.slot == slot || slot == offAfter) && !r.done && !r.dropped {
			missing = append(missing, *r)
		}
	}
	outages := fmt.Sprint(g.outages)
	g.mu.Unlock()
	for _, r := range missing {
		views, err := g.observe(ctx, ns, api, g.runs[r.run])
		v := views[r.id]
		fmt.Printf("Handoff offline undelivered %s run=%s activity=%s expected_attempt=%d due=%s state=%s attempt=%d started=%s interrupted_polls=%s err=%v\n",
			g.name(), r.run, r.id, r.attempt, r.due.UTC().Format(time.RFC3339Nano), v.state, v.attempt, v.started.UTC().Format(time.RFC3339Nano), outages, err)
	}
}

// Heartbeat each started session activity and refuse every failed attempt's
// token. Later deadlines must not have moved.
func (g *offlineGroup) probeOffline(ctx context.Context, ns, phase string, later []int, apis []wf.WorkflowServiceClient) error {
	g.mu.Lock()
	tokens := map[*offlineRetry][]byte{}
	for _, r := range g.list {
		tokens[r] = r.token
	}
	g.mu.Unlock()
	beats, unmoved := 0, 0
	for i, run := range g.order {
		api := apis[i%len(apis)]
		if v, ok := g.views[run][runActiveSession]; ok {
			r, err := api.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: ns, Identity: g.identity, TaskToken: g.tokens[run][runActiveSession], Details: runPayload(phase)})
			if err != nil || r.CancelRequested || r.ActivityPaused || r.ActivityReset {
				return fmt.Errorf("original token heartbeat run=%s %v: %v", run, r, err)
			}
			v.heartbeat = phase
			g.views[run][runActiveSession] = v
			beats++
		}
		for _, r := range g.list {
			if r.run == run {
				if err := g.refused(ctx, ns, phase+" run="+run+" "+r.id, tokens[r], i, apis); err != nil {
					return err
				}
			}
		}
		if len(later) == 0 {
			continue
		}
		views, err := g.observe(ctx, ns, api, g.runs[run])
		if err != nil {
			return err
		}
		for _, r := range g.list {
			if r.run == run && slices.Contains(later, r.slot) && !r.dropped {
				if views[r.id] != r.armed {
					return fmt.Errorf("retry moved phase=%q run=%s activity=%s %+v expected=%+v", phase, run, r.id, views[r.id], r.armed)
				}
				unmoved++
			}
		}
	}
	fmt.Printf("Handoff offline probe phase=%q %s heartbeats=%d dead_tokens=%d unmoved=%d\n", phase, g.name(), beats, len(tokens), unmoved)
	return nil
}

// Ask for a workflow cancellation through both Frontends. The second request
// must add nothing.
func (g *offlineGroup) requestWorkflowCancels(ctx context.Context, ns string, apis []wf.WorkflowServiceClient) (int, error) {
	n := 0
	for _, run := range g.order {
		if !g.cancels(run) {
			continue
		}
		if g.live {
			g.mu.Lock()
			g.find(run, runRetrySession).dropped = true
			g.mu.Unlock()
		}
		req := &wf.RequestCancelWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: g.runs[run], Identity: "replacement", RequestId: uuid.NewString(), Reason: "handoff"}
		for i, api := range apis {
			// A live worker may close its run before the duplicate arrives.
			if _, err := api.RequestCancelWorkflowExecution(ctx, req); err != nil && !(i > 0 && g.live && runGone(err)) {
				return 0, fmt.Errorf("cancel workflow run=%s: %w", run, err)
			}
		}
		n++
	}
	return n, nil
}

func (g *offlineGroup) awaitClosed(ctx context.Context, until time.Time, want int) error {
	return g.await(ctx, until, "waiting for closed workflows", func() error {
		g.mu.Lock()
		defer g.mu.Unlock()
		if len(g.closed) != want {
			return fmt.Errorf("closed=%d expected=%d", len(g.closed), want)
		}
		return nil
	})
}

// A fresh session worker takes over the released runs of a stranded group and
// closes each one in its first workflow task.
func (g *offlineGroup) takeover(ctx context.Context, ns string, apis []wf.WorkflowServiceClient) (string, error) {
	key := uuid.NewString()
	identity, sticky := "fresh-"+g.key, handoffSticky(key, g.q)
	if err := g.register(ctx, ns, apis[1], sticky, key, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return "", err
	}
	for range offRuns {
		task, err := g.pollWorkflow(ctx, ns, apis[1], g.q, key, identity)
		if err != nil {
			return "", err
		}
		run := task.WorkflowExecution.RunId
		if g.closed[run] {
			return "", fmt.Errorf("duplicate workflow task run=%s", run)
		}
		if err := g.respond(ctx, ns, apis[0], task, key, identity, g.closing(run)); err != nil {
			return "", fmt.Errorf("closing workflow task run=%s: %w", run, err)
		}
		g.closed[run] = true
	}
	return key, nil
}

func (g *offlineGroup) verify(ctx context.Context, ns, key string, apis []wf.WorkflowServiceClient) error {
	total := map[enums.EventType]int{}
	for i, run := range g.order {
		if !g.live && g.cancels(run) {
			if err := g.refused(ctx, ns, "closed workflow run="+run, g.tokens[run][runActiveSession], i, apis); err != nil {
				return err
			}
		}
		want := enums.WORKFLOW_EXECUTION_STATUS_COMPLETED
		if g.cancels(run) {
			want = enums.WORKFLOW_EXECUTION_STATUS_CANCELED
		}
		var h *historypb.History
		for _, api := range apis {
			r, err := api.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: g.runs[run]})
			if err != nil || r.GetWorkflowExecutionInfo().GetStatus() != want || r.PendingWorkflowTask != nil {
				return fmt.Errorf("closed run=%s %v: %v", run, r, err)
			}
			if err := g.checkOpen(run, r.PendingActivities); err != nil {
				return err
			}
			got, err := fullLocalHistory(ctx, api, ns, g.runs[run])
			if err != nil || h != nil && !proto.Equal(h, got) {
				return fmt.Errorf("offline history mismatch run=%s: %v", run, err)
			}
			h = got
		}
		if err := g.checkEvents(run, key, h, total); err != nil {
			return err
		}
	}
	fmt.Printf("Handoff offline effects %s runs=%d deliveries=%d started_events=%d completed_events=%d exhausted_events=%d canceled_workflows=%d\n", g.name(), len(g.order), g.deliveries,
		total[enums.EVENT_TYPE_ACTIVITY_TASK_STARTED], total[enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED], total[enums.EVENT_TYPE_ACTIVITY_TASK_FAILED], total[enums.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED])
	return nil
}

// A canceled workflow still lists the activity that was open when it closed, and
// every other run lists none.
func (g *offlineGroup) checkOpen(run string, open []*workflow.PendingActivityInfo) error {
	want, state, attempt := "", enums.PENDING_ACTIVITY_STATE_STARTED, int32(1)
	if g.cancels(run) {
		if want = runActiveSession; g.live {
			want, state, attempt = runRetrySession, enums.PENDING_ACTIVITY_STATE_SCHEDULED, 2
		}
	}
	if want == "" && len(open) == 0 || len(open) == 1 && open[0].ActivityId == want && open[0].State == state && open[0].Attempt == attempt {
		return nil
	}
	return fmt.Errorf("closed run=%s has unexpected open activities %v", run, open)
}

func (g *offlineGroup) checkEvents(run, key string, h *historypb.History, total map[enums.EventType]int) error {
	var bindings []string
	events, ids, outcomes, attempts := map[enums.EventType]int{}, map[int64]string{}, map[string]string{}, map[string]int32{}
	var waiting time.Time
	for _, e := range h.Events {
		if e.EventType == enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED {
			waiting = runTime(e.EventTime)
		}
		if a := e.GetWorkflowTaskTimedOutEventAttributes(); a != nil {
			if !g.live || a.TimeoutType != enums.TIMEOUT_TYPE_SCHEDULE_TO_START {
				return fmt.Errorf("run=%s workflow task %v", run, a)
			}
			g.expired++
			fmt.Printf("Handoff offline sticky timeout %s run=%s scheduled=%s waited_ms=%d\n", g.name(), run, waiting.UTC().Format(time.RFC3339Nano), runTime(e.EventTime).Sub(waiting).Milliseconds())
		}
		events[e.EventType]++
		total[e.EventType]++
		if a := e.GetWorkflowTaskStartedEventAttributes(); a != nil {
			bindings = append(bindings, a.GetSessionInfo().GetWorkerQueue())
		}
		if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil && (a.VersioningBehavior != g.behavior() || a.GetDeploymentVersion().GetBuildId() != g.worker.GetBuildId()) {
			return fmt.Errorf("run=%s completed on %v %v", run, a.VersioningBehavior, a.DeploymentVersion)
		}
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
			ids[e.EventId] = a.ActivityId
		}
		if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
			attempts[ids[a.ScheduledEventId]] = a.Attempt
			if (a.Attempt > 1) != (a.GetLastFailure().GetMessage() == "fixture failure") {
				return fmt.Errorf("run=%s started %v", run, a)
			}
		}
		if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
			outcomes[ids[a.ScheduledEventId]] = "completed " + runText(a.Result)
		}
		if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
			outcomes[ids[a.ScheduledEventId]] = fmt.Sprintf("failed %s %s", a.GetFailure().GetMessage(), a.RetryState)
		}
	}
	// A canceled workflow records nothing for an activity that was still open.
	tasks, scheduled, signals := 2, 0, 1
	wantOutcomes, wantAttempts := map[string]string{}, map[string]int32{}
	if g.live {
		// One more task each time that the run was released and bound again. The
		// sticky queue hands a task back after one second, for example when the
		// worker's poll is not open yet. Nobody started such a task.
		tasks, signals = max(2, events[enums.EVENT_TYPE_WORKFLOW_TASK_STARTED]), 0
		g.rebinds = append(g.rebinds, tasks-2)
	} else {
		scheduled++
		if !g.cancels(run) {
			wantOutcomes[runActiveSession], wantAttempts[runActiveSession] = "completed "+g.key, 1
		}
	}
	timedOut := events[enums.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT]
	want := map[enums.EventType]int{
		enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED: 1, enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED: signals,
		enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED: tasks + timedOut, enums.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT: timedOut, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED: tasks, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED: tasks,
	}
	if g.cancels(run) {
		want[enums.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED], want[enums.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED] = 1, 1
	} else {
		want[enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED] = 1
	}
	for _, r := range g.list {
		if r.run != run {
			continue
		}
		scheduled++
		if r.dropped {
			continue
		}
		if wantAttempts[r.id] = r.attempts; r.exhaust {
			wantOutcomes[r.id] = fmt.Sprintf("failed fixture failure %s", enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED)
			want[enums.EVENT_TYPE_ACTIVITY_TASK_FAILED]++
		} else {
			wantOutcomes[r.id] = fmt.Sprintf("completed attempt %d", r.attempts)
		}
	}
	want[enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED] = scheduled
	want[enums.EVENT_TYPE_ACTIVITY_TASK_STARTED] = len(wantOutcomes)
	want[enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED] = len(wantOutcomes) - want[enums.EVENT_TYPE_ACTIVITY_TASK_FAILED]
	maps.DeleteFunc(want, func(_ enums.EventType, n int) bool { return n == 0 })
	wantBindings := []string{g.key, key}
	if g.live {
		wantBindings = slices.Repeat([]string{g.key}, tasks)
	}
	if !maps.Equal(events, want) || !maps.Equal(outcomes, wantOutcomes) || !maps.Equal(attempts, wantAttempts) || !slices.Equal(bindings, wantBindings) {
		return fmt.Errorf("unexpected offline history %s run=%s events=%v want=%v bindings=%v outcomes=%v attempts=%v", g.name(), run, events, want, bindings, outcomes, attempts)
	}
	return nil
}

type offlineOutage struct{ stopped, started, ready time.Time }

// Check where each real deadline fell and report delivery times apart from the
// recorded events.
func (g *offlineGroup) report(outages []offlineOutage) error {
	for slot, label := range offSlots {
		n, early := 0, 0
		var late, up, transit time.Duration
		for _, d := range g.got {
			if d.slot != slot {
				continue
			}
			n++
			if d.started.Before(d.due) {
				early++
			}
			late = max(late, d.started.Sub(d.due))
			transit = max(transit, d.arrived.Sub(d.started))
			ok := d.due.After(outages[1].ready)
			switch slot {
			case offFirst, offLast:
				o := outages[slot/2]
				ok = d.due.After(o.stopped) && d.due.Before(o.started) && d.started.After(o.started)
				up = max(up, d.started.Sub(o.started))
			case offGap:
				ok = d.due.After(outages[0].ready) && d.started.Before(outages[1].stopped)
			}
			if !ok {
				return fmt.Errorf("delivery outside its window %s due=%q %+v outages=%+v", g.name(), label, d, outages)
			}
		}
		if n == 0 {
			return fmt.Errorf("no delivery for %s due=%q", g.name(), label)
		}
		fmt.Printf("Handoff offline delivery due=%q %s deliveries=%d early=%d max_late_ms=%d max_after_restart_ms=%d max_transit_ms=%d\n", label, g.name(), n, early, late.Milliseconds(), up.Milliseconds(), transit.Milliseconds())
	}
	if g.live {
		total, runs := 0, 0
		for _, n := range g.rebinds {
			total += n
			runs += min(n, 1)
		}
		fmt.Printf("Handoff offline rebinds %s runs=%d total=%d max_per_run=%d sticky_timeouts=%d\n", g.name(), runs, total, slices.Max(g.rebinds), g.expired)
	}
	fmt.Printf("Handoff offline pollers %s interrupted_polls=%v dead_tokens_refused=%d\n", g.name(), g.outages, g.dead)
	return nil
}
