package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	session "go.temporal.io/api/session/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	workerpb "go.temporal.io/api/worker/v1"
	workflow "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	serverqueue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	handoffBound = "bound" // follows the workflow's session onto the worker's queue
	handoffPlain = "plain" // waits on the normal queue, pinned to the version if any
)

// Each run leaves one workflow task and one session activity queued for its
// worker, and one ordinary activity queued on the normal queue.
type handoffActivityGroup struct {
	drainGroup
	worker     *deployment.WorkerDeploymentOptions // nil for an unversioned worker
	activities map[string][]string                 // activity IDs by run ID
}

func handoffSessionOptions() *session.WorkerSessionOptions {
	return &session.WorkerSessionOptions{Admission: &session.WorkerSessionOptions_MultiSession{MultiSession: &session.MultiSessionOptions{}}}
}

func handoffSticky(key string, normal *tq.TaskQueue) *tq.TaskQueue {
	return &tq.TaskQueue{Name: key, NormalName: normal.Name, Kind: enums.TASK_QUEUE_KIND_STICKY}
}

func (g *handoffActivityGroup) behavior() enums.VersioningBehavior {
	if g.worker == nil {
		return enums.VERSIONING_BEHAVIOR_UNSPECIFIED
	}
	return enums.VERSIONING_BEHAVIOR_PINNED
}

// Poll both types once, expecting no task. This registers a worker version on a
// normal queue, or a live poller on a sticky queue for Matching's ten seconds.
func (g *handoffActivityGroup) register(ctx context.Context, ns string, api wf.WorkflowServiceClient, queue *tq.TaskQueue, key string, kinds ...enums.TaskQueueType) error {
	var opts *session.WorkerSessionOptions
	if queue.Kind == enums.TASK_QUEUE_KIND_STICKY {
		opts = handoffSessionOptions()
	}
	done := make(chan error, len(kinds))
	for _, kind := range kinds {
		go func() {
			call, stop := context.WithTimeout(ctx, 3*time.Second)
			defer stop()
			var token []byte
			var err error
			if kind == enums.TASK_QUEUE_TYPE_ACTIVITY {
				r, e := api.PollActivityTaskQueue(call, &wf.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: key, WorkerInstanceKey: key, SessionOptions: opts, DeploymentOptions: g.worker})
				token, err = r.GetTaskToken(), e
			} else {
				r, e := api.PollWorkflowTaskQueue(call, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: key, WorkerInstanceKey: key, SessionOptions: opts, DeploymentOptions: g.worker})
				token, err = r.GetTaskToken(), e
			}
			if len(token) > 0 || err != nil && status.Code(err) != codes.DeadlineExceeded {
				done <- fmt.Errorf("register %v key=%s token=%d: %v", kind, key, len(token), err)
				return
			}
			done <- nil
		}()
	}
	var err error
	for range kinds {
		err = errors.Join(err, <-done)
	}
	return err
}

// Only the version's own pollers create it. Repeat the same start until the
// pinned version is visible, without reading or changing any routing.
func (g *handoffActivityGroup) startVersioned(ctx context.Context, ns string, first, peer wf.WorkflowServiceClient, req *wf.StartWorkflowExecutionRequest) (*wf.StartWorkflowExecutionResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 75*time.Second)
	defer cancel()
	for {
		err := g.register(ctx, ns, peer, req.TaskQueue, uuid.NewString(), enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY)
		if err == nil {
			var r *wf.StartWorkflowExecutionResponse
			if r, err = first.StartWorkflowExecution(ctx, req); err == nil {
				return r, nil
			}
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("worker version not ready: %w", err)
		case <-time.After(time.Second):
		}
	}
}

func (g *handoffActivityGroup) prepare(ctx context.Context, ns string, nsID uuid.UUID, first, peer wf.WorkflowServiceClient, mq matching.MatchingServiceClient, count int) error {
	key := uuid.NewString()
	if g.identity == "" {
		g.identity = key
	}
	fresh := g.q == nil
	if fresh {
		g.q = &tq.TaskQueue{Name: "handoff-" + key, Kind: enums.TASK_QUEUE_KIND_NORMAL}
	}
	g.key, g.runs, g.activities = key, map[string]*common.WorkflowExecution{}, map[string][]string{}
	sticky, opts := handoffSticky(key, g.q), handoffSessionOptions()
	for range count {
		req := smokeStartRequest(ns)
		req.TaskQueue = g.q
		req.WorkflowExecutionTimeout = durationpb.New(16 * time.Minute)
		start := func() (*wf.StartWorkflowExecutionResponse, error) { return first.StartWorkflowExecution(ctx, req) }
		if g.worker != nil {
			req.VersioningOverride = &workflow.VersioningOverride{Override: &workflow.VersioningOverride_Pinned{Pinned: &workflow.VersioningOverride_PinnedOverride{
				Behavior: workflow.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED,
				Version:  &deployment.WorkerDeploymentVersion{DeploymentName: g.worker.DeploymentName, BuildId: g.worker.BuildId},
			}}}
			if fresh && len(g.runs) == 0 {
				start = func() (*wf.StartWorkflowExecutionResponse, error) {
					return g.startVersioned(ctx, ns, first, peer, req)
				}
			}
		}
		r, err := start()
		if err != nil {
			return err
		}
		g.runs[r.RunId] = &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: r.RunId}
	}
	if err := g.register(ctx, ns, peer, sticky, key, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	schedule := func(id string) *cmd.Command {
		a := &cmd.ScheduleActivityTaskCommandAttributes{
			ActivityId: id, ActivityType: &common.ActivityType{Name: id}, TaskQueue: g.q,
			StartToCloseTimeout: durationpb.New(time.Minute), ScheduleToCloseTimeout: durationpb.New(15 * time.Minute),
		}
		if id == handoffBound {
			a.SessionOptions = &session.ActivitySessionOptions{Placement: &session.ActivitySessionOptions_WorkflowSession{WorkflowSession: &emptypb.Empty{}}}
		}
		return &cmd.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}}
	}
	for range count {
		task, err := g.pollWorkflow(ctx, ns, peer, g.q, key, g.identity)
		if err != nil {
			return err
		}
		id := task.WorkflowExecution.RunId
		if g.activities[id] != nil {
			return fmt.Errorf("duplicate initial workflow task run=%s", id)
		}
		if _, err := first.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: ns, TaskToken: task.TaskToken, Identity: g.identity, WorkerInstanceKey: key,
			DeploymentOptions: g.worker, VersioningBehavior: g.behavior(),
			StickyAttributes: &tq.StickyExecutionAttributes{WorkerTaskQueue: sticky, ScheduleToStartTimeout: durationpb.New(time.Second)},
			Commands:         []*cmd.Command{schedule(handoffBound), schedule(handoffPlain)},
		}); err != nil {
			return err
		}
		g.activities[id] = []string{handoffBound, handoffPlain}
	}
	if err := g.register(ctx, ns, peer, sticky, key, enums.TASK_QUEUE_TYPE_WORKFLOW); err != nil {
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
		WorkerHeartbeat: &workerpb.WorkerHeartbeat{WorkerInstanceKey: key, TaskQueue: g.q.Name, Status: enums.WORKER_STATUS_SHUTDOWN, SessionOptions: opts},
	}
	return nil
}

// Tasks for a pinned version belong in its own queue. Anything in the default
// queue means that the activity was dispatched without the version.
func (g *handoffActivityGroup) backlogs(ctx context.Context, nsID uuid.UUID, mq matching.MatchingServiceClient, count int) error {
	sticky := func(kind enums.TaskQueueType) *serverqueue.TaskQueuePartition {
		return &serverqueue.TaskQueuePartition{TaskQueue: g.q.Name, TaskQueueType: kind, PartitionId: &serverqueue.TaskQueuePartition_StickyName{StickyName: g.key}}
	}
	normal := &serverqueue.TaskQueuePartition{TaskQueue: g.q.Name, TaskQueueType: enums.TASK_QUEUE_TYPE_ACTIVITY}
	return awaitRestoreFor(ctx, 20*time.Second, "Handoff activity backlogs ready "+g.key, func(call context.Context) error {
		for i, partition := range []*serverqueue.TaskQueuePartition{sticky(enums.TASK_QUEUE_TYPE_WORKFLOW), sticky(enums.TASK_QUEUE_TYPE_ACTIVITY), normal} {
			view, err := mq.DescribeTaskQueuePartition(call, &matching.DescribeTaskQueuePartitionRequest{
				NamespaceId: nsID.String(), OnlyIfLoaded: true, ReportStats: true, TaskQueuePartition: partition,
				Versions: &tq.TaskQueueVersionSelection{Unversioned: true, AllActive: true},
			})
			if err != nil {
				return err
			}
			var plain, versioned int64
			for version, info := range view.GetVersionsInfoInternal() {
				n := info.GetPhysicalTaskQueueInfo().GetTaskQueueStats().GetApproximateBacklogCount()
				if version == "" {
					plain += n
				} else {
					versioned += n
				}
			}
			want := [2]int64{int64(count), 0}
			if i == 2 && g.worker != nil {
				want = [2]int64{0, int64(count)}
			}
			if got := [2]int64{plain, versioned}; got != want {
				return fmt.Errorf("partition=%d backlog default/versioned=%v expected=%v", i, got, want)
			}
		}
		return nil
	})
}

func (g *handoffActivityGroup) pollWorkflow(ctx context.Context, ns string, api wf.WorkflowServiceClient, queue *tq.TaskQueue, key, identity string) (*wf.PollWorkflowTaskQueueResponse, error) {
	call, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	task, err := api.PollWorkflowTaskQueue(call, &wf.PollWorkflowTaskQueueRequest{
		Namespace: ns, TaskQueue: queue, Identity: identity, WorkerInstanceKey: key, SessionOptions: handoffSessionOptions(), DeploymentOptions: g.worker,
	})
	ex := task.GetWorkflowExecution()
	if err != nil || len(task.GetTaskToken()) == 0 || g.runs[ex.GetRunId()] == nil || !proto.Equal(ex, g.runs[ex.GetRunId()]) {
		return nil, fmt.Errorf("workflow pickup queue=%s key=%s execution=%v: %v", queue.Name, key, ex, err)
	}
	return task, nil
}

func (g *handoffActivityGroup) pollActivity(ctx context.Context, ns string, api wf.WorkflowServiceClient, queue *tq.TaskQueue, key, identity, want string) (*wf.PollActivityTaskQueueResponse, error) {
	req := &wf.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: identity, WorkerInstanceKey: key, DeploymentOptions: g.worker}
	if queue.Kind == enums.TASK_QUEUE_KIND_STICKY {
		req.SessionOptions = handoffSessionOptions()
	}
	call, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	task, err := api.PollActivityTaskQueue(call, req)
	ex := task.GetWorkflowExecution()
	if err != nil || len(task.GetTaskToken()) == 0 || g.runs[ex.GetRunId()] == nil || !proto.Equal(ex, g.runs[ex.GetRunId()]) || task.ActivityId != want || task.Attempt != 1 {
		return nil, fmt.Errorf("activity pickup queue=%s want=%s got=%s attempt=%d execution=%v: %v", queue.Name, want, task.GetActivityId(), task.GetAttempt(), ex, err)
	}
	return task, nil
}

// Compare the manifest's activities with every run through both listeners. A
// released binding must not lose, start or retry either activity.
func (g *handoffActivityGroup) checkActivities(ctx context.Context, ns string, manifest map[string][]string, closed bool, apis ...wf.WorkflowServiceClient) error {
	if len(manifest) != len(g.runs) {
		return fmt.Errorf("%w: activities for %d of %d runs", errInventory, len(manifest), len(g.runs))
	}
	for id, ex := range g.runs {
		want := slices.Sorted(slices.Values(manifest[id]))
		if len(want) == 0 {
			return fmt.Errorf("%w: no activities for run=%s", errInventory, id)
		}
		if closed {
			want = nil
		}
		for _, api := range apis {
			r, err := api.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: ex})
			if err != nil {
				return err
			}
			var got []string
			for _, a := range r.PendingActivities {
				if a.State != enums.PENDING_ACTIVITY_STATE_SCHEDULED || a.Attempt != 1 || a.LastStartedTime != nil || a.LastFailure != nil {
					return fmt.Errorf("activity changed run=%s %v", id, a)
				}
				got = append(got, a.ActivityId)
			}
			slices.Sort(got)
			if !slices.Equal(got, want) {
				return fmt.Errorf("%w: run=%s activities=%v expected=%v", errInventory, id, got, want)
			}
		}
	}
	return nil
}

// Count the runs' stored transfer tasks. History deletes executed tasks at its
// next checkpoint. Until then, a new owner may execute them again.
func (g *handoffActivityGroup) transferTasks(ctx context.Context, db *sql.DB) (int, error) {
	rows, err := db.QueryContext(ctx, "SELECT data FROM transfer_tasks")
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return 0, err
		}
		var info persistence.TransferTaskInfo
		if err := proto.Unmarshal(raw, &info); err != nil {
			return 0, err
		}
		if g.runs[info.RunId] != nil {
			n++
		}
	}
	return n, rows.Err()
}

// One explicit submission after both inventories match.
func (g *handoffActivityGroup) replay(ctx context.Context, p handoffProbe, ns string, manifest map[string][]string, saved []byte, closed bool, apis []wf.WorkflowServiceClient, send func(*wf.ShutdownWorkerRequest) error) error {
	if err := g.checkActivities(ctx, ns, manifest, closed, apis...); err != nil {
		return err
	}
	return p.replay(ctx, &g.drainGroup, saved, closed, send)
}

func (g *handoffActivityGroup) refuseUnsafe(ctx context.Context, p handoffProbe, ns string, saved []byte, apis []wf.WorkflowServiceClient) error {
	if err := p.refuseUnsafe(ctx, &g.drainGroup, saved); err != nil {
		return err
	}
	var run string
	for run = range g.runs {
		break
	}
	sends := 0
	for _, activities := range [][]string{nil, {handoffBound}, {handoffPlain}, {handoffBound, handoffPlain, "unlisted"}} {
		manifest := maps.Clone(g.activities)
		if manifest[run] = activities; activities == nil {
			delete(manifest, run)
		}
		err := g.replay(ctx, p, ns, manifest, saved, false, apis, func(*wf.ShutdownWorkerRequest) error {
			sends++
			return nil
		})
		if !errors.Is(err, errInventory) || sends != 0 {
			return fmt.Errorf("unsafe activities %v sends=%d: %v", activities, sends, err)
		}
	}
	fmt.Printf("Handoff activities refused missing run, missing ordinary, missing session and unknown activity sends=%d\n", sends)
	return nil
}

// A fresh session worker takes over. Every activity must run exactly once, and
// the workflow must rebind before its session activity is delivered.
func (g *handoffActivityGroup) finish(ctx context.Context, ns string, first, peer wf.WorkflowServiceClient) error {
	key, count := uuid.NewString(), len(g.runs)
	identity, sticky := "fresh-"+g.key, handoffSticky(key, g.q)
	complete := func(task *wf.PollActivityTaskQueueResponse) error {
		_, err := first.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: ns, Identity: identity, TaskToken: task.TaskToken, DeploymentOptions: g.worker})
		return err
	}
	seen := map[string]bool{}
	for range count {
		task, err := g.pollActivity(ctx, ns, peer, g.q, key, identity, handoffPlain)
		if err != nil {
			return err
		}
		if id := task.WorkflowExecution.RunId; seen[id] {
			return fmt.Errorf("duplicate ordinary activity run=%s", id)
		} else {
			seen[id] = true
		}
		if err := complete(task); err != nil {
			return err
		}
	}
	respond := func(task *wf.PollWorkflowTaskQueueResponse, commands ...*cmd.Command) error {
		_, err := first.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: ns, TaskToken: task.TaskToken, Identity: identity, WorkerInstanceKey: key, Commands: commands,
			DeploymentOptions: g.worker, VersioningBehavior: g.behavior(),
			StickyAttributes: &tq.StickyExecutionAttributes{WorkerTaskQueue: sticky, ScheduleToStartTimeout: durationpb.New(time.Second)},
		})
		return err
	}
	// Matching lets a sticky workflow poll take an older task from the normal
	// queue. Bind every run before polling the sticky workflow queue, so that
	// each delivery below has one possible source.
	if err := g.register(ctx, ns, peer, sticky, key, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	rebound := map[string]bool{}
	for range count {
		task, err := g.pollWorkflow(ctx, ns, peer, g.q, key, identity)
		if err != nil {
			return err
		}
		if rebound[task.WorkflowExecution.RunId] {
			return fmt.Errorf("duplicate workflow task run=%s", task.WorkflowExecution.RunId)
		}
		rebound[task.WorkflowExecution.RunId] = true
		if err := respond(task); err != nil {
			return err
		}
	}
	if err := g.register(ctx, ns, peer, sticky, key, enums.TASK_QUEUE_TYPE_WORKFLOW); err != nil {
		return err
	}
	moved := map[string]bool{}
	for range count {
		task, err := g.pollActivity(ctx, ns, peer, sticky, key, identity, handoffBound)
		if err != nil {
			return err
		}
		if moved[task.WorkflowExecution.RunId] {
			return fmt.Errorf("duplicate session activity run=%s", task.WorkflowExecution.RunId)
		}
		moved[task.WorkflowExecution.RunId] = true
		if err := complete(task); err != nil {
			return err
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
		if err := respond(task, &cmd.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}); err != nil {
			return err
		}
		if err := g.checkHistory(ctx, ns, ex, key, first, peer); err != nil {
			return err
		}
	}
	// Retire the fresh worker normally. It has no runs left.
	if err := shutdownOK(ctx, peer, &wf.ShutdownWorkerRequest{
		Namespace: ns, Identity: identity, WorkerInstanceKey: key, TaskQueue: g.q.Name, StickyTaskQueue: key,
		WorkerHeartbeat: &workerpb.WorkerHeartbeat{WorkerInstanceKey: key, TaskQueue: g.q.Name, Status: enums.WORKER_STATUS_SHUTDOWN, SessionOptions: handoffSessionOptions()},
	}); err != nil {
		return err
	}
	fmt.Printf("Handoff activities verified versioned=%t runs=%d ordinary=%d session=%d\n", g.worker != nil, len(finished), len(seen), len(moved))
	return nil
}

func (g *handoffActivityGroup) checkHistory(ctx context.Context, ns string, ex *common.WorkflowExecution, key string, first, peer wf.WorkflowServiceClient) error {
	h, err := fullLocalHistory(ctx, first, ns, ex)
	if err != nil {
		return err
	}
	other, err := fullLocalHistory(ctx, peer, ns, ex)
	if err != nil || !proto.Equal(h, other) {
		return fmt.Errorf("handoff history mismatch: %v", err)
	}
	var bindings []string
	events, scheduled, completed := map[enums.EventType]int{}, map[int64]string{}, map[string]int{}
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
			scheduled[e.EventId] = a.ActivityId
		}
		if a := e.GetActivityTaskStartedEventAttributes(); a != nil && a.Attempt != 1 {
			return fmt.Errorf("run=%s activity=%s attempt=%d", ex.RunId, scheduled[a.ScheduledEventId], a.Attempt)
		}
		if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
			completed[scheduled[a.ScheduledEventId]]++
		}
	}
	want := map[enums.EventType]int{
		enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED: 1, enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED: 1, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED: 1,
		enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED: 3, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED: 3, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED: 3,
		enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED: 2, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED: 2, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED: 2,
	}
	if !maps.Equal(events, want) || !slices.Equal(bindings, []string{g.key, key, key}) || !maps.Equal(completed, map[string]int{handoffBound: 1, handoffPlain: 1}) {
		return fmt.Errorf("unexpected handoff history run=%s events=%v bindings=%v activities=%v", ex.RunId, events, bindings, completed)
	}
	return nil
}
