package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"
)

// BuildHandoff checks v1 compatible sets through a same-binary restart and two handoffs.
func BuildHandoff(original, focus string) Scenario {
	return Scenario{Name: focus, Once: true, Run: func(ctx context.Context, e *Env) error {
		for _, next := range []string{original, cluster.Go, original} {
			if err := buildTakeover(ctx, e, next, focus); err != nil {
				return fmt.Errorf("takeover by %s: %w", next, err)
			}
		}
		if focus == "build_forward" {
			// Repeat the ownership directions on fresh queues without any eviction.
			for _, next := range []string{original, cluster.Go, original} {
				if err := buildTakeover(ctx, e, next, "build_forward_crash"); err != nil {
					return fmt.Errorf("redirect crash takeover by %s: %w", next, err)
				}
			}
		}
		return nil
	}}
}

func buildTakeover(ctx context.Context, e *Env, next, focus string) error {
	if focus == "build_child" || focus == "build_fair" {
		return childTakeover(ctx, e, next, focus == "build_fair")
	}
	queue := "compat-" + uuid.NewString()
	service := e.Client.WorkflowService()
	var child *redirectChild
	update := func(id, previous string) error {
		req := &wf.UpdateWorkerBuildIdCompatibilityRequest{Namespace: e.Namespace, TaskQueue: queue}
		if previous == "" {
			req.Operation = &wf.UpdateWorkerBuildIdCompatibilityRequest_AddNewBuildIdInNewDefaultSet{AddNewBuildIdInNewDefaultSet: id}
		} else {
			req.Operation = &wf.UpdateWorkerBuildIdCompatibilityRequest_AddNewCompatibleBuildId{AddNewCompatibleBuildId: &wf.UpdateWorkerBuildIdCompatibilityRequest_AddNewCompatibleVersion{ExistingCompatibleBuildId: previous, NewBuildId: id}}
		}
		_, err := service.UpdateWorkerBuildIdCompatibility(ctx, req)
		return err
	}
	poll := func(queue, id string) (*wf.PollWorkflowTaskQueueResponse, error) {
		limited, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		if child != nil && queue == child.race.queue {
			return child.poll(limited, e.Namespace, id)
		}
		return service.PollWorkflowTaskQueue(limited, &wf.PollWorkflowTaskQueueRequest{Namespace: e.Namespace, TaskQueue: &tq.TaskQueue{Name: queue, Kind: enums.TASK_QUEUE_KIND_NORMAL}, Identity: "compat-" + id, WorkerVersionCapabilities: &common.WorkerVersionCapabilities{BuildId: id, UseVersioning: true}})
	}
	deliver := func(queue, id string, run client.WorkflowRun, finish bool) error {
		task, err := poll(queue, id)
		if err != nil {
			return fmt.Errorf("poll %s: %w", id, err)
		}
		if err := e.isFirstDelivery(run, task.GetWorkflowExecution(), task.GetAttempt()); err != nil {
			return fmt.Errorf("routing to %s: %w", id, err)
		}
		req := &wf.RespondWorkflowTaskCompletedRequest{Namespace: e.Namespace, Identity: "compat-" + id, TaskToken: task.TaskToken, WorkerVersionStamp: &common.WorkerVersionStamp{BuildId: id, UseVersioning: true}}
		if finish {
			req.Commands = []*command.Command{{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}}}
		}
		if _, err = service.RespondWorkflowTaskCompleted(ctx, req); err != nil {
			return fmt.Errorf("respond %s: %w", id, err)
		}
		if finish {
			return run.Get(ctx, nil)
		}
		return nil
	}
	start := func(queue string) (client.WorkflowRun, error) {
		return e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue, WorkflowExecutionTimeout: 5 * time.Minute}, "compat-fixture")
	}
	if err := update("a1", ""); err != nil {
		return fmt.Errorf("create set: %w", err)
	}
	old, err := start(queue)
	if err != nil {
		return err
	}
	if err := deliver(queue, "a1", old, false); err != nil {
		return err
	}
	if err := update("a2", "a1"); err != nil {
		return fmt.Errorf("compatible successor: %w", err)
	}
	if err := update("b1", ""); err != nil {
		return fmt.Errorf("new default: %w", err)
	}
	if err := e.Client.SignalWorkflow(ctx, old.GetID(), old.GetRunID(), "continue", nil); err != nil {
		return err
	}
	fresh, err := start(queue)
	if err != nil {
		return err
	}
	// Ensure both workflow tasks crossed the process boundary on disk.
	if err := eventually(ctx, 30*time.Second, func() error { return e.wantBacklog(ctx, queue, 2) }); err != nil {
		return fmt.Errorf("before restart: %w", err)
	}
	race, err := raceAssignment(ctx, e)
	if err != nil {
		return err
	}
	queued, err := start(race.queue)
	if err != nil {
		return err
	}
	if err := wantStoredAssignment(ctx, race.queue, queued.GetID(), queued.GetRunID()); err != nil {
		return fmt.Errorf("persist winner backlog: %w", err)
	}
	var version int64
	var staleRedirect []byte
	if focus == "build_forward" || focus == "build_forward_crash" {
		child, err = openRedirectChild(ctx, e, race)
		if err != nil {
			return err
		}
		defer child.conn.Close()
		if err := child.propagated(ctx, 2, false); err != nil {
			return err
		}
		if err := child.rootTask(ctx, queued.GetID()); err != nil {
			return err
		}
	}
	if focus == "build_redirect" || child != nil {
		if err := race.installChain(ctx, e); err != nil {
			return err
		}
		if child != nil {
			if err := child.propagated(ctx, 4, true); err != nil {
				return err
			}
			staleRedirect = slices.Clone(race.committed.ConflictToken)
			if err := child.retarget(ctx, e, "canary", 5); err != nil {
				return err
			}
		}
	}
	var crashSnapshot string
	if focus == "build_forward_crash" {
		crashSnapshot, err = child.crashWithRedirect(ctx, e, next, queued.GetID())
		if err != nil {
			return err
		}
	} else if focus == "build_ack" {
		if err := race.loseAcknowledgment(ctx, e, next); err != nil {
			return err
		}
	} else if focus == "build_crash" {
		version, err = race.crashUpdate(ctx, e, next)
		if err != nil {
			return err
		}
	} else if err := e.Cluster.SwapMatching(ctx, next); err != nil {
		return err
	}
	sets, err := service.GetWorkerBuildIdCompatibility(ctx, &wf.GetWorkerBuildIdCompatibilityRequest{Namespace: e.Namespace, TaskQueue: queue})
	if err != nil {
		return err
	}
	got := sets.GetMajorVersionSets()
	if len(got) != 2 || !slices.Equal(got[0].GetBuildIds(), []string{"a1", "a2"}) || !slices.Equal(got[1].GetBuildIds(), []string{"b1"}) {
		return fmt.Errorf("lost sets: %v", got)
	}
	task, err := poll(queue, "a1")
	var stale *serviceerror.NewerBuildExists
	if !errors.As(err, &stale) || !proto.Equal(serviceerror.ToStatus(stale).Proto(), serviceerror.ToStatus(serviceerror.NewNewerBuildExists("a2")).Proto()) || len(task.GetTaskToken()) != 0 {
		return fmt.Errorf("superseded a1 expected NewerBuildExists(a2), got %v, task %v", err, task.GetWorkflowExecution())
	}
	if err := deliver(queue, "b1", fresh, true); err != nil {
		return err
	}
	if err := deliver(queue, "a2", old, true); err != nil {
		return err
	}
	if focus == "build_forward_crash" {
		if err := child.requireCold(ctx, 1); err != nil {
			return err
		}
		if err := deliver(race.queue, "canary", queued, true); err != nil {
			return fmt.Errorf("first child poll after crash: %w", err)
		}
		if err := child.checkColdDelivery(ctx, crashSnapshot, 5); err != nil {
			return err
		}
		return race.checkEdges(ctx, e, map[string]string{race.winner: "bridge", "bridge": "canary"})
	}
	if focus == "build_redirect" || child != nil {
		if child != nil {
			if err := child.propagated(ctx, 5, false); err != nil {
				return err
			}
			if err := child.rootTask(ctx, queued.GetID()); err != nil {
				return err
			}
			before, _, err := race.snapshot(ctx)
			if err != nil {
				return err
			}
			_, err = race.replaceBridge(ctx, e, "terminal", staleRedirect)
			if err := staleAssignment(err, staleRedirect, race.committed.ConflictToken); err != nil {
				return err
			}
			after, _, err := race.snapshot(ctx)
			if err != nil {
				return err
			}
			if before != after {
				return errors.New("stale redirect changed persisted data across takeover")
			}
			if err := race.checkEdges(ctx, e, map[string]string{race.winner: "bridge", "bridge": "canary"}); err != nil {
				return err
			}
			for _, id := range []string{race.winner, "bridge"} {
				task, err := poll(race.queue, id)
				var newer *serviceerror.NewerBuildExists
				if !errors.As(err, &newer) || !proto.Equal(serviceerror.ToStatus(newer).Proto(), serviceerror.ToStatus(serviceerror.NewNewerBuildExists("canary")).Proto()) || len(task.GetTaskToken()) != 0 {
					return fmt.Errorf("redirect poll %s expected canary, got %v", id, err)
				}
			}
			if err := deliver(race.queue, "canary", queued, true); err != nil {
				return fmt.Errorf("replacement target after takeover: %w", err)
			}
			queued, err = start(race.queue)
			if err != nil {
				return err
			}
			if err := child.rootTask(ctx, queued.GetID()); err != nil {
				return err
			}
			if err := child.retarget(ctx, e, "terminal", 6); err != nil {
				return err
			}
		}
		if err := race.verifyChain(ctx, e); err != nil {
			return err
		}
		for _, id := range []string{race.winner, "bridge"} {
			task, err := poll(race.queue, id)
			var newer *serviceerror.NewerBuildExists
			if !errors.As(err, &newer) || !proto.Equal(serviceerror.ToStatus(newer).Proto(), serviceerror.ToStatus(serviceerror.NewNewerBuildExists("terminal")).Proto()) || len(task.GetTaskToken()) != 0 {
				return fmt.Errorf("redirect poll %s expected terminal, got %v", id, err)
			}
		}
		warm := child
		var persisted string
		if warm != nil {
			if err := warm.rootTask(ctx, queued.GetID()); err != nil {
				return err
			}
			persisted, _, err = race.snapshot(ctx)
			if err != nil {
				return err
			}
			child, err = warm.coldSibling(ctx)
			if err != nil {
				return err
			}
		}
		if err := deliver(race.queue, "terminal", queued, true); err != nil {
			return fmt.Errorf("redirect persisted task: %w", err)
		}
		if warm != nil {
			if err := child.checkColdDelivery(ctx, persisted, 6); err != nil {
				return err
			}
			child = warm
		}
		if err := race.removeBridge(ctx, e); err != nil {
			return err
		}
		if child != nil {
			if err := child.propagated(ctx, 7, true); err != nil {
				return err
			}
		}
		updated, err := start(race.queue)
		if err != nil {
			return err
		}
		if child != nil {
			if err := child.rootTask(ctx, updated.GetID()); err != nil {
				return err
			}
		}
		if err := deliver(race.queue, "bridge", updated, true); err != nil {
			return fmt.Errorf("after redirect deletion: %w", err)
		}
		fmt.Printf("%s redirect %s via bridge to terminal, cycle rejected and deletion routed to bridge\n", next, race.winner)
		return nil
	}
	if focus != "build_ack" {
		if err := race.afterRestart(ctx, e); err != nil {
			return err
		}
	}
	if focus == "build_crash" {
		if err := race.checkRetry(ctx, e, version); err != nil {
			return err
		}
	}
	updated, err := start(race.queue)
	if err != nil {
		return err
	}
	if err := deliver(race.queue, race.loser, updated, true); err != nil {
		return fmt.Errorf("fresh assignment: %w", err)
	}
	if err := deliver(race.queue, race.winner, queued, true); err != nil {
		return fmt.Errorf("durable assignment: %w", err)
	}
	fmt.Printf("%s durable winner=%s, stale writes rejected, fresh target=%s\n", next, race.winner, race.loser)
	fmt.Printf("%s verified stale a1, compatible a2 and default b1 after restart\n", next)
	return nil
}

func compatibleWorkers(ctx context.Context, e *Env, queue string) (func(string, string) error, func(string) (*wf.PollWorkflowTaskQueueResponse, error), func(string, client.WorkflowRun, bool) error) {
	service := e.Client.WorkflowService()
	update := func(id, previous string) error {
		req := &wf.UpdateWorkerBuildIdCompatibilityRequest{Namespace: e.Namespace, TaskQueue: queue}
		if previous == "" {
			req.Operation = &wf.UpdateWorkerBuildIdCompatibilityRequest_AddNewBuildIdInNewDefaultSet{AddNewBuildIdInNewDefaultSet: id}
		} else {
			req.Operation = &wf.UpdateWorkerBuildIdCompatibilityRequest_AddNewCompatibleBuildId{AddNewCompatibleBuildId: &wf.UpdateWorkerBuildIdCompatibilityRequest_AddNewCompatibleVersion{ExistingCompatibleBuildId: previous, NewBuildId: id}}
		}
		_, err := service.UpdateWorkerBuildIdCompatibility(ctx, req)
		return err
	}
	poll := func(id string) (*wf.PollWorkflowTaskQueueResponse, error) {
		limited, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		return service.PollWorkflowTaskQueue(limited, &wf.PollWorkflowTaskQueueRequest{Namespace: e.Namespace, TaskQueue: &tq.TaskQueue{Name: queue, Kind: enums.TASK_QUEUE_KIND_NORMAL}, Identity: "compat-" + id, WorkerVersionCapabilities: &common.WorkerVersionCapabilities{BuildId: id, UseVersioning: true}})
	}
	deliver := func(id string, run client.WorkflowRun, finish bool) error {
		task, err := poll(id)
		if err != nil {
			return fmt.Errorf("poll %s: %w", id, err)
		}
		if err := e.isFirstDelivery(run, task.GetWorkflowExecution(), task.GetAttempt()); err != nil {
			return fmt.Errorf("routing to %s: %w", id, err)
		}
		req := &wf.RespondWorkflowTaskCompletedRequest{Namespace: e.Namespace, Identity: "compat-" + id, TaskToken: task.TaskToken, WorkerVersionStamp: &common.WorkerVersionStamp{BuildId: id, UseVersioning: true}}
		if finish {
			req.Commands = []*command.Command{{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}}}
		}
		if _, err = service.RespondWorkflowTaskCompleted(ctx, req); err != nil {
			return fmt.Errorf("respond %s: %w", id, err)
		}
		if finish {
			return run.Get(ctx, nil)
		}
		return nil
	}
	return update, poll, deliver
}

// The child has a separate versioned queue. A new default must not steal its second task.
func VersionedChild(original string) Scenario {
	return Scenario{Name: "child_versioned", Once: true, Run: func(ctx context.Context, e *Env) error {
		for _, next := range []string{cluster.Go, original} {
			if err := versionedChildTransfer(ctx, e, next); err != nil {
				return fmt.Errorf("handoff to %s: %w", next, err)
			}
		}
		return nil
	}}
}

func versionedChildTransfer(ctx context.Context, e *Env, next string) error {
	p := resetWorkflow{env: e, id: uuid.NewString(), queue: uuid.NewString()}
	c := resetWorkflow{env: e, id: p.id + "-child", queue: uuid.NewString()}
	update, poll, deliver := compatibleWorkers(ctx, e, c.queue)
	if err := update("a1", ""); err != nil {
		return err
	}
	parent, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: p.id, TaskQueue: p.queue}, "versionParent")
	if err != nil {
		return err
	}
	pr := parent.GetRunID()
	err = p.sendCommands(ctx, pr, &command.Command{CommandType: enums.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION, Attributes: &command.Command_StartChildWorkflowExecutionCommandAttributes{StartChildWorkflowExecutionCommandAttributes: &command.StartChildWorkflowExecutionCommandAttributes{WorkflowId: c.id, WorkflowType: &common.WorkflowType{Name: "versionChild"}, TaskQueue: &tq.TaskQueue{Name: c.queue}, ParentClosePolicy: enums.PARENT_CLOSE_POLICY_TERMINATE}}})
	if err != nil {
		return err
	}
	if err := p.completeTask(ctx, pr, false); err != nil {
		return err
	}
	h, err := p.history(ctx, pr)
	if err != nil {
		return err
	}
	if len(h) != 9 {
		return fmt.Errorf("unexpected parent history %v", h)
	}
	child := h[5].GetChildWorkflowExecutionStartedEventAttributes().GetWorkflowExecution()
	if child.GetWorkflowId() != c.id || child.GetRunId() == "" {
		return fmt.Errorf("unexpected child %v", child)
	}
	run := e.Client.GetWorkflow(ctx, c.id, child.RunId)
	if err := deliver("a1", run, false); err != nil {
		return err
	}
	if err := update("a2", "a1"); err != nil {
		return err
	}
	if err := update("b1", ""); err != nil {
		return err
	}
	if err := e.Cluster.SwapHistory(ctx, next); err != nil {
		return err
	}
	if err := c.signal(ctx, child.RunId, "resume"); err != nil {
		return err
	}
	task, err := poll("a1")
	var stale *serviceerror.NewerBuildExists
	if !errors.As(err, &stale) || !proto.Equal(serviceerror.ToStatus(stale).Proto(), serviceerror.ToStatus(serviceerror.NewNewerBuildExists("a2")).Proto()) || len(task.GetTaskToken()) != 0 {
		return fmt.Errorf("superseded a1: %v", err)
	}
	if err := deliver("a2", run, true); err != nil {
		return err
	}
	if err := p.completeTask(ctx, pr, true); err != nil {
		return err
	}
	h, err = p.history(ctx, pr)
	if err != nil {
		return err
	}
	if len(h) != 14 || h[13].GetWorkflowExecutionCompletedEventAttributes() == nil {
		return fmt.Errorf("unexpected parent closure %v", h)
	}
	end := h[9].GetChildWorkflowExecutionCompletedEventAttributes()
	if end.GetInitiatedEventId() != 5 || end.GetStartedEventId() != 6 || !proto.Equal(end.GetWorkflowExecution(), child) {
		return fmt.Errorf("unexpected child completion %v", end)
	}
	events, err := c.history(ctx, child.RunId)
	if err != nil {
		return err
	}
	if len(events) != 9 || events[0].GetWorkflowExecutionStartedEventAttributes().GetParentWorkflowExecution().GetRunId() != pr || events[4].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "resume" || events[8].GetWorkflowExecutionCompletedEventAttributes() == nil {
		return fmt.Errorf("unexpected child history %v", events)
	}
	for i, id := range []string{"a1", "a2"} {
		stamp := events[3+i*4].GetWorkflowTaskCompletedEventAttributes().GetWorkerVersion()
		if !stamp.GetUseVersioning() || stamp.GetBuildId() != id {
			return fmt.Errorf("task %d wanted %s, got %v", i, id, stamp)
		}
	}
	return nil
}
