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
	if focus == "build_forward" {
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
		}
	}
	if focus == "build_ack" {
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
	if focus == "build_redirect" || child != nil {
		if child != nil {
			if err := child.propagated(ctx, 4, false); err != nil {
				return err
			}
			if err := child.rootTask(ctx, queued.GetID()); err != nil {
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
		if err := deliver(race.queue, "terminal", queued, true); err != nil {
			return fmt.Errorf("redirect persisted task: %w", err)
		}
		if err := race.removeBridge(ctx, e); err != nil {
			return err
		}
		if child != nil {
			if err := child.propagated(ctx, 5, true); err != nil {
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
