package scenarios

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	eagerRedirect = "eager-cross-redirect"
	eagerDenied   = "eager-cross-redirect-denied"
)

func VersionedEager(replace func(context.Context, string) error) []Scenario {
	var cases []Scenario
	for _, mode := range []string{"eager-legacy", "eager-assigned", "eager-cross-legacy", "eager-cross-assigned", "eager-cross-different-legacy", "eager-cross-different-assigned", eagerRedirect, eagerDenied, "eager-pinned", "eager-auto", "eager-pinned-partial", "eager-auto-partial", "eager-pinned-rollout", "eager-auto-rollout", "eager-pinned-out-replace", "eager-pinned-back-replace", "eager-auto-out-replace", "eager-auto-back-replace"} {
		cases = append(cases, Scenario{Name: mode, Once: true, Run: func(ctx context.Context, env *Env) error {
			e, err := setupNamespace(ctx, env.Cluster, mode, false)
			if err != nil {
				return err
			}
			defer e.Close()
			if strings.HasPrefix(mode, "eager-pinned") || strings.HasPrefix(mode, "eager-auto") {
				return deploymentEager(ctx, e, mode, replace)
			}
			if strings.HasPrefix(mode, "eager-cross-") && strings.HasSuffix(mode, "-legacy") {
				if err := versionedEager(ctx, e, mode, true); err != nil {
					return err
				}
			}
			return versionedEager(ctx, e, mode, false)
		}})
	}
	return cases
}

func installEagerBuild(ctx context.Context, e *Env, q *tq.TaskQueue, mode string) error {
	if strings.HasSuffix(mode, "-legacy") {
		_, err := e.Client.WorkflowService().UpdateWorkerBuildIdCompatibility(ctx, &wf.UpdateWorkerBuildIdCompatibilityRequest{
			Namespace: e.Namespace, TaskQueue: q.Name,
			Operation: &wf.UpdateWorkerBuildIdCompatibilityRequest_AddNewBuildIdInNewDefaultSet{AddNewBuildIdInNewDefaultSet: mode},
		})
		if err != nil {
			return err
		}
	} else {
		r := &assignmentRace{queue: q.Name}
		initial, err := r.read(ctx, e)
		if err != nil {
			return err
		}
		r.committed, err = r.write(ctx, e, initial.ConflictToken, mode, true)
		if err != nil {
			return err
		}
		if err := r.verify(ctx, e, mode); err != nil {
			return err
		}
		if (mode == eagerRedirect || mode == eagerDenied) && strings.HasPrefix(q.Name, "destination-") {
			r.winner = mode
			return r.installChain(ctx, e)
		}
	}
	return nil
}

func versionedEager(ctx context.Context, e *Env, mode string, reject bool) error {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	svc := e.Client.WorkflowService()
	q := &tq.TaskQueue{Name: mode + "-" + uuid.NewString(), Kind: enums.TASK_QUEUE_KIND_NORMAL}
	caps := &common.WorkerVersionCapabilities{BuildId: mode, UseVersioning: true}
	stamp := &common.WorkerVersionStamp{BuildId: mode, UseVersioning: true}
	if err := installEagerBuild(ctx, e, q, mode); err != nil {
		return err
	}
	dest := q
	destinationBuild := mode
	if strings.HasPrefix(mode, "eager-cross-different-") {
		destinationBuild = "destination-" + mode
	}
	if strings.HasPrefix(mode, "eager-cross-") {
		dest = &tq.TaskQueue{Name: "destination-" + uuid.NewString(), Kind: enums.TASK_QUEUE_KIND_NORMAL}
		if mode == eagerDenied {
			dest.Name = "destination-denied-" + uuid.NewString()
		}
		if err := installEagerBuild(ctx, e, dest, destinationBuild); err != nil {
			return err
		}
		if mode == eagerRedirect || mode == eagerDenied {
			destinationBuild = "terminal"
		}
	}
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: q.Name}, mode)
	if err != nil {
		return err
	}
	poll, err := svc.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: e.Namespace, TaskQueue: q, Identity: mode, WorkerVersionCapabilities: caps})
	if err != nil {
		return err
	}
	if err := e.isFirstDelivery(run, poll.GetWorkflowExecution(), poll.GetAttempt()); err != nil {
		return err
	}
	ids := []string{"default", "compatible"}
	if mode == eagerDenied {
		ids = ids[1:]
	}
	if strings.HasPrefix(mode, "eager-cross-") && strings.HasSuffix(mode, "-legacy") {
		if reject {
			ids = ids[1:]
		} else {
			ids = ids[:1]
		}
	}
	req := &wf.RespondWorkflowTaskCompletedRequest{Namespace: e.Namespace, Identity: mode, TaskToken: poll.TaskToken, WorkerVersionStamp: stamp}
	for _, id := range ids {
		a := &command.ScheduleActivityTaskCommandAttributes{
			ActivityId: id, ActivityType: &common.ActivityType{Name: mode}, TaskQueue: dest,
			RequestEagerExecution: true, UseWorkflowBuildId: id == "compatible", StartToCloseTimeout: durationpb.New(time.Minute),
		}
		req.Commands = append(req.Commands, &command.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}})
	}
	response, err := svc.RespondWorkflowTaskCompleted(ctx, req)
	if reject {
		const want = "BadScheduleActivityAttributes: Activity with UseCompatibleVersion cannot run on different task queue."
		if _, ok := err.(*serviceerror.InvalidArgument); !ok || err.Error() != want || response != nil {
			return fmt.Errorf("legacy cross-queue response=%t error=%T %v", response != nil, err, err)
		}
		events, err := (resetWorkflow{env: e, id: run.GetID()}).history(ctx, run.GetRunID())
		if err != nil {
			return err
		}
		failed := 0
		for _, event := range events {
			if event.GetActivityTaskScheduledEventAttributes() != nil {
				return fmt.Errorf("rejected activity persisted")
			}
			if a := event.GetWorkflowTaskFailedEventAttributes(); a != nil {
				if a.Cause != enums.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_ACTIVITY_ATTRIBUTES {
					return fmt.Errorf("unexpected failure %v", a.Cause)
				}
				failed++
			}
		}
		if failed != 1 {
			return fmt.Errorf("expected one failed workflow task, got %d", failed)
		}
		return e.Client.TerminateWorkflow(ctx, run.GetID(), run.GetRunID(), "verified incompatible queue")
	}
	if err != nil {
		return err
	}
	inline := response.GetActivityTasks()
	for _, a := range inline {
		fmt.Printf("%s inline=%s attempt=%d\n", mode, a.ActivityId, a.Attempt)
	}
	if len(inline) != len(ids)-1 || (len(inline) > 0 && inline[0].ActivityId != "compatible") {
		return fmt.Errorf("%s expected compatible grants only, got %d", mode, len(inline))
	}
	if mode == eagerRedirect || mode == eagerDenied {
		if err := wantStoredTask(ctx, dest.Name); err != nil {
			return fmt.Errorf("%s awaiting redirected task: %w", mode, err)
		}
	}
	queued, err := svc.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: e.Namespace, TaskQueue: dest, Identity: destinationBuild, WorkerVersionCapabilities: &common.WorkerVersionCapabilities{BuildId: destinationBuild, UseVersioning: true}})
	if err != nil || queued.GetActivityId() != ids[0] {
		return fmt.Errorf("%s expected %s poll id=%q err=%v", mode, ids[0], queued.GetActivityId(), err)
	}
	for _, a := range append(inline, queued) {
		if err := e.isFirstDelivery(run, a.WorkflowExecution, a.Attempt); err != nil {
			return err
		}
		worker := mode
		if a.ActivityId == "default" || mode == eagerDenied {
			worker = destinationBuild
		}
		if _, err := svc.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{
			Namespace: e.Namespace, Identity: worker, TaskToken: a.TaskToken, WorkerVersion: &common.WorkerVersionStamp{BuildId: worker, UseVersioning: true},
		}); err != nil {
			return err
		}
	}
	for _, kind := range []enums.EventType{enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED} {
		if err := e.wantEvents(ctx, run, kind, len(ids)); err != nil {
			return err
		}
	}
	// A redirected dependent activity moves the workflow assignment with it.
	if mode == eagerDenied {
		caps = &common.WorkerVersionCapabilities{BuildId: destinationBuild, UseVersioning: true}
		stamp = &common.WorkerVersionStamp{BuildId: destinationBuild, UseVersioning: true}
	}
	last, err := svc.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: e.Namespace, TaskQueue: q, Identity: caps.BuildId, WorkerVersionCapabilities: caps})
	if err != nil {
		return err
	}
	if err := e.isFirstDelivery(run, last.GetWorkflowExecution(), last.GetAttempt()); err != nil {
		return err
	}
	finish := &command.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}}
	if _, err := svc.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: e.Namespace, Identity: caps.BuildId, TaskToken: last.TaskToken, WorkerVersionStamp: stamp, Commands: []*command.Command{finish},
	}); err != nil {
		return err
	}
	if err := run.Get(ctx, nil); err != nil {
		return err
	}
	if destinationBuild != mode {
		return verifyEagerDestination(ctx, e, run, dest.Name, mode, destinationBuild, ids)
	}
	return nil
}

// Read the closed workflow so each completion must link to its own schedule and worker.
func verifyEagerDestination(ctx context.Context, e *Env, run client.WorkflowRun, queue, source, target string, ids []string) error {
	events, err := (resetWorkflow{env: e, id: run.GetID()}).history(ctx, run.GetRunID())
	if err != nil {
		return err
	}
	workers := map[int64]string{}
	starts := map[int64]int64{}
	completed := 0
	for _, event := range events {
		if a := event.GetActivityTaskScheduledEventAttributes(); a != nil {
			if len(workers) >= len(ids) || a.ActivityId != ids[len(workers)] || a.TaskQueue.GetName() != queue || a.UseWorkflowBuildId != (a.ActivityId == "compatible") {
				return fmt.Errorf("unexpected schedule %s on %s", a.ActivityId, a.TaskQueue.GetName())
			}
			workers[event.EventId] = target
			if (a.ActivityId == "compatible" && source != eagerDenied) || a.ActivityId == "inline" {
				workers[event.EventId] = source
			}
		}
		if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
			worker := workers[a.ScheduledEventId]
			if source == eagerRedirect || source == eagerDenied {
				var counter int64
				if source == eagerDenied {
					counter = 1
				}
				if a.GetBuildIdRedirectCounter() != counter || a.GetWorkerVersion().GetBuildId() != worker {
					return fmt.Errorf("%s start build=%q redirect=%d", source, a.GetWorkerVersion().GetBuildId(), a.GetBuildIdRedirectCounter())
				}
			}
			if worker == "" || a.Identity != worker || a.Attempt != 1 || starts[a.ScheduledEventId] != 0 {
				return fmt.Errorf("schedule %d expected worker %q, got %q attempt %d", a.ScheduledEventId, worker, a.Identity, a.Attempt)
			}
			starts[a.ScheduledEventId] = event.EventId
		}
		if a := event.GetActivityTaskCompletedEventAttributes(); a != nil {
			if a.StartedEventId == 0 || starts[a.ScheduledEventId] != a.StartedEventId || workers[a.ScheduledEventId] != a.Identity {
				return fmt.Errorf("unmatched completion %d on %q", event.EventId, a.Identity)
			}
			fmt.Printf("%s persisted schedule=%d start=%d completion=%d worker=%s\n", source, a.ScheduledEventId, a.StartedEventId, event.EventId, a.Identity)
			starts[a.ScheduledEventId] = -1
			completed++
		}
	}
	return equal("linked activity completions", completed, len(ids))
}
