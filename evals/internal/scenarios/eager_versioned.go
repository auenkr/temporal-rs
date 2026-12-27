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

func VersionedEager() []Scenario {
	var cases []Scenario
	for _, mode := range []string{"eager-legacy", "eager-assigned", "eager-cross-legacy", "eager-cross-assigned"} {
		cases = append(cases, Scenario{Name: mode, Once: true, Run: func(ctx context.Context, env *Env) error {
			e, err := setupNamespace(ctx, env.Cluster, mode, false)
			if err != nil {
				return err
			}
			defer e.Close()
			if mode == "eager-cross-legacy" {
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
	if strings.HasPrefix(mode, "eager-cross-") {
		dest = &tq.TaskQueue{Name: "destination-" + uuid.NewString(), Kind: enums.TASK_QUEUE_KIND_NORMAL}
		if err := installEagerBuild(ctx, e, dest, mode); err != nil {
			return err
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
	if mode == "eager-cross-legacy" {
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
	queued, err := svc.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: e.Namespace, TaskQueue: dest, Identity: mode, WorkerVersionCapabilities: caps})
	if err != nil || queued.GetActivityId() != "default" {
		return fmt.Errorf("%s default poll id=%q err=%v", mode, queued.GetActivityId(), err)
	}
	for _, a := range append(inline, queued) {
		if err := e.isFirstDelivery(run, a.WorkflowExecution, a.Attempt); err != nil {
			return err
		}
		if _, err := svc.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{
			Namespace: e.Namespace, Identity: mode, TaskToken: a.TaskToken, WorkerVersion: stamp,
		}); err != nil {
			return err
		}
	}
	for _, kind := range []enums.EventType{enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED} {
		if err := e.wantEvents(ctx, run, kind, len(ids)); err != nil {
			return err
		}
	}
	last, err := svc.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: e.Namespace, TaskQueue: q, Identity: mode, WorkerVersionCapabilities: caps})
	if err != nil {
		return err
	}
	if err := e.isFirstDelivery(run, last.GetWorkflowExecution(), last.GetAttempt()); err != nil {
		return err
	}
	finish := &command.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}}
	if _, err := svc.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: e.Namespace, Identity: mode, TaskToken: last.TaskToken, WorkerVersionStamp: stamp, Commands: []*command.Command{finish},
	}); err != nil {
		return err
	}
	return run.Get(ctx, nil)
}
