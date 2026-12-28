package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/durationpb"
)

func VersionedEager() []Scenario {
	var cases []Scenario
	for _, mode := range []string{"eager-legacy", "eager-assigned"} {
		cases = append(cases, Scenario{Name: mode, Once: true, Run: func(ctx context.Context, env *Env) error {
			e, err := setupNamespace(ctx, env.Cluster, mode, false)
			if err != nil {
				return err
			}
			defer e.Close()
			return versionedEager(ctx, e, mode)
		}})
	}
	return cases
}

func versionedEager(ctx context.Context, e *Env, mode string) error {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	svc := e.Client.WorkflowService()
	q := &tq.TaskQueue{Name: mode + "-" + uuid.NewString(), Kind: enums.TASK_QUEUE_KIND_NORMAL}
	caps := &common.WorkerVersionCapabilities{BuildId: mode, UseVersioning: true}
	stamp := &common.WorkerVersionStamp{BuildId: mode, UseVersioning: true}
	if mode == "eager-legacy" {
		_, err := svc.UpdateWorkerBuildIdCompatibility(ctx, &wf.UpdateWorkerBuildIdCompatibilityRequest{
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
	// Both commands request eager execution on the workflow queue. Only the second opts into compatibility.
	req := &wf.RespondWorkflowTaskCompletedRequest{Namespace: e.Namespace, Identity: mode, TaskToken: poll.TaskToken, WorkerVersionStamp: stamp}
	for _, id := range []string{"default", "compatible"} {
		a := &command.ScheduleActivityTaskCommandAttributes{
			ActivityId: id, ActivityType: &common.ActivityType{Name: mode}, TaskQueue: q,
			RequestEagerExecution: true, UseWorkflowBuildId: id == "compatible", StartToCloseTimeout: durationpb.New(time.Minute),
		}
		req.Commands = append(req.Commands, &command.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}})
	}
	response, err := svc.RespondWorkflowTaskCompleted(ctx, req)
	if err != nil {
		return err
	}
	inline := response.GetActivityTasks()
	for _, a := range inline {
		fmt.Printf("%s inline=%s attempt=%d\n", mode, a.ActivityId, a.Attempt)
	}
	if len(inline) != 1 || inline[0].ActivityId != "compatible" {
		return fmt.Errorf("%s expected only compatible inline, got %d", mode, len(inline))
	}
	queued, err := svc.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: e.Namespace, TaskQueue: q, Identity: mode, WorkerVersionCapabilities: caps})
	if err != nil || queued.GetActivityId() != "default" {
		return fmt.Errorf("%s default poll id=%q err=%v", mode, queued.GetActivityId(), err)
	}
	for _, a := range []*wf.PollActivityTaskQueueResponse{inline[0], queued} {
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
		if err := e.wantEvents(ctx, run, kind, 2); err != nil {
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
