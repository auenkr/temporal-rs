package main

import (
	"context"
	"fmt"
	"time"

	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func openTaskMatches(state *pb.WorkflowMutableState, kind string) bool {
	if state.GetExecutionState().GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return false
	}
	info := state.GetExecutionInfo()
	switch kind {
	case "pending":
		return state.NextEventId == 3 && info.GetWorkflowTaskScheduledEventId() == 2 && info.GetWorkflowTaskStartedEventId() == 0
	case "workflow":
		return state.NextEventId == 4 && info.GetWorkflowTaskScheduledEventId() == 2 && info.GetWorkflowTaskStartedEventId() == 3
	case "activity":
		activity := state.ActivityInfos[5]
		return activity.GetActivityId() == "inflight" && activity.GetStartedTime() != nil && activity.GetStartedEventId() != 0
	}
	return false
}

func openSnapshotTask(ctx context.Context, client, destination wf.WorkflowServiceClient, name, ns, kind string) (*common.WorkflowExecution, *history.History, func() error, error) {
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(ns, "snapshot-"+kind+"-")
	req.WorkflowExecutionTimeout = durationpb.New(5 * time.Minute)
	req.WorkflowTaskTimeout = durationpb.New(2 * time.Minute)
	started, err := client.StartWorkflowExecution(ctx, req)
	if err != nil {
		return nil, nil, nil, err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	events, err := fullLocalHistory(ctx, client, name, run)
	if err != nil || len(events.GetEvents()) != 2 || events.Events[1].EventType != enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED {
		return nil, nil, nil, fmt.Errorf("open snapshot start: %v %v", events, err)
	}
	if kind == "pending" {
		return run, events, nil, nil
	}
	task, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: "snapshot-worker"})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || len(task.GetTaskToken()) == 0 {
		return nil, nil, nil, fmt.Errorf("poll source workflow task: %v", err)
	}
	respond := func(receiver wf.WorkflowServiceClient, action *command.Command) error {
		_, err := receiver.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Identity: "snapshot-worker", Commands: []*command.Command{action}})
		return err
	}
	complete := func() error {
		return respond(destination, &command.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{},
		}})
	}
	want := enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED
	if kind == "activity" {
		err := respond(client, &command.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &command.ScheduleActivityTaskCommandAttributes{
				ActivityId: "inflight", ActivityType: &common.ActivityType{Name: "snapshot"}, TaskQueue: req.TaskQueue, StartToCloseTimeout: durationpb.New(3 * time.Minute),
			},
		}})
		if err != nil {
			return nil, nil, nil, err
		}
		activity, err := client.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: "snapshot-worker"})
		if err != nil || !proto.Equal(activity.GetWorkflowExecution(), run) || activity.GetActivityId() != "inflight" || len(activity.GetTaskToken()) == 0 {
			return nil, nil, nil, fmt.Errorf("poll source activity: %v", err)
		}
		complete = func() error {
			_, err := destination.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: activity.TaskToken, Identity: "snapshot-worker"})
			return err
		}
		want = enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED
	}
	finish := func() error {
		if err := complete(); err != nil {
			return err
		}
		stored, err := fullLocalHistory(ctx, destination, name, run)
		if err != nil {
			return err
		}
		for _, event := range stored.Events {
			if event.EventType == want {
				fmt.Printf("original %s token persisted %s after takeover run=%s\n", kind, want, run.RunId)
				return nil
			}
		}
		return fmt.Errorf("missing %s after token completion", want)
	}
	return run, events, finish, nil
}
