package scenarios

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	queuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/durationpb"
)

func probeBufferedHeartbeat(ctx context.Context, env *Env, logPath, input string, capable bool) error {
	id := uuid.NewString()
	control := "temporal-sys/worker-commands/" + env.Namespace + "/" + id
	queue := &queuepb.TaskQueue{Name: id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	api := env.Client.WorkflowService()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowTaskTimeout: time.Minute}, waitWorkflow)
	if err != nil {
		return err
	}
	probe := resetWorkflow{env: env, id: id, queue: id}
	child := resetWorkflow{env: env, id: id + "-child", queue: uuid.NewString()}
	command := &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
				ActivityId: "a", ActivityType: &commonpb.ActivityType{Name: "activity"}, TaskQueue: queue,
				StartToCloseTimeout: durationpb.New(time.Minute), HeartbeatTimeout: durationpb.New(30 * time.Second),
			},
		},
	}
	switch input {
	case "child":
		command = &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
				StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
					WorkflowId: child.id, WorkflowType: &commonpb.WorkflowType{Name: "whn-child"},
					TaskQueue: &queuepb.TaskQueue{Name: child.queue}, ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_TERMINATE,
				},
			},
		}
	case "timer":
		command = &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_START_TIMER,
			Attributes: &commandpb.Command_StartTimerCommandAttributes{
				StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{TimerId: "wake", StartToFireTimeout: durationpb.New(8 * time.Second)},
			},
		}
	}
	if err := probe.sendCommands(ctx, run.GetRunID(), command); err != nil {
		return err
	}
	if input != "child" {
		if err := probe.signal(ctx, run.GetRunID(), "open-task"); err != nil {
			return err
		}
	}
	task, err := api.PollWorkflowTaskQueue(ctx, &ws.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace, Identity: id, WorkerInstanceKey: id, WorkerControlTaskQueue: control, TaskQueue: queue,
		Capabilities: &ws.PollWorkflowTaskQueueRequest_Capabilities{SupportsWorkflowHeartbeatNotification: capable},
	})
	if err != nil || task.GetWorkflowExecution().GetRunId() != run.GetRunID() || task.GetStartedEventId() != 8 || len(task.GetTaskToken()) == 0 {
		return fmt.Errorf("expected workflow task 8: %v", err)
	}
	pollCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	received := make(chan error, 1)
	go func() { received <- receiveHeartbeat(pollCtx, api, env.Namespace, control, task) }()
	if err := eventually(ctx, 5*time.Second, func() error {
		log, err := os.ReadFile(logPath)
		if err != nil || !bytes.Contains(log, []byte("WHN_POLL "+control+"\n")) {
			return fmt.Errorf("control poll not ready: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	var activity *ws.PollActivityTaskQueueResponse
	var childRun string
	switch input {
	case "activity":
		activity, err = api.PollActivityTaskQueue(ctx, &ws.PollActivityTaskQueueRequest{Namespace: env.Namespace, TaskQueue: queue, Identity: id})
		if err != nil || activity.GetWorkflowExecution().GetRunId() != run.GetRunID() || activity.GetActivityId() != "a" || len(activity.GetTaskToken()) == 0 {
			return fmt.Errorf("activity poll: %v", err)
		}
		if _, err := api.RecordActivityTaskHeartbeat(ctx, &ws.RecordActivityTaskHeartbeatRequest{Namespace: env.Namespace, TaskToken: activity.TaskToken, Identity: id}); err != nil {
			return err
		}
	case "child":
		history, err := probe.history(ctx, run.GetRunID())
		if err != nil || len(history) != 8 {
			return fmt.Errorf("parent history length=%d: %v", len(history), err)
		}
		started := history[5].GetChildWorkflowExecutionStartedEventAttributes()
		childRun = started.GetWorkflowExecution().GetRunId()
		if childRun == "" || started.GetInitiatedEventId() != 5 || started.GetWorkflowExecution().GetWorkflowId() != child.id {
			return fmt.Errorf("invalid child start linkage")
		}
	}
	checkSends := func(want int) error {
		log, err := os.ReadFile(logPath)
		if err != nil {
			return err
		}
		return equal("buffered input dispatches", bytes.Count(log, []byte("WHN_SEND "+control+" ")), want)
	}
	select {
	case err := <-received:
		return fmt.Errorf("premature notification: %v", err)
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2500 * time.Millisecond):
	}
	if err := checkSends(0); err != nil {
		return err
	}
	switch input {
	case "activity":
		if _, err := api.RespondActivityTaskCompleted(ctx, &ws.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, TaskToken: activity.TaskToken, Identity: id}); err != nil {
			return err
		}
	case "child":
		if err := child.completeTask(ctx, childRun, true); err != nil {
			return err
		}
	}
	if err := eventually(ctx, 15*time.Second, func() error {
		count, err := chainSQL(ctx, id, `SELECT count(*) FROM buffered_events WHERE workflow_id=:'wid';`)
		if err != nil || count == "0" || count == "" {
			return fmt.Errorf("no committed buffered input: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	want := 0
	if capable {
		want = 1
		select {
		case err := <-received:
			if err != nil {
				return err
			}
		case <-time.After(5 * time.Second):
			return fmt.Errorf("missing notification after buffered input")
		}
		if err := checkSends(1); err != nil {
			return err
		}
	}
	if err := probe.signal(ctx, run.GetRunID(), "later"); err != nil {
		return err
	}
	select {
	case err := <-received:
		return fmt.Errorf("unexpected control poll completion: %v", err)
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2500 * time.Millisecond):
	}
	if _, err := api.RespondWorkflowTaskCompleted(ctx, &ws.RespondWorkflowTaskCompletedRequest{Namespace: env.Namespace, Identity: id, TaskToken: task.TaskToken}); err != nil {
		return err
	}
	if err := probe.completeTask(ctx, run.GetRunID(), true); err != nil {
		return err
	}
	events, err := probe.history(ctx, run.GetRunID())
	length := 15
	if input == "activity" {
		length = 16
	}
	if err != nil || len(events) != length {
		return fmt.Errorf("history length=%d: %v", len(events), err)
	}
	if events[8].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 8 ||
		events[length-1].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != int64(length-1) ||
		(input != "child" && events[5].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "open-task") {
		return fmt.Errorf("unexpected workflow event linkage")
	}
	later := 10
	switch input {
	case "activity":
		completed := events[11].GetActivityTaskCompletedEventAttributes()
		if events[4].GetActivityTaskScheduledEventAttributes().GetActivityId() != "a" || events[9].GetActivityTaskStartedEventAttributes().GetScheduledEventId() != 5 || completed.GetScheduledEventId() != 5 || completed.GetStartedEventId() != 10 {
			return fmt.Errorf("unexpected activity linkage")
		}
	case "child":
		later = 9
		completed := events[10].GetChildWorkflowExecutionCompletedEventAttributes()
		if events[4].GetStartChildWorkflowExecutionInitiatedEventAttributes().GetWorkflowId() != child.id || completed.GetInitiatedEventId() != 5 || completed.GetStartedEventId() != 6 || completed.GetWorkflowExecution().GetRunId() != childRun || completed.GetWorkflowExecution().GetWorkflowId() != child.id {
			return fmt.Errorf("unexpected child completion linkage")
		}
	case "timer":
		fired := events[9].GetTimerFiredEventAttributes()
		if events[4].GetTimerStartedEventAttributes().GetTimerId() != "wake" || fired.GetTimerId() != "wake" || fired.GetStartedEventId() != 5 {
			return fmt.Errorf("unexpected timer linkage")
		}
	}
	if events[later].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "later" {
		return fmt.Errorf("missing later signal")
	}
	rows, err := chainSQL(ctx, id, `SELECT count(*) FROM eval_whn_outbound WHERE position(convert_to(:'wid','UTF8') IN data)>0;`)
	if err != nil || rows != "0" {
		return fmt.Errorf("outbound rows=%s: %v", rows, err)
	}
	if err := checkSends(want); err != nil {
		return err
	}
	fmt.Printf("input=%s capable=%t sends=%d later_signal=0 outbound=0\n", input, capable, want)
	return nil
}
