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

func probeActivityHeartbeatDelivery(ctx context.Context, env *Env, logPath string) error {
	id := uuid.NewString()
	control := "temporal-sys/worker-commands/" + env.Namespace + "/" + id
	queue := &queuepb.TaskQueue{Name: id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	api := env.Client.WorkflowService()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowTaskTimeout: time.Minute}, waitWorkflow)
	if err != nil {
		return err
	}
	probe := resetWorkflow{env: env, id: id, queue: id}
	if err := probe.sendCommands(ctx, run.GetRunID(), &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
				ActivityId: "a", ActivityType: &commonpb.ActivityType{Name: "activity"}, TaskQueue: queue,
				StartToCloseTimeout: durationpb.New(time.Minute), HeartbeatTimeout: durationpb.New(30 * time.Second),
			},
		},
	}); err != nil {
		return err
	}
	if err := probe.signal(ctx, run.GetRunID(), "open-task"); err != nil {
		return err
	}
	task, err := api.PollWorkflowTaskQueue(ctx, &ws.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace, Identity: id, WorkerInstanceKey: id, WorkerControlTaskQueue: control, TaskQueue: queue,
		Capabilities: &ws.PollWorkflowTaskQueueRequest_Capabilities{SupportsWorkflowHeartbeatNotification: true},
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
	activity, err := api.PollActivityTaskQueue(ctx, &ws.PollActivityTaskQueueRequest{Namespace: env.Namespace, TaskQueue: queue, Identity: id})
	if err != nil || activity.GetWorkflowExecution().GetRunId() != run.GetRunID() || activity.GetActivityId() != "a" || len(activity.GetTaskToken()) == 0 {
		return fmt.Errorf("activity poll: %v", err)
	}
	if _, err := api.RecordActivityTaskHeartbeat(ctx, &ws.RecordActivityTaskHeartbeatRequest{Namespace: env.Namespace, TaskToken: activity.TaskToken, Identity: id}); err != nil {
		return err
	}
	checkSends := func(want int) error {
		log, err := os.ReadFile(logPath)
		if err != nil {
			return err
		}
		return equal("activity-triggered dispatches", bytes.Count(log, []byte("WHN_SEND "+control+" ")), want)
	}
	select {
	case err := <-received:
		return fmt.Errorf("activity progress triggered notification: %v", err)
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2500 * time.Millisecond):
	}
	if err := checkSends(0); err != nil {
		return err
	}
	if _, err := api.RespondActivityTaskCompleted(ctx, &ws.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, TaskToken: activity.TaskToken, Identity: id}); err != nil {
		return err
	}
	select {
	case err := <-received:
		if err != nil {
			return err
		}
	case <-time.After(5 * time.Second):
		return fmt.Errorf("missing notification after activity completion")
	}
	if err := probe.signal(ctx, run.GetRunID(), "later"); err != nil {
		return err
	}
	select {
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
	if err != nil || len(events) != 16 {
		return fmt.Errorf("activity history length=%d: %v", len(events), err)
	}
	completed := events[11].GetActivityTaskCompletedEventAttributes()
	if events[4].GetActivityTaskScheduledEventAttributes().GetActivityId() != "a" ||
		events[5].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "open-task" ||
		events[8].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 8 ||
		events[9].GetActivityTaskStartedEventAttributes().GetScheduledEventId() != 5 ||
		events[10].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "later" ||
		completed.GetScheduledEventId() != 5 || completed.GetStartedEventId() != 10 ||
		events[15].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 15 {
		return fmt.Errorf("unexpected activity or workflow event linkage")
	}
	rows, err := chainSQL(ctx, id, `SELECT count(*) FROM eval_whn_outbound WHERE position(convert_to(:'wid','UTF8') IN data)>0;`)
	if err != nil || rows != "0" {
		return fmt.Errorf("activity outbound rows=%s: %v", rows, err)
	}
	if err := checkSends(1); err != nil {
		return err
	}
	fmt.Println("activity progress=0 completion=1 later_signal=0 outbound=0")
	return nil
}
