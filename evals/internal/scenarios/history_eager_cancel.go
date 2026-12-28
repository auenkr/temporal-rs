package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	queue "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/tasktoken"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var HistoryEagerCancel = Scenario{Name: "history_eager_cancel", Once: true, Run: func(ctx context.Context, env *Env) error {
	for _, mixed := range []bool{false, true} {
		if err := eagerCancelBatch(ctx, env, mixed); err != nil {
			return fmt.Errorf("same-task eager cancellation mixed=%t: %w", mixed, err)
		}
	}
	return nil
}}

func eagerCancelBatch(ctx context.Context, env *Env, mixed bool) error {
	id := uuid.NewString()
	workflow := resetWorkflow{env: env, id: id, queue: "eager-wf-" + id}
	activityQueue := &queue.TaskQueue{Name: "eager-cancel-" + id, Kind: enums.TASK_QUEUE_KIND_NORMAL}
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: workflow.queue}, "eager-cancel")
	if err != nil {
		return err
	}
	task, err := workflow.poll(ctx, run.GetRunID())
	if err != nil || task.GetStartedEventId() != 3 || task.GetAttempt() != 1 {
		return fmt.Errorf("initial task started=%d attempt=%d: %v", task.GetStartedEventId(), task.GetAttempt(), err)
	}
	schedule := func(name string) *command.Command {
		return &command.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &command.ScheduleActivityTaskCommandAttributes{
				ActivityId: name, ActivityType: &common.ActivityType{Name: "eager-cancel"}, TaskQueue: activityQueue,
				RequestEagerExecution: true, StartToCloseTimeout: durationpb.New(time.Minute), Input: payloads.EncodeString(name),
			},
		}}
	}
	commands := []*command.Command{schedule("removed")}
	wantInline, pending := 0, ""
	if mixed {
		commands = append(commands, schedule("survivor"))
		wantInline, pending = 1, "6"
	}
	commands = append(commands, &command.Command{CommandType: enums.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK, Attributes: &command.Command_RequestCancelActivityTaskCommandAttributes{
		RequestCancelActivityTaskCommandAttributes: &command.RequestCancelActivityTaskCommandAttributes{ScheduledEventId: 5},
	}})
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	api := wf.NewWorkflowServiceClient(conn)
	response, err := api.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace, Identity: "eager-worker", TaskToken: task.TaskToken, Commands: commands,
	})
	if err != nil || len(response.GetActivityTasks()) != wantInline {
		return fmt.Errorf("inline=%d want=%d: %v", len(response.GetActivityTasks()), wantInline, err)
	}
	checkRows := func(want string) error {
		rows, err := chainSQL(ctx, id, `SELECT schedule_id FROM activity_info_maps WHERE workflow_id=:'wid' ORDER BY schedule_id;`)
		if err != nil || rows != want {
			return fmt.Errorf("persisted pending schedules=%q want=%q: %v", rows, want, err)
		}
		rows, err = chainSQL(ctx, activityQueue.Name, `SELECT (SELECT count(*) FROM tasks WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0)
            + (SELECT count(*) FROM tasks_v2 WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0);`)
		if err != nil || rows != "0" {
			return fmt.Errorf("stored Matching activities=%q: %v", rows, err)
		}
		return nil
	}
	if err := checkRows(pending); err != nil {
		return err
	}
	if mixed {
		inline := response.ActivityTasks[0]
		token, err := tasktoken.NewSerializer().Deserialize(inline.GetTaskToken())
		if err != nil || token.GetScheduledEventId() != 6 || token.GetRunId() != run.GetRunID() || token.GetActivityId() != "survivor" || inline.GetActivityId() != "survivor" || inline.GetAttempt() != 1 || !proto.Equal(inline.GetInput(), payloads.EncodeString("survivor")) {
			return fmt.Errorf("incorrect survivor delivery event=%d id=%s: %v", token.GetScheduledEventId(), inline.GetActivityId(), err)
		}
		if _, err := api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, Identity: "eager-worker", TaskToken: inline.TaskToken, Result: inline.Input}); err != nil {
			return err
		}
	}
	quiet, cancel := context.WithTimeout(ctx, 30*time.Second)
	timer := time.AfterFunc(3*time.Second, cancel)
	defer timer.Stop()
	defer cancel()
	extra, err := api.PollActivityTaskQueue(quiet, &wf.PollActivityTaskQueueRequest{Namespace: env.Namespace, TaskQueue: activityQueue, Identity: "negative-control"})
	if ctx.Err() != nil || quiet.Err() != context.Canceled || status.Code(err) != codes.Canceled || extra != nil {
		return fmt.Errorf("unexpected Matching poll token=%t err=%v", len(extra.GetTaskToken()) != 0, err)
	}
	if err := checkRows(""); err != nil {
		return err
	}
	if err := workflow.completeTask(ctx, run.GetRunID(), true); err != nil {
		return err
	}
	events, err := workflow.history(ctx, run.GetRunID())
	if err != nil || len(events) != 11+3*wantInline || events[4].GetActivityTaskScheduledEventAttributes().GetActivityId() != "removed" || events[len(events)-1].GetWorkflowExecutionCompletedEventAttributes() == nil {
		return fmt.Errorf("unexpected history length=%d: %v", len(events), err)
	}
	requested := events[5+wantInline].GetActivityTaskCancelRequestedEventAttributes()
	canceled := events[6+wantInline].GetActivityTaskCanceledEventAttributes()
	if requested.GetScheduledEventId() != 5 || requested.GetWorkflowTaskCompletedEventId() != 4 || canceled.GetScheduledEventId() != 5 || canceled.GetStartedEventId() != 0 || canceled.GetLatestCancelRequestedEventId() != int64(6+wantInline) || canceled.GetIdentity() != "eager-worker" || !proto.Equal(canceled.GetDetails(), payloads.EncodeString("ACTIVITY_ID_NOT_STARTED")) || events[7+wantInline].GetWorkflowTaskScheduledEventAttributes() == nil {
		return fmt.Errorf("unexpected cancel request=%v canceled=%v", requested, canceled)
	}
	if mixed {
		started := events[9].GetActivityTaskStartedEventAttributes()
		completed := events[10].GetActivityTaskCompletedEventAttributes()
		if events[5].GetActivityTaskScheduledEventAttributes().GetActivityId() != "survivor" || started.GetScheduledEventId() != 6 || started.GetAttempt() != 1 || completed.GetScheduledEventId() != 6 || completed.GetStartedEventId() != 10 || !proto.Equal(completed.GetResult(), payloads.EncodeString("survivor")) {
			return fmt.Errorf("unexpected survivor start=%v completion=%v", started, completed)
		}
	}
	fmt.Printf("eager same-task cancel run=%s removed=5 pending=%q inline=%d Matching=0 quiet=3s events=%d\n", run.GetRunID(), pending, wantInline, len(events))
	return nil
}
