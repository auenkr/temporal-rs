package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func cancelWorkProbe(ctx context.Context, source *restoreCluster, req *wf.StartWorkflowExecutionRequest, run *common.WorkflowExecution, pending bool) (*history.History, error) {
	client := source.workflow
	task := func(force bool, commands ...*command.Command) error {
		poll, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: req.Namespace, Identity: req.Identity, TaskQueue: req.TaskQueue})
		if err != nil || !proto.Equal(poll.GetWorkflowExecution(), run) {
			return fmt.Errorf("cancel workflow task: %v", err)
		}
		_, err = client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: req.Namespace, Identity: req.Identity, TaskToken: poll.TaskToken, Commands: commands, ForceCreateNewWorkflowTask: force,
		})
		return err
	}
	timer := func(id string, delay time.Duration) *command.Command {
		return &command.Command{CommandType: api.COMMAND_TYPE_START_TIMER, Attributes: &command.Command_StartTimerCommandAttributes{
			StartTimerCommandAttributes: &command.StartTimerCommandAttributes{TimerId: id, StartToFireTimeout: durationpb.New(delay)},
		}}
	}
	activity := func(id string) *command.Command {
		return &command.Command{CommandType: api.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &command.ScheduleActivityTaskCommandAttributes{
				ActivityId: id, TaskQueue: req.TaskQueue, ActivityType: &common.ActivityType{Name: "cancel-probe"},
				StartToCloseTimeout: durationpb.New(10 * time.Second), ScheduleToCloseTimeout: durationpb.New(time.Minute),
				RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), BackoffCoefficient: 2, MaximumAttempts: 3},
			},
		}}
	}
	if err := task(true); err != nil {
		return nil, fmt.Errorf("force intervening task: %w", err)
	}
	if err := task(false, timer("fire", time.Second)); err != nil {
		return nil, fmt.Errorf("schedule firing timer: %w", err)
	}
	if err := task(false, activity("complete")); err != nil {
		return nil, fmt.Errorf("schedule activity: %w", err)
	}
	poll, err := client.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, Identity: req.Identity, TaskQueue: req.TaskQueue})
	if err != nil || !proto.Equal(poll.GetWorkflowExecution(), run) || poll.GetActivityId() != "complete" {
		return nil, fmt.Errorf("cancel activity poll: %v", err)
	}
	if _, err := client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: req.Namespace, Identity: req.Identity, TaskToken: poll.TaskToken}); err != nil {
		return nil, err
	}
	if _, err := client.RequestCancelWorkflowExecution(ctx, &wf.RequestCancelWorkflowExecutionRequest{Namespace: req.Namespace, WorkflowExecution: run, Identity: req.Identity, RequestId: run.RunId}); err != nil {
		return nil, err
	}
	var commands []*command.Command
	if pending {
		commands = append(commands, timer("pending", time.Minute), activity("pending"))
	}
	commands = append(commands, &command.Command{CommandType: api.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION, Attributes: &command.Command_CancelWorkflowExecutionCommandAttributes{
		CancelWorkflowExecutionCommandAttributes: &command.CancelWorkflowExecutionCommandAttributes{},
	}})
	if err := task(false, commands...); err != nil {
		return nil, fmt.Errorf("cancel after work: %w", err)
	}
	want, err := fullLocalHistory(ctx, client, req.Namespace, run)
	if err != nil || len(want.GetEvents()) == 0 || want.Events[len(want.Events)-1].GetWorkflowExecutionCanceledEventAttributes() == nil {
		return nil, fmt.Errorf("expected canceled history: %v", err)
	}
	return want, nil
}

// Record inserts so a fast queue processor cannot hide resurrected work.
func observeCancelWork(ctx context.Context, receiver *restoreCluster) error {
	_, err := (&workerCluster{restoreCluster: receiver}).sql(ctx, `CREATE TABLE cancel_work(kind text, data bytea);
CREATE FUNCTION observe_cancel_work() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO cancel_work VALUES (TG_TABLE_NAME, NEW.data); RETURN NEW; END $$;
CREATE TRIGGER observe_cancel_transfer AFTER INSERT ON transfer_tasks FOR EACH ROW EXECUTE FUNCTION observe_cancel_work();
CREATE TRIGGER observe_cancel_timer AFTER INSERT ON timer_tasks FOR EACH ROW EXECUTE FUNCTION observe_cancel_work();`)
	return err
}

func checkCancelWork(ctx context.Context, client hs.HistoryServiceClient, probe *rawBootstrap, want *pb.WorkflowMutableState, pending bool) error {
	resp, err := client.DescribeMutableState(ctx, &hs.DescribeMutableStateRequest{NamespaceId: probe.ns, Execution: probe.run})
	got := resp.GetDatabaseMutableState()
	info := got.GetExecutionInfo()
	n := 0
	if pending {
		n = 1
	}
	work := func(s *pb.WorkflowMutableState) *pb.WorkflowMutableState {
		return &pb.WorkflowMutableState{ActivityInfos: s.GetActivityInfos(), TimerInfos: s.GetTimerInfos()}
	}
	if err != nil || got.GetExecutionState().GetStatus() != api.WORKFLOW_EXECUTION_STATUS_CANCELED ||
		got.GetExecutionState().GetRunId() != probe.run.RunId || !info.GetCancelRequested() || info.GetWorkflowTaskScheduledEventId() != 0 ||
		info.GetActivityCount() != int64(n+1) || info.GetUserTimerCount() != int64(n+1) || got.GetNextEventId() != int64(len(probe.want.Events)+1) ||
		len(got.GetBufferedEvents()) != 0 || len(got.GetActivityInfos()) != n || len(got.GetTimerInfos()) != n || !proto.Equal(work(got), work(want)) {
		return fmt.Errorf("cancel work mismatch pending=%t activities=%d timers=%d requested=%t next=%d got=%v want=%v: %v", pending, info.GetActivityCount(), info.GetUserTimerCount(), info.GetCancelRequested(), got.GetNextEventId(), work(got), work(want), err)
	}
	rows, err := (&workerCluster{restoreCluster: probe.receiver}).sql(ctx, "SELECT kind,encode(data,'hex') FROM cancel_work")
	if err != nil {
		return err
	}
	for _, row := range strings.Fields(rows) {
		kind, encoded, _ := strings.Cut(row, "|")
		data, err := hex.DecodeString(encoded)
		if err != nil {
			return err
		}
		if kind == "transfer_tasks" {
			var task pb.TransferTaskInfo
			if proto.Unmarshal(data, &task) != nil || (task.RunId == probe.run.RunId && task.TaskType == enums.TASK_TYPE_TRANSFER_ACTIVITY_TASK) {
				return fmt.Errorf("invalid closed activity transfer %v", &task)
			}
		} else {
			var task pb.TimerTaskInfo
			if proto.Unmarshal(data, &task) != nil || (task.RunId == probe.run.RunId && (task.TaskType == enums.TASK_TYPE_USER_TIMER || task.TaskType == enums.TASK_TYPE_ACTIVITY_TIMEOUT || task.TaskType == enums.TASK_TYPE_ACTIVITY_RETRY_TIMER)) {
				return fmt.Errorf("invalid closed timer %v", &task)
			}
		}
	}
	fmt.Printf("cancel work rows=%d exact=true no activity or user timer dispatch\n", n)
	return nil
}
