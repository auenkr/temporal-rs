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
	failure "go.temporal.io/api/failure/v1"
	history "go.temporal.io/api/history/v1"
	taskqueue "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	server "go.temporal.io/server/common"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func cancelWorkKind(kind string) bool {
	switch kind {
	case "cycles", "pending", "parallel", "inflight", "backoff", "buffered":
		return true
	}
	return false
}

func cancelWorkProbe(ctx context.Context, source *restoreCluster, req *wf.StartWorkflowExecutionRequest, run *common.WorkflowExecution, kind string) (*history.History, error) {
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
	ids := []string{"complete"}
	retry := kind == "backoff" || kind == "buffered"
	if kind == "parallel" || kind == "inflight" || retry {
		ids = append(ids, "second")
	}
	if kind == "buffered" {
		ids = append(ids, "trigger")
	}
	if retry {
		ids = append(ids, "retry")
	}
	if kind == "inflight" || retry {
		ids = append(ids, "running", "queued")
	}
	var schedules []*command.Command
	for _, id := range ids {
		cmd := activity(id)
		if id == "retry" {
			cmd.GetScheduleActivityTaskCommandAttributes().RetryPolicy.InitialInterval = durationpb.New(30 * time.Second)
		}
		queue := proto.Clone(req.TaskQueue).(*taskqueue.TaskQueue)
		queue.Name += "-" + id
		cmd.GetScheduleActivityTaskCommandAttributes().TaskQueue = queue
		schedules = append(schedules, cmd)
	}
	if kind == "inflight" || retry {
		schedules = append(schedules, timer("earlier", time.Minute))
	}
	if err := task(false, schedules...); err != nil {
		return nil, fmt.Errorf("schedule activity: %w", err)
	}
	tokens := make(map[string][]byte)
	for i, id := range ids {
		if id == "queued" {
			continue
		}
		queue := schedules[i].GetScheduleActivityTaskCommandAttributes().TaskQueue
		poll, err := client.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, Identity: req.Identity, TaskQueue: queue})
		if err != nil || !proto.Equal(poll.GetWorkflowExecution(), run) || poll.GetActivityId() != id || poll.Attempt != 1 {
			return nil, fmt.Errorf("cancel activity poll %s: %v", id, err)
		}
		tokens[id] = poll.TaskToken
		if id == "running" || id == "retry" {
			if _, err := client.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{
				Namespace: req.Namespace, Identity: req.Identity, TaskToken: poll.TaskToken, Details: activityBeat(run, 1),
			}); err != nil {
				return nil, err
			}
		}
	}
	if retry {
		prior := &failure.Failure{Message: run.RunId, FailureInfo: &failure.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "RetryProbe"},
		}}
		if _, err := client.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{
			Namespace: req.Namespace, Identity: req.Identity, TaskToken: tokens["retry"], Failure: prior,
		}); err != nil {
			return nil, err
		}
	}
	var active *wf.PollWorkflowTaskQueueResponse
	for _, id := range []string{"trigger", "second", "complete"} {
		if token := tokens[id]; token != nil {
			if _, err := client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: req.Namespace, Identity: req.Identity, TaskToken: token}); err != nil {
				return nil, err
			}
			if id == "trigger" {
				var err error
				active, err = client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: req.Namespace, Identity: req.Identity, TaskQueue: req.TaskQueue})
				if err != nil || !proto.Equal(active.GetWorkflowExecution(), run) {
					return nil, fmt.Errorf("start buffering task: %v", err)
				}
			}
		}
	}
	if active != nil {
		if _, err := client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: req.Namespace, Identity: req.Identity, TaskToken: active.TaskToken,
		}); err != nil {
			return nil, err
		}
	}
	if _, err := client.RequestCancelWorkflowExecution(ctx, &wf.RequestCancelWorkflowExecutionRequest{Namespace: req.Namespace, WorkflowExecution: run, Identity: req.Identity, RequestId: run.RunId}); err != nil {
		return nil, err
	}
	var commands []*command.Command
	if kind == "pending" {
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

func checkCancelWork(ctx context.Context, client hs.HistoryServiceClient, probe *rawBootstrap, want *pb.WorkflowMutableState, kind string) error {
	resp, err := client.DescribeMutableState(ctx, &hs.DescribeMutableStateRequest{NamespaceId: probe.ns, Execution: probe.run})
	got := resp.GetDatabaseMutableState()
	info := got.GetExecutionInfo()
	n, timers, completed := 0, 0, 1
	switch kind {
	case "pending":
		n, timers = 1, 1
	case "parallel":
		completed = 2
	case "inflight", "backoff", "buffered":
		n, timers, completed = 2, 1, 2
		if kind != "inflight" {
			n++
		}
		if kind == "buffered" {
			completed++
		}
		if err := checkEarlierWork(probe, want, kind); err != nil {
			return err
		}
	}
	work := func(s *pb.WorkflowMutableState) *pb.WorkflowMutableState {
		return &pb.WorkflowMutableState{ActivityInfos: s.GetActivityInfos(), TimerInfos: s.GetTimerInfos()}
	}
	if err != nil || got.GetExecutionState().GetStatus() != api.WORKFLOW_EXECUTION_STATUS_CANCELED ||
		got.GetExecutionState().GetRunId() != probe.run.RunId || !info.GetCancelRequested() || info.GetWorkflowTaskScheduledEventId() != 0 ||
		info.GetActivityCount() != int64(n+completed) || info.GetUserTimerCount() != int64(timers+1) || got.GetNextEventId() != int64(len(probe.want.Events)+1) ||
		len(got.GetBufferedEvents()) != 0 || len(got.GetActivityInfos()) != n || len(got.GetTimerInfos()) != timers || !proto.Equal(work(got), work(want)) {
		return fmt.Errorf("cancel work mismatch kind=%s activities=%d timers=%d requested=%t next=%d got=%v want=%v: %v", kind, info.GetActivityCount(), info.GetUserTimerCount(), info.GetCancelRequested(), got.GetNextEventId(), work(got), work(want), err)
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

// A retry-enabled activity can be running without a persisted start event.
// Require the heartbeat and transient start in the captured state instead.
func checkEarlierWork(probe *rawBootstrap, state *pb.WorkflowMutableState, kind string) error {
	scheduled := make(map[int64]string)
	started := make(map[int64]int64)
	var results []string
	var running, queued, timer, backoff bool
	var flush int64
	for _, e := range probe.want.Events {
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
			scheduled[e.EventId] = a.ActivityId
			row := state.ActivityInfos[e.EventId]
			if row != nil && (row.ScheduledEventId != e.EventId || row.ScheduledEventBatchId != a.WorkflowTaskCompletedEventId || row.ActivityId != a.ActivityId || (a.ActivityId != "retry" && row.Attempt != 1)) {
				return fmt.Errorf("activity schedule mismatch %s", a.ActivityId)
			}
			switch a.ActivityId {
			case "retry":
				backoff = row.GetAttempt() == 2 && row.StartedEventId == 0 && row.StartedTime == nil &&
					row.RetryLastFailure.GetMessage() == probe.run.RunId && row.LastAttemptCompleteTime != nil &&
					row.ScheduledTime.AsTime().After(state.ExecutionInfo.CloseTime.AsTime()) && proto.Equal(row.LastHeartbeatDetails, activityBeat(probe.run, 1))
				if !backoff {
					return fmt.Errorf("missing retry backoff: %v", row)
				}
			case "running":
				running = row.GetStartedEventId() == server.TransientEventID && row.StartedTime != nil && row.LastHeartbeatUpdateTime != nil && proto.Equal(row.LastHeartbeatDetails, activityBeat(probe.run, 1))
			case "queued":
				queued = row != nil && row.StartedEventId == 0 && row.StartedTime == nil && row.LastHeartbeatDetails == nil
			}
		}
		if a := e.GetTimerStartedEventAttributes(); a != nil && a.TimerId == "earlier" {
			timer = state.TimerInfos[a.TimerId].GetStartedEventId() == e.EventId
		}
		if e.GetWorkflowTaskCompletedEventAttributes() != nil && len(results) == 1 {
			flush = e.EventId
		}
		if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
			if kind == "buffered" && len(results) > 0 && (flush == 0 || e.EventId > flush+2 || len(results) != 1) {
				return fmt.Errorf("expected both transient starts immediately after task completion")
			}
			started[e.EventId] = a.ScheduledEventId
		}
		if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
			if started[a.StartedEventId] != a.ScheduledEventId || state.ActivityInfos[a.ScheduledEventId] != nil {
				return fmt.Errorf("activity completion link mismatch %d", e.EventId)
			}
			results = append(results, scheduled[a.ScheduledEventId])
		}
	}
	order := "second,complete"
	if kind == "buffered" {
		order = "trigger," + order
	}
	if !running || !queued || !timer || backoff != (kind != "inflight") || strings.Join(results, ",") != order {
		return fmt.Errorf("missing earlier work running=%t queued=%t timer=%t results=%v", running, queued, timer, results)
	}
	return nil
}
