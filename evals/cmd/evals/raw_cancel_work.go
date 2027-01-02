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
	case "parallel-timeouts", "buffered-timeouts", "completed-timeouts", "failed-timeouts", "drained-completed", "drained-failed", "timer-free-completed", "timer-free-failed":
		return true
	case "cycles", "pending", "parallel", "inflight", "backoff", "buffered", "commands", "no-beat", "timeout", "exhausted", "cutoff", "expired":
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
	if kind != "timer-free-completed" {
		if err := task(true); err != nil {
			return nil, fmt.Errorf("force intervening task: %w", err)
		}
	}
	if !timerFreeTimeouts(kind) {
		if err := task(false, timer("fire", time.Second)); err != nil {
			return nil, fmt.Errorf("schedule firing timer: %w", err)
		}
	}
	ids := []string{"complete"}
	terminalRoot := drainedTimeouts(kind) || kind == "completed-timeouts" || kind == "failed-timeouts"
	parallelTimeout := kind == "parallel-timeouts" || kind == "buffered-timeouts" || terminalRoot
	if parallelTimeout {
		ids = []string{"mixed", "heartbeat", "deadline"}
		if !drainedTimeouts(kind) {
			ids = append(ids, "queued")
		}
		if kind == "timer-free-failed" {
			// Retry the trigger before starting the other heartbeat clocks.
			ids = append([]string{"trigger"}, ids...)
		} else if bufferedTimeouts(kind) {
			ids = append(ids, "trigger")
		}
	}
	terminalTimeout := kind == "exhausted" || kind == "cutoff" || kind == "expired"
	if terminalTimeout {
		ids = []string{kind}
	}
	buffered := kind == "buffered" || kind == "commands"
	noBeat := kind == "no-beat" || kind == "timeout"
	retry := kind == "backoff" || buffered || noBeat
	if kind == "parallel" || kind == "inflight" || retry {
		ids = append(ids, "second")
	}
	if buffered {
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
		if kind == "timer-free-failed" && id == "trigger" {
			cmd.GetScheduleActivityTaskCommandAttributes().HeartbeatTimeout = durationpb.New(time.Second)
		}
		if parallelTimeout && id != "queued" && id != "trigger" {
			a := cmd.GetScheduleActivityTaskCommandAttributes()
			a.RetryPolicy.MaximumAttempts = 2
			if id == "heartbeat" {
				a.RetryPolicy.MaximumAttempts = heartbeatAttempts(kind)
				if drainedTimeouts(kind) {
					a.RetryPolicy.MaximumInterval = durationpb.New(time.Second)
				}
			}
			if id == "deadline" {
				a.StartToCloseTimeout = durationpb.New(2 * time.Second)
			} else {
				a.HeartbeatTimeout = durationpb.New(time.Second)
			}
		}
		if terminalTimeout {
			a := cmd.GetScheduleActivityTaskCommandAttributes()
			a.StartToCloseTimeout = durationpb.New(time.Second)
			if kind == "cutoff" {
				a.ScheduleToCloseTimeout = durationpb.New(8 * time.Second)
				a.RetryPolicy.BackoffCoefficient = 10
			} else if kind == "expired" {
				a.ScheduleToCloseTimeout = durationpb.New(4 * time.Second)
			}
		}
		if id == "retry" {
			cmd.GetScheduleActivityTaskCommandAttributes().RetryPolicy.InitialInterval = durationpb.New(30 * time.Second)
			if kind == "timeout" {
				cmd.GetScheduleActivityTaskCommandAttributes().StartToCloseTimeout = durationpb.New(time.Second)
			}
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
		if kind == "timer-free-failed" && id == "trigger" {
			retryCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
			next, err := client.PollActivityTaskQueue(retryCtx, &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, Identity: req.Identity, TaskQueue: queue})
			cancel()
			if err != nil || !proto.Equal(next.GetWorkflowExecution(), run) || next.GetActivityId() != id || next.GetAttempt() != 2 || next.GetHeartbeatDetails() != nil {
				return nil, fmt.Errorf("invalid trigger retry: %v", err)
			}
			tokens[id] = next.TaskToken
		}
		if terminalTimeout {
			if err := awaitTerminalTimeout(ctx, client, req, run, queue, kind); err != nil {
				return nil, err
			}
		}
		if id == "running" || (id == "retry" && !noBeat) {
			if _, err := client.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{
				Namespace: req.Namespace, Identity: req.Identity, TaskToken: poll.TaskToken, Details: activityBeat(run, 1),
			}); err != nil {
				return nil, err
			}
		}
	}
	if kind == "timeout" {
		if err := awaitRestoreFor(ctx, 8*time.Second, "start-to-close retry", func(ctx context.Context) error {
			desc, err := client.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: req.Namespace, Execution: run})
			if err != nil {
				return err
			}
			for _, a := range desc.PendingActivities {
				if a.ActivityId == "retry" && a.Attempt == 2 && a.LastFailure.GetTimeoutFailureInfo().GetTimeoutType() == api.TIMEOUT_TYPE_START_TO_CLOSE {
					return nil
				}
			}
			return fmt.Errorf("waiting for retry after timeout")
		}); err != nil {
			return nil, err
		}
	} else if retry {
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
	if parallelTimeout {
		if err := parallelTimeoutAttempts(ctx, client, req, run, schedules, tokens, kind); err != nil {
			return nil, err
		}
	}
	if active != nil {
		var work []*command.Command
		if kind == "commands" {
			work = []*command.Command{timer("flush", time.Minute), activity("flush")}
		}
		if _, err := client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: req.Namespace, Identity: req.Identity, TaskToken: active.TaskToken, Commands: work,
		}); err != nil {
			return nil, err
		}
	}
	if terminalRoot {
		return closeParallelTimeouts(ctx, client, req, run, kind, task)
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
	if terminalTimeout {
		if err := checkTerminalTimeout(want, kind); err != nil {
			return nil, err
		}
	}
	if parallelTimeout {
		if err := checkParallelTimeouts(want, run, kind); err != nil {
			return nil, err
		}
	}
	return want, nil
}

func awaitTerminalTimeout(ctx context.Context, client wf.WorkflowServiceClient, req *wf.StartWorkflowExecutionRequest, run *common.WorkflowExecution, queue *taskqueue.TaskQueue, kind string) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	last := int32(3)
	if kind != "exhausted" {
		last = 2
	}
	for attempt := int32(2); attempt <= last; attempt++ {
		var due time.Time
		if err := awaitRestoreFor(ctx, 6*time.Second, "timeout backoff", func(ctx context.Context) error {
			desc, err := client.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: req.Namespace, Execution: run})
			if err != nil || len(desc.GetPendingActivities()) != 1 {
				return fmt.Errorf("expected one pending timeout activity: %v", err)
			}
			a := desc.PendingActivities[0]
			if a.ActivityId != kind || a.Attempt != attempt || a.NextAttemptScheduleTime == nil || a.LastFailure.GetTimeoutFailureInfo().GetTimeoutType() != api.TIMEOUT_TYPE_START_TO_CLOSE {
				return fmt.Errorf("waiting for %s attempt %d: %v", kind, attempt, a)
			}
			due = a.NextAttemptScheduleTime.AsTime()
			return nil
		}); err != nil {
			return err
		}
		fmt.Printf("LOW timeout kind=%s attempt=%d due=%s\n", kind, attempt, due)
		if kind == "expired" {
			break // Leave the retry unclaimed across schedule-to-close.
		}
		poll, err := client.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, Identity: req.Identity, TaskQueue: queue})
		if err != nil || !proto.Equal(poll.GetWorkflowExecution(), run) || poll.ActivityId != kind || poll.Attempt != attempt || poll.StartedTime.AsTime().Before(due) {
			return fmt.Errorf("wrong %s timeout retry %d: %v %v", kind, attempt, poll, err)
		}
	}
	return awaitRestoreFor(ctx, 8*time.Second, "terminal timeout", func(ctx context.Context) error {
		desc, err := client.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: req.Namespace, Execution: run})
		if err != nil || len(desc.GetPendingActivities()) != 0 || desc.GetPendingWorkflowTask() == nil {
			return fmt.Errorf("waiting for terminal %s: %v", kind, err)
		}
		return nil
	})
}

func checkTerminalTimeout(h *history.History, kind string) error {
	var schedule, start, end *history.HistoryEvent
	for _, e := range h.Events {
		switch e.EventType {
		case api.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
			schedule = e
		case api.EVENT_TYPE_ACTIVITY_TASK_STARTED:
			if start != nil {
				return fmt.Errorf("unexpected persisted intermediate attempt")
			}
			start = e
		case api.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
			end = e
		}
	}
	a := end.GetActivityTaskTimedOutEventAttributes()
	if a == nil || schedule.GetActivityTaskScheduledEventAttributes().GetActivityId() != kind || a.ScheduledEventId != schedule.EventId || a.StartedEventId != start.GetEventId() || a.Failure.GetCause().GetTimeoutFailureInfo().GetTimeoutType() != api.TIMEOUT_TYPE_START_TO_CLOSE {
		return fmt.Errorf("invalid %s timeout link: %v start=%v", kind, a, start)
	}
	expires := schedule.EventTime.AsTime().Add(schedule.GetActivityTaskScheduledEventAttributes().ScheduleToCloseTimeout.AsDuration())
	wantType, state, attempt := api.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, api.RETRY_STATE_TIMEOUT, int32(2)
	if kind == "exhausted" {
		wantType, state, attempt = api.TIMEOUT_TYPE_START_TO_CLOSE, api.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED, 3
	}
	if a.RetryState != state || a.Failure.GetTimeoutFailureInfo().GetTimeoutType() != wantType || (kind == "expired") != !end.EventTime.AsTime().Before(expires) {
		return fmt.Errorf("wrong %s timeout outcome: %v expires=%s", kind, end, expires)
	}
	if kind == "expired" {
		if start != nil {
			return fmt.Errorf("unclaimed retry acquired a start")
		}
	} else if s := start.GetActivityTaskStartedEventAttributes(); s == nil || s.ScheduledEventId != schedule.EventId || s.Attempt != attempt || !proto.Equal(s.LastFailure, a.Failure.Cause) {
		return fmt.Errorf("invalid final %s attempt: %v", kind, start)
	}
	fmt.Printf("LOW terminal timeout kind=%s schedule=%d start=%d end=%d state=%s expires=%s\n", kind, schedule.EventId, start.GetEventId(), end.EventId, state, expires)
	return nil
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
	case "parallel-timeouts", "buffered-timeouts", "completed-timeouts", "failed-timeouts", "drained-completed", "drained-failed", "timer-free-completed", "timer-free-failed":
		n, completed = 1, 3
		if drainedTimeouts(kind) {
			n = 0
		}
		if bufferedTimeouts(kind) {
			completed++
		}
		for id, row := range want.ActivityInfos {
			if row.ActivityId != "queued" || row.ScheduledEventId != id || row.Attempt != 1 || row.StartedEventId != 0 {
				return fmt.Errorf("unexpected pending timeout sibling: %v", row)
			}
		}
	case "pending":
		n, timers = 1, 1
	case "parallel":
		completed = 2
	case "inflight", "backoff", "buffered", "commands", "no-beat", "timeout":
		n, timers, completed = 2, 1, 2
		if kind != "inflight" {
			n++
		}
		if kind == "buffered" || kind == "commands" {
			completed++
		}
		if kind == "commands" {
			n++
			timers++
		}
		if err := checkEarlierWork(probe, want, kind); err != nil {
			return err
		}
	}
	work := func(s *pb.WorkflowMutableState) *pb.WorkflowMutableState {
		return &pb.WorkflowMutableState{ActivityInfos: s.GetActivityInfos(), TimerInfos: s.GetTimerInfos()}
	}
	status := api.WORKFLOW_EXECUTION_STATUS_CANCELED
	if kind == "completed-timeouts" || kind == "drained-completed" || kind == "timer-free-completed" {
		status = api.WORKFLOW_EXECUTION_STATUS_COMPLETED
	} else if failedTimeouts(kind) {
		status = api.WORKFLOW_EXECUTION_STATUS_FAILED
	}
	totalTimers := timers
	if !timerFreeTimeouts(kind) {
		totalTimers++
	}
	if kind == "continue" || kind == "continued" {
		totalTimers = 0
		first, next := probe.run.RunId, ""
		if probe.next != nil {
			status, next = api.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW, probe.next.run.RunId
		} else {
			completed, status = 0, api.WORKFLOW_EXECUTION_STATUS_COMPLETED
			first = probe.want.Events[0].GetWorkflowExecutionStartedEventAttributes().GetContinuedExecutionRunId()
		}
		for _, state := range []*pb.WorkflowMutableState{want, got} {
			link := state.GetExecutionInfo()
			if link.GetFirstExecutionRunId() != first || link.GetNewExecutionRunId() != next || link.GetAttempt() != 1 {
				return fmt.Errorf("wrong %s run links first=%s next=%s attempt=%d", kind, link.GetFirstExecutionRunId(), link.GetNewExecutionRunId(), link.GetAttempt())
			}
		}
	}
	if err != nil || got.GetExecutionState().GetStatus() != status || want.GetExecutionState().GetStatus() != status ||
		got.GetExecutionState().GetRunId() != probe.run.RunId || info.GetCancelRequested() != (status == api.WORKFLOW_EXECUTION_STATUS_CANCELED) || info.GetWorkflowTaskScheduledEventId() != 0 ||
		info.GetActivityCount() != int64(n+completed) || info.GetUserTimerCount() != int64(totalTimers) || got.GetNextEventId() != int64(len(probe.want.Events)+1) ||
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
	var flushTimer, flushActivity bool
	for _, e := range probe.want.Events {
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
			scheduled[e.EventId] = a.ActivityId
			row := state.ActivityInfos[e.EventId]
			if row != nil && (row.ScheduledEventId != e.EventId || row.ScheduledEventBatchId != a.WorkflowTaskCompletedEventId || row.ActivityId != a.ActivityId || (a.ActivityId != "retry" && row.Attempt != 1)) {
				return fmt.Errorf("activity schedule mismatch %s", a.ActivityId)
			}
			switch a.ActivityId {
			case "retry":
				if row == nil || row.ScheduledTime == nil || row.RetryExpirationTime == nil {
					return fmt.Errorf("missing retry deadline")
				}
				due := row.ScheduledTime.AsTime()
				closeTime := state.ExecutionInfo.CloseTime.AsTime()
				decision := due.Add(-a.RetryPolicy.InitialInterval.AsDuration())
				beat := proto.Equal(row.LastHeartbeatDetails, activityBeat(probe.run, 1)) && row.LastHeartbeatUpdateTime != nil
				if kind == "timeout" || kind == "no-beat" {
					beat = row.LastHeartbeatDetails == nil && row.LastHeartbeatUpdateTime == nil
				}
				evidence := row.RetryLastFailure.GetMessage() == probe.run.RunId && row.LastAttemptCompleteTime != nil &&
					!decision.Before(row.LastAttemptCompleteTime.AsTime())
				if kind == "timeout" {
					evidence = row.RetryLastFailure.GetTimeoutFailureInfo().GetTimeoutType() == api.TIMEOUT_TYPE_START_TO_CLOSE &&
						row.LastAttemptCompleteTime == nil && !decision.Before(e.EventTime.AsTime().Add(a.StartToCloseTimeout.AsDuration()))
				}
				backoff = row.Attempt == 2 && row.StartedEventId == 0 && row.StartedTime == nil && beat && evidence &&
					!decision.After(closeTime) && due.After(closeTime) && !due.After(row.RetryExpirationTime.AsTime())
				if !backoff {
					return fmt.Errorf("missing retry backoff: %v", row)
				}
				fmt.Printf("LOW retry kind=%s decision=%s close=%s due=%s\n", kind, decision, closeTime, due)
			case "flush":
				flushActivity = flush != 0 && e.EventId == flush+2 && a.WorkflowTaskCompletedEventId == flush && row != nil && row.StartedEventId == 0
			case "running":
				running = row.GetStartedEventId() == server.TransientEventID && row.StartedTime != nil && row.LastHeartbeatUpdateTime != nil && proto.Equal(row.LastHeartbeatDetails, activityBeat(probe.run, 1))
			case "queued":
				queued = row != nil && row.StartedEventId == 0 && row.StartedTime == nil && row.LastHeartbeatDetails == nil
			}
		}
		if a := e.GetTimerStartedEventAttributes(); a != nil && a.TimerId == "earlier" {
			timer = state.TimerInfos[a.TimerId].GetStartedEventId() == e.EventId
		}
		if a := e.GetTimerStartedEventAttributes(); a != nil && a.TimerId == "flush" {
			flushTimer = flush != 0 && e.EventId == flush+1 && a.WorkflowTaskCompletedEventId == flush && state.TimerInfos[a.TimerId].GetStartedEventId() == e.EventId
		}
		if e.GetWorkflowTaskCompletedEventAttributes() != nil && len(results) == 1 {
			flush = e.EventId
		}
		if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
			offset := int64(0)
			if kind == "commands" {
				offset = 2
			}
			if (kind == "buffered" || kind == "commands") && len(results) > 0 && (flush == 0 || e.EventId <= flush+offset || e.EventId > flush+offset+2 || len(results) != 1) {
				return fmt.Errorf("expected both transient starts immediately after task commands")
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
	if kind == "commands" && (!flushTimer || !flushActivity) {
		return fmt.Errorf("missing linked flush commands")
	}
	if kind == "buffered" || kind == "commands" {
		order = "trigger," + order
	}
	if !running || !queued || !timer || backoff != (kind != "inflight") || strings.Join(results, ",") != order {
		return fmt.Errorf("missing earlier work running=%t queued=%t timer=%t results=%v", running, queued, timer, results)
	}
	return nil
}
