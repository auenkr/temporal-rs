package main

import (
	"context"
	"time"

	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/namespace"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	event    = *historypb.HistoryEvent
	messages = []proto.Message
	ints     = []int64
	strs     = []string
)

type choice struct {
	weight int
	run    func()
}

// operation runs one random operation that fits the state, mostly.
func (g *generator) operation() {
	choices := []choice{
		{6, g.signal},
		{1, g.requestCancel},
		{1, g.terminate},
		{1, g.timeOut},
		{2, g.updateOptions},
		{2, g.pauseWorkflow},
		{2, g.sticky},
		{2, g.admitUpdate},
	}
	choices = append(choices, g.workflowTaskChoices()...)
	choices = append(choices, g.activityChoices()...)
	choices = append(choices, g.externalChoices()...)
	if g.completed != 0 {
		choices = append(choices, g.commandChoices()...)
	}
	total := 0
	for _, c := range choices {
		total += c.weight
	}
	n := g.rng.Intn(total)
	for _, c := range choices {
		if n -= c.weight; n < 0 {
			c.run()
			return
		}
	}
}

func flag(value bool) int64 {
	if value {
		return 1
	}
	return 0
}

// one returns a key of the map, or with a small probability one that does not exist.
func one[V any](g *generator, m map[int64]V) int64 {
	if g.chance(1) {
		return 9999
	}
	keys := sortedKeys(m)
	return keys[g.rng.Intn(len(keys))]
}

// Workflow tasks

func (g *generator) workflowTaskChoices() []choice {
	switch {
	case g.ms.HasStartedWorkflowTask():
		return []choice{{30, g.completeTask}, {4, g.failTask}, {4, g.timeOutTask}}
	case g.ms.HasPendingWorkflowTask():
		return []choice{{30, g.startTask}, {2, g.timeOutUnstartedTask}}
	default:
		return []choice{{20, g.scheduleTask}, {2, g.scheduleHeartbeat}}
	}
}

func (g *generator) scheduleTask() {
	kind := pick(g, enumsspb.WORKFLOW_TASK_TYPE_NORMAL, enumsspb.WORKFLOW_TASK_TYPE_NORMAL, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
	g.call("schedule_task", ints{int64(kind)}, nil, nil, func() (event, error) {
		info, err := g.ms.AddWorkflowTaskScheduledEvent(false, kind)
		if err == nil {
			g.last.Result = info.ScheduledEventID
		}
		return nil, err
	})
}

func (g *generator) scheduleHeartbeat() {
	original := timestamppb.New(g.world.time.Now().Add(-time.Duration(g.rng.Int63n(1e10))))
	g.call("schedule_heartbeat", nil, nil, messages{original}, func() (event, error) {
		info, err := g.ms.AddWorkflowTaskScheduledEventAsHeartbeat(false, original, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
		if err == nil {
			g.last.Result = info.ScheduledEventID
		}
		return nil, err
	})
}

func (g *generator) startTask() {
	id := g.ms.GetPendingWorkflowTask().ScheduledEventID
	taskQueue := g.ms.CurrentTaskQueue()
	request, control := g.id("start"), pick(g, "", "control")
	g.call("start_task", ints{id}, strs{request, "worker", control}, messages{taskQueue}, func() (event, error) {
		e, info, err := g.ms.AddWorkflowTaskStartedEvent(
			id, request, taskQueue, "worker", nil, nil, nil, false, nil, 0, control, nil)
		if err == nil {
			g.last.Result = info.StartedEventID
		}
		return e, err
	})
}

func (g *generator) completeTask() {
	request := &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:       "worker",
		BinaryChecksum: pick(g, "", "", "checksum-a", "checksum-b"),
		Capabilities: &workflowservice.RespondWorkflowTaskCompletedRequest_Capabilities{
			DiscardSpeculativeWorkflowTaskWithEvents: g.chance(50),
		},
	}
	limits := historyi.WorkflowTaskCompletionLimits{MaxResetPoints: 2, MaxSearchAttributeValueSize: 2048}
	e, ok := g.call("complete_task", nil, nil, messages{request}, func() (event, error) {
		return g.ms.AddWorkflowTaskCompletedEvent(g.ms.GetStartedWorkflowTask(), request, limits)
	})
	if !ok || e == nil {
		return
	}
	g.completed = e.EventId
	for range g.rng.Intn(5) {
		if g.last.Error != nil || !g.ms.IsWorkflowExecutionRunning() {
			return
		}
		choices := g.commandChoices()
		choices[g.rng.Intn(len(choices))].run()
	}
}

func (g *generator) failTask() {
	cause := pick(g,
		enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
		enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_BINARY,
		enumspb.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND,
		enumspb.WORKFLOW_TASK_FAILED_CAUSE_RESET_STICKY_TASK_QUEUE,
	)
	failure, checksum := g.failure(), pick(g, "", "checksum-a")
	g.call("fail_task", ints{int64(cause)}, strs{"worker", checksum}, messages{failure}, func() (event, error) {
		return g.ms.AddWorkflowTaskFailedEvent(
			g.ms.GetStartedWorkflowTask(), cause, failure, "worker", nil, checksum, "", "", 0)
	})
}

func (g *generator) timeOutTask() {
	g.call("time_out_task", nil, nil, nil, func() (event, error) {
		return g.ms.AddWorkflowTaskTimedOutEvent(g.ms.GetStartedWorkflowTask())
	})
}

func (g *generator) timeOutUnstartedTask() {
	g.call("time_out_unstarted_task", nil, nil, nil, func() (event, error) {
		return g.ms.AddWorkflowTaskScheduleToStartTimeoutEvent(g.ms.GetPendingWorkflowTask())
	})
}

func (g *generator) sticky() {
	if g.ms.IsStickyTaskQueueSet() {
		reason := historyi.StickyClearReason(g.rng.Intn(3))
		g.call("clear_sticky", ints{int64(reason)}, nil, nil, func() (event, error) {
			g.last.Result = flag(g.ms.ClearStickyTaskQueue(reason))
			return nil, nil
		})
		return
	}
	timeout := g.duration(-1, 5, 10)
	g.call("set_sticky", nil, strs{"sticky"}, messages{timeout}, func() (event, error) {
		return nil, g.ms.SetStickyTaskQueue("sticky", timeout)
	})
}

// Requests to the workflow

func (g *generator) signal() {
	input, header, links := g.payloads(), g.header(), g.links()
	var external *commonpb.WorkflowExecution
	if g.chance(20) {
		external = execution("sender", "sender-run")
	}
	request := pick(g, "", g.id("signal"))
	attributes := &historypb.WorkflowExecutionSignaledEventAttributes{
		SignalName: "signal", Input: input, Identity: "client", Header: header,
		ExternalWorkflowExecution: external, RequestId: request,
	}
	arguments := messages{attributes}
	for _, link := range links {
		arguments = append(arguments, link)
	}
	if request != "" && g.chance(70) {
		g.call("add_signal_request", nil, strs{request}, nil, func() (event, error) {
			g.ms.AddSignalRequested(request)
			return nil, nil
		})
	} else if ids := g.ms.GetPendingSignalRequestedIds(); len(ids) != 0 && g.chance(30) {
		id := sortedKeys(set(ids))[0]
		g.call("delete_signal_request", nil, strs{id}, nil, func() (event, error) {
			g.ms.DeleteSignalRequested(id)
			return nil, nil
		})
	}
	g.call("signal", nil, nil, arguments, func() (event, error) {
		return g.ms.AddWorkflowExecutionSignaledEvent("signal", input, "client", header, external, request, links)
	})
}

func set(values []string) map[string]struct{} {
	result := make(map[string]struct{})
	for _, value := range values {
		result[value] = struct{}{}
	}
	return result
}

func (g *generator) requestCancel() {
	request := &historyservice.RequestCancelWorkflowExecutionRequest{
		NamespaceId: mainID,
		CancelRequest: &workflowservice.RequestCancelWorkflowExecutionRequest{
			Namespace:         mainName,
			WorkflowExecution: execution(workflowID, runID),
			Identity:          "client",
			RequestId:         g.id("cancel"),
			Reason:            pick(g, "", "reason"),
			Links:             g.links(),
		},
	}
	if g.chance(30) {
		request.ExternalInitiatedEventId = 8
		request.ExternalWorkflowExecution = execution("sender", "sender-run")
	}
	g.call("request_cancel", nil, nil, messages{request}, func() (event, error) {
		return g.ms.AddWorkflowExecutionCancelRequestedEvent(request)
	})
}

func (g *generator) terminate() {
	details, links, remove := g.payloads(), g.links(), g.chance(20)
	arguments := messages{details}
	for _, link := range links {
		arguments = append(arguments, link)
	}
	g.call("terminate", ints{flag(remove)}, strs{"reason", "client"}, arguments, func() (event, error) {
		return nil, workflow.TerminateWorkflow(g.ms, "reason", details, "client", remove, links)
	})
}

func (g *generator) timeOut() {
	state := pick(g, enumspb.RETRY_STATE_TIMEOUT, enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET)
	g.call("time_out", ints{int64(state)}, nil, nil, func() (event, error) {
		return nil, workflow.TimeoutWorkflow(g.ms, state, "")
	})
}

func (g *generator) updateOptions() {
	request, links, priority := pick(g, "", g.id("options")), g.links(), g.priority()
	attributes := &historypb.WorkflowExecutionOptionsUpdatedEventAttributes{
		AttachedRequestId: request, Identity: "client", Priority: priority,
	}
	arguments := messages{attributes}
	for _, link := range links {
		arguments = append(arguments, link)
	}
	g.call("update_options", nil, nil, arguments, func() (event, error) {
		return g.ms.AddWorkflowExecutionOptionsUpdatedEvent(
			nil, false, request, nil, links, "client", priority, nil, false, nil)
	})
}

func (g *generator) pauseWorkflow() {
	request := g.id("pause")
	if g.ms.IsWorkflowExecutionStatusPaused() {
		g.call("unpause_workflow", nil, strs{"client", "reason", request}, nil, func() (event, error) {
			return g.ms.AddWorkflowExecutionUnpausedEvent("client", "reason", request)
		})
		return
	}
	g.call("pause_workflow", nil, strs{"client", "reason", request}, nil, func() (event, error) {
		return g.ms.AddWorkflowExecutionPausedEvent("client", "reason", request)
	})
}

func (g *generator) updateRequest(id string) *updatepb.Request {
	return &updatepb.Request{
		Meta:  &updatepb.Meta{UpdateId: id, Identity: "client"},
		Input: &updatepb.Input{Header: g.header(), Name: "update", Args: g.payloads()},
	}
}

func (g *generator) admitUpdate() {
	request := g.updateRequest(g.id("update"))
	origin := enumspb.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY
	g.call("admit_update", ints{int64(origin)}, nil, messages{request}, func() (event, error) {
		return g.ms.AddWorkflowExecutionUpdateAdmittedEvent(request, origin)
	})
}

// Activities, children, timers and other workflows

func (g *generator) activityChoices() []choice {
	if len(g.ms.GetPendingActivityInfos()) == 0 {
		return nil
	}
	return []choice{{12, g.activityStep}, {3, g.operateActivity}}
}

func (g *generator) startedClock() *clockspb.VectorClock {
	if g.chance(50) {
		return nil
	}
	return g.world.shard.CurrentVectorClock()
}

func (g *generator) activityStep() {
	id := one(g, g.ms.GetPendingActivityInfos())
	info, ok := g.ms.GetActivityInfo(id)
	if !ok {
		request := &workflowservice.RespondActivityTaskCompletedRequest{}
		g.completeActivity(id, 0, request)
		return
	}
	if info.CancelRequested && g.chance(40) {
		details, started, requested := g.payloads(), info.StartedEventId, info.CancelRequestId
		g.call("cancel_activity", ints{id, started, requested}, strs{"worker"}, messages{details}, func() (event, error) {
			return g.ms.AddActivityTaskCanceledEvent(id, started, requested, details, "worker")
		})
		return
	}
	if info.StartedEventId == 0 {
		if g.chance(80) {
			request, control, clock := g.id("start"), pick(g, "", "control"), g.startedClock()
			g.call("start_activity", ints{id}, strs{request, "worker", control}, messages{clock}, func() (event, error) {
				return g.ms.AddActivityTaskStartedEvent(info, id, request, "worker", nil, nil, nil, control, clock)
			})
		} else {
			g.timeOutActivity(info, enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START)
		}
		return
	}
	switch g.rng.Intn(6) {
	case 0:
		heartbeat := &persistencespb.ActivityInfo{
			LastHeartbeatDetails:    g.payloads(),
			LastHeartbeatUpdateTime: timestamppb.New(g.world.time.Now()),
		}
		g.call("heartbeat", ints{id}, nil, messages{heartbeat}, func() (event, error) {
			return nil, g.ms.UpdateActivity(id, func(ai *persistencespb.ActivityInfo, _ historyi.MutableState) error {
				ai.LastHeartbeatDetails = heartbeat.LastHeartbeatDetails
				ai.LastHeartbeatUpdateTime = heartbeat.LastHeartbeatUpdateTime
				return nil
			})
		})
	case 1:
		g.timeOutActivity(info, pick(g, enumspb.TIMEOUT_TYPE_START_TO_CLOSE, enumspb.TIMEOUT_TYPE_HEARTBEAT))
	case 2, 3:
		failure := g.failure()
		state, ok := g.retryActivity(info, failure)
		if !ok || state == enumspb.RETRY_STATE_IN_PROGRESS {
			return
		}
		started := info.StartedEventId
		g.call("fail_activity", ints{id, started, int64(state)}, strs{"worker"}, messages{failure}, func() (event, error) {
			return g.ms.AddActivityTaskFailedEvent(id, started, failure, state, "worker", nil)
		})
	default:
		if g.chance(30) {
			g.call("activity_attempt_completed", ints{id}, nil, nil, func() (event, error) {
				g.ms.RecordLastActivityCompleteTime(info)
				return nil, nil
			})
		}
		request := &workflowservice.RespondActivityTaskCompletedRequest{Identity: "worker", Result: g.payloads()}
		g.completeActivity(id, info.StartedEventId, request)
	}
}

func (g *generator) completeActivity(
	id, started int64, request *workflowservice.RespondActivityTaskCompletedRequest,
) {
	g.call("complete_activity", ints{id, started}, nil, messages{request}, func() (event, error) {
		return g.ms.AddActivityTaskCompletedEvent(id, started, request)
	})
}

func (g *generator) retryActivity(
	info *persistencespb.ActivityInfo, failure *failurepb.Failure,
) (state enumspb.RetryState, ok bool) {
	_, ok = g.call("retry_activity", ints{info.ScheduledEventId}, nil, messages{failure}, func() (event, error) {
		var err error
		state, err = g.ms.RetryActivity(info, failure)
		g.last.Result = int64(state)
		return nil, err
	})
	return state, ok
}

func (g *generator) timeOutActivity(info *persistencespb.ActivityInfo, kind enumspb.TimeoutType) {
	failure := g.timeoutFailure(kind)
	id, started := info.ScheduledEventId, info.StartedEventId
	state, ok := g.retryActivity(info, failure)
	if !ok || state == enumspb.RETRY_STATE_IN_PROGRESS {
		return
	}
	g.call("time_out_activity", ints{id, started, int64(state)}, nil, messages{failure}, func() (event, error) {
		return g.ms.AddActivityTaskTimedOutEvent(id, started, failure, state)
	})
}

// operateActivity is what operators do with an activity.
func (g *generator) operateActivity() {
	id := sortedKeys(g.ms.GetPendingActivityInfos())[0]
	info, _ := g.ms.GetActivityInfo(id)
	jitter := pick(g, 0, 10*time.Second)
	a, b := g.chance(50), g.chance(50)
	if g.chance(30) {
		var original *historypb.ActivityTaskScheduledEventAttributes
		if scheduled := g.world.events[eventID{runID, id}]; id < g.record.NextEventId && scheduled != nil && g.chance(50) {
			original = scheduled.GetActivityTaskScheduledEventAttributes()
			if original.GetRetryPolicy() == nil {
				original = nil
			}
		}
		g.call("reset_activity", ints{flag(a), flag(b), int64(jitter)}, strs{info.ActivityId}, messages{original}, func() (event, error) {
			return nil, workflow.ResetActivity(context.Background(), g.ms, info.ActivityId, a, b, original != nil, jitter)
		})
		return
	}
	if !info.Paused {
		pause := &persistencespb.ActivityInfo_PauseInfo{
			PauseTime: timestamppb.New(g.world.time.Now()),
			PausedBy: &persistencespb.ActivityInfo_PauseInfo_Manual_{
				Manual: &persistencespb.ActivityInfo_PauseInfo_Manual{Identity: "client", Reason: "reason"},
			},
			RequestId: g.id("pause"),
		}
		g.call("pause_activity", nil, strs{info.ActivityId}, messages{pause}, func() (event, error) {
			return nil, workflow.PauseActivity(g.ms, info.ActivityId, pause)
		})
		return
	}
	arguments := ints{id, flag(a), flag(b), int64(jitter)}
	switch g.rng.Intn(3) {
	case 0:
		g.call("unpause_activity", arguments, nil, nil, func() (event, error) {
			return nil, workflow.UnpauseActivity(g.ms, info, a, b, jitter)
		})
	case 1:
		g.call("resume_activity", arguments, nil, nil, func() (event, error) {
			_, err := workflow.UnpauseActivityWithResume(g.ms, info, a, jitter)
			return nil, err
		})
	default:
		g.call("unpause_and_reset_activity", arguments, nil, nil, func() (event, error) {
			_, err := workflow.UnpauseActivityWithReset(g.ms, info, a, b, jitter)
			return nil, err
		})
	}
}

func (g *generator) externalChoices() []choice {
	var choices []choice
	if len(g.ms.GetPendingTimerInfos()) != 0 {
		choices = append(choices, choice{6, g.fireTimer})
	}
	if len(g.ms.GetPendingChildExecutionInfos()) != 0 {
		choices = append(choices, choice{8, g.childStep})
	}
	if len(g.ms.GetPendingRequestCancelExternalInfos()) != 0 {
		choices = append(choices, choice{5, g.answerCancel})
	}
	if len(g.ms.GetPendingSignalExternalInfos()) != 0 {
		choices = append(choices, choice{5, g.answerSignal})
	}
	return choices
}

func (g *generator) timerID() string {
	if g.chance(2) {
		return "unknown"
	}
	ids := sortedKeys(g.ms.GetPendingTimerInfos())
	return ids[g.rng.Intn(len(ids))]
}

func (g *generator) fireTimer() {
	id := g.timerID()
	g.call("fire_timer", nil, strs{id}, nil, func() (event, error) { return g.ms.AddTimerFiredEvent(id) })
}

func (g *generator) childStep() {
	id := one(g, g.ms.GetPendingChildExecutionInfos())
	info, ok := g.ms.GetChildExecutionInfo(id)
	child := execution("child", "child-run")
	if ok && info.StartedEventId == 0 && g.chance(20) {
		attributes := g.children[id]
		cause := enumspb.START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS
		g.call("child_start_failed", ints{id, int64(cause)}, nil, messages{attributes}, func() (event, error) {
			return g.ms.AddStartChildWorkflowExecutionFailedEvent(id, cause, attributes)
		})
		return
	}
	if !ok || info.StartedEventId == 0 {
		kind, header, clock := &commonpb.WorkflowType{Name: "child-type"}, g.header(), g.startedClock()
		g.call("child_started", ints{id}, nil, messages{child, kind, header, clock}, func() (event, error) {
			return g.ms.AddChildWorkflowExecutionStartedEvent(child, kind, id, header, clock)
		})
		return
	}
	switch g.rng.Intn(5) {
	case 0:
		closed := &historypb.WorkflowExecutionCompletedEventAttributes{Result: g.payloads()}
		g.call("child_completed", ints{id}, nil, messages{child, closed}, func() (event, error) {
			return g.ms.AddChildWorkflowExecutionCompletedEvent(id, child, closed)
		})
	case 1:
		closed := &historypb.WorkflowExecutionFailedEventAttributes{
			Failure: g.failure(), RetryState: enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET,
		}
		g.call("child_failed", ints{id}, nil, messages{child, closed}, func() (event, error) {
			return g.ms.AddChildWorkflowExecutionFailedEvent(id, child, closed)
		})
	case 2:
		closed := &historypb.WorkflowExecutionCanceledEventAttributes{Details: g.payloads()}
		g.call("child_canceled", ints{id}, nil, messages{child, closed}, func() (event, error) {
			return g.ms.AddChildWorkflowExecutionCanceledEvent(id, child, closed)
		})
	case 3:
		closed := &historypb.WorkflowExecutionTimedOutEventAttributes{RetryState: enumspb.RETRY_STATE_TIMEOUT}
		g.call("child_timed_out", ints{id}, nil, messages{child, closed}, func() (event, error) {
			return g.ms.AddChildWorkflowExecutionTimedOutEvent(id, child, closed)
		})
	default:
		g.call("child_terminated", ints{id}, nil, messages{child}, func() (event, error) {
			return g.ms.AddChildWorkflowExecutionTerminatedEvent(id, child)
		})
	}
}

func (g *generator) answerCancel() {
	id := one(g, g.ms.GetPendingRequestCancelExternalInfos())
	target := strs{otherName, otherID, "target", "target-run"}
	if g.chance(70) {
		g.call("external_canceled", ints{id}, target, nil, func() (event, error) {
			return g.ms.AddExternalWorkflowExecutionCancelRequested(id, otherName, otherID, "target", "target-run")
		})
		return
	}
	cause := enumspb.CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND
	g.call("external_cancel_failed", ints{id, int64(cause)}, target, nil, func() (event, error) {
		return g.ms.AddRequestCancelExternalWorkflowExecutionFailedEvent(id, otherName, otherID, "target", "target-run", cause)
	})
}

func (g *generator) answerSignal() {
	id := one(g, g.ms.GetPendingSignalExternalInfos())
	target := strs{otherName, otherID, "target", "target-run", "control"}
	if g.chance(70) {
		g.call("external_signaled", ints{id}, target, nil, func() (event, error) {
			return g.ms.AddExternalWorkflowExecutionSignaled(id, otherName, otherID, "target", "target-run", "control")
		})
		return
	}
	cause := enumspb.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND
	g.call("external_signal_failed", ints{id, int64(cause)}, target, nil, func() (event, error) {
		return g.ms.AddSignalExternalWorkflowExecutionFailedEvent(id, otherName, otherID, "target", "target-run", "control", cause)
	})
}

// Commands

func (g *generator) commandChoices() []choice {
	choices := []choice{
		{10, g.scheduleActivity},
		{6, g.startTimer},
		{2, g.recordMarker},
		{4, g.startChild},
		{3, g.cancelExternal},
		{3, g.signalExternal},
		{3, g.upsertSearchAttributes},
		{3, g.modifyProperties},
		{3, g.acceptUpdate},
		{1, g.completeWorkflow},
	}
	if len(g.ms.GetPendingTimerInfos()) != 0 {
		choices = append(choices, choice{3, g.cancelTimer})
	}
	if len(g.ms.GetPendingActivityInfos()) != 0 {
		choices = append(choices, choice{5, g.cancelActivity})
	}
	accepted := false
	g.ms.VisitUpdates(func(_ string, info *persistencespb.UpdateInfo) {
		accepted = accepted || info.GetAcceptance() != nil
	})
	if accepted {
		choices = append(choices, choice{5, g.completeUpdate})
	}
	return choices
}

func (g *generator) scheduleActivity() {
	id := g.id("activity")
	if ids := g.ms.GetPendingActivityInfos(); len(ids) != 0 && g.chance(2) {
		id = ids[sortedKeys(ids)[0]].ActivityId
	}
	command := &commandpb.ScheduleActivityTaskCommandAttributes{
		ActivityId:             id,
		ActivityType:           &commonpb.ActivityType{Name: "activity-type"},
		TaskQueue:              queue(pick(g, "queue", "activities")),
		Header:                 g.header(),
		Input:                  g.payloads(),
		ScheduleToCloseTimeout: g.duration(0, 100, 1000),
		ScheduleToStartTimeout: g.duration(0, 50, 100),
		StartToCloseTimeout:    g.duration(30, 100),
		HeartbeatTimeout:       g.duration(0, 5, 20),
		RetryPolicy:            g.retryPolicy(),
		Priority:               g.priority(),
	}
	completed, bypass := g.completed, g.chance(10)
	g.call("schedule_activity", ints{completed, flag(bypass)}, nil, messages{command}, func() (event, error) {
		e, _, err := g.ms.AddActivityTaskScheduledEvent(completed, command, bypass)
		return e, err
	})
}

func (g *generator) cancelActivity() {
	id, completed := one(g, g.ms.GetPendingActivityInfos()), g.completed
	g.call("request_cancel_activity", ints{completed, id}, strs{"worker"}, nil, func() (event, error) {
		e, _, err := g.ms.AddActivityTaskCancelRequestedEvent(completed, id, "worker")
		return e, err
	})
}

func (g *generator) startTimer() {
	id, completed := g.id("timer"), g.completed
	if ids := sortedKeys(g.ms.GetPendingTimerInfos()); len(ids) != 0 && g.chance(2) {
		id = ids[0]
	}
	command := &commandpb.StartTimerCommandAttributes{TimerId: id, StartToFireTimeout: g.duration(1, 60, 4000)}
	g.call("start_timer", ints{completed}, nil, messages{command}, func() (event, error) {
		e, _, err := g.ms.AddTimerStartedEvent(completed, command)
		return e, err
	})
}

func (g *generator) cancelTimer() {
	id, completed := g.timerID(), g.completed
	command := &commandpb.CancelTimerCommandAttributes{TimerId: id}
	g.call("cancel_timer", ints{completed}, strs{id, "worker"}, nil, func() (event, error) {
		return g.ms.AddTimerCanceledEvent(completed, command, "worker")
	})
}

func (g *generator) recordMarker() {
	command := &commandpb.RecordMarkerCommandAttributes{
		MarkerName: "marker",
		Details:    map[string]*commonpb.Payloads{"detail": g.payloads()},
		Header:     g.header(),
		Failure:    g.failure(),
	}
	if command.Details["detail"] == nil {
		command.Details = nil
	}
	completed := g.completed
	g.call("record_marker", ints{completed}, nil, messages{command}, func() (event, error) {
		return g.ms.AddRecordMarkerEvent(completed, command)
	})
}

func (g *generator) startChild() {
	name, id := mainName, mainID
	if g.chance(30) {
		name, id = otherName, otherID
	}
	command := &commandpb.StartChildWorkflowExecutionCommandAttributes{
		Namespace:                name,
		WorkflowId:               "child",
		WorkflowType:             &commonpb.WorkflowType{Name: "child-type"},
		TaskQueue:                queue("queue"),
		Input:                    g.payloads(),
		WorkflowExecutionTimeout: g.duration(0, 100),
		WorkflowRunTimeout:       g.duration(0, 100),
		WorkflowTaskTimeout:      g.duration(10),
		ParentClosePolicy:        enumspb.ParentClosePolicy(1 + g.rng.Intn(3)),
		Control:                  pick(g, "", "control"),
		WorkflowIdReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		RetryPolicy:              g.retryPolicy(),
		CronSchedule:             pick(g, "", "0 * * * *"),
		Header:                   g.header(),
		Memo:                     g.memo(),
		SearchAttributes:         g.searchAttributes(),
		Priority:                 g.priority(),
	}
	completed := g.completed
	e, ok := g.call("start_child", ints{completed}, strs{id}, messages{command}, func() (event, error) {
		e, _, err := g.ms.AddStartChildWorkflowExecutionInitiatedEvent(completed, command, namespace.ID(id))
		return e, err
	})
	if ok {
		g.children[e.EventId] = proto.Clone(e.GetStartChildWorkflowExecutionInitiatedEventAttributes()).(*historypb.StartChildWorkflowExecutionInitiatedEventAttributes)
	}
}

func (g *generator) cancelExternal() {
	command := &commandpb.RequestCancelExternalWorkflowExecutionCommandAttributes{
		Namespace:         otherName,
		WorkflowId:        "target",
		RunId:             pick(g, "", "target-run"),
		Control:           pick(g, "", "control"),
		ChildWorkflowOnly: g.chance(30),
		Reason:            pick(g, "", "reason"),
	}
	completed, request := g.completed, g.id("cancel")
	g.call("cancel_external", ints{completed}, strs{request, otherID}, messages{command}, func() (event, error) {
		e, _, err := g.ms.AddRequestCancelExternalWorkflowExecutionInitiatedEvent(completed, request, command, otherID)
		return e, err
	})
}

func (g *generator) signalExternal() {
	command := &commandpb.SignalExternalWorkflowExecutionCommandAttributes{
		Namespace:         otherName,
		Execution:         execution("target", pick(g, "", "target-run")),
		SignalName:        "signal",
		Input:             g.payloads(),
		Control:           pick(g, "", "control"),
		ChildWorkflowOnly: g.chance(30),
		Header:            g.header(),
	}
	completed, request := g.completed, g.id("signal")
	g.call("signal_external", ints{completed}, strs{request, otherID}, messages{command}, func() (event, error) {
		e, _, err := g.ms.AddSignalExternalWorkflowExecutionInitiatedEvent(completed, request, command, otherID)
		return e, err
	})
}

func (g *generator) upsertSearchAttributes() {
	command := &commandpb.UpsertWorkflowSearchAttributesCommandAttributes{SearchAttributes: g.searchAttributes()}
	completed := g.completed
	g.call("upsert_search_attributes", ints{completed}, nil, messages{command}, func() (event, error) {
		return g.ms.AddUpsertWorkflowSearchAttributesEvent(completed, command)
	})
}

func (g *generator) modifyProperties() {
	command := &commandpb.ModifyWorkflowPropertiesCommandAttributes{UpsertedMemo: g.memo()}
	completed := g.completed
	g.call("modify_properties", ints{completed}, nil, messages{command}, func() (event, error) {
		return g.ms.AddWorkflowPropertiesModifiedEvent(completed, command)
	})
}

func (g *generator) acceptUpdate() {
	id := g.id("update")
	request := g.updateRequest(id)
	g.ms.VisitUpdates(func(admitted string, info *persistencespb.UpdateInfo) {
		if info.GetAdmission() != nil {
			id, request = admitted, nil
		}
	})
	message, sequencing := id+"/request", g.completed-1
	g.call("accept_update", ints{sequencing}, strs{id, message}, messages{request}, func() (event, error) {
		return g.ms.AddWorkflowExecutionUpdateAcceptedEvent(id, message, sequencing, request)
	})
}

func (g *generator) completeUpdate() {
	response := &updatepb.Response{Meta: &updatepb.Meta{Identity: "client"}, Outcome: &updatepb.Outcome{}}
	var accepted int64
	g.ms.VisitUpdates(func(id string, info *persistencespb.UpdateInfo) {
		if info.GetAcceptance() != nil {
			response.Meta.UpdateId, accepted = id, info.GetAcceptance().EventId
		}
	})
	if failure := g.failure(); failure != nil {
		response.Outcome.Value = &updatepb.Outcome_Failure{Failure: failure}
	} else {
		response.Outcome.Value = &updatepb.Outcome_Success{Success: &commonpb.Payloads{}}
	}
	g.call("complete_update", ints{accepted}, nil, messages{response}, func() (event, error) {
		return g.ms.AddWorkflowExecutionUpdateCompletedEvent(accepted, response)
	})
}

func (g *generator) completeWorkflow() {
	completed := g.completed
	switch g.rng.Intn(3) {
	case 0:
		command := &commandpb.CompleteWorkflowExecutionCommandAttributes{Result: g.payloads()}
		g.call("complete_workflow", ints{completed}, nil, messages{command}, func() (event, error) {
			return g.ms.AddCompletedWorkflowEvent(completed, command, "")
		})
	case 1:
		command := &commandpb.FailWorkflowExecutionCommandAttributes{Failure: g.failure()}
		state := enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET
		g.call("fail_workflow", ints{completed, int64(state)}, nil, messages{command}, func() (event, error) {
			return g.ms.AddFailWorkflowEvent(completed, state, command, "")
		})
	default:
		command := &commandpb.CancelWorkflowExecutionCommandAttributes{Details: g.payloads()}
		g.call("cancel_workflow", ints{completed}, nil, messages{command}, func() (event, error) {
			return g.ms.AddWorkflowExecutionCanceledEvent(completed, command)
		})
	}
}
