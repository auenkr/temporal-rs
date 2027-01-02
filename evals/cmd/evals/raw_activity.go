package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func rawActivityRoot(ctx context.Context, source, receiver *restoreCluster, name, ns string) (*rawBootstrap, error) {
	client := source.workflow
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(ns, "closed-snapshot-")
	workflowRetry := os.Getenv("RAW_WORKFLOW_RETRY") == "true"
	if workflowRetry {
		req.RetryPolicy = &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 2, BackoffCoefficient: 1}
		if os.Getenv("RAW_THREE_RUNS") == "true" {
			req.RetryPolicy.MaximumAttempts = 3
		}
	}
	started, err := client.StartWorkflowExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	return finishActivityRoot(ctx, source, receiver, ns, req, run, false)
}

func finishActivityRoot(ctx context.Context, source, receiver *restoreCluster, ns string, req *wf.StartWorkflowExecutionRequest, run *common.WorkflowExecution, continueRun bool) (*rawBootstrap, error) {
	client, name := source.workflow, req.Namespace
	workflowRetry := !continueRun && os.Getenv("RAW_WORKFLOW_RETRY") == "true"
	payload := func(tag byte) *common.Payloads {
		return &common.Payloads{Payloads: []*common.Payload{{
			Metadata: map[string][]byte{"encoding": []byte("binary/plain")},
			Data:     append([]byte{0, tag, 0xff, 0x80}, run.RunId...),
		}}}
	}
	input, result, output := payload(1), payload(2), payload(3)
	var terminal *failure.Failure
	propagate := !continueRun && os.Getenv("RAW_ACTIVITY_PROPAGATE") == "true"
	var propagated *failure.Failure
	respond := func(cmd ...*command.Command) error {
		task, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || len(task.GetTaskToken()) == 0 {
			return fmt.Errorf("bootstrap workflow task: %v", err)
		}
		if terminal != nil {
			var failed *history.ActivityTaskFailedEventAttributes
			for _, event := range task.GetHistory().GetEvents() {
				if attrs := event.GetActivityTaskFailedEventAttributes(); attrs != nil {
					failed = attrs
				}
			}
			if failed.GetRetryState() != api.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || !proto.Equal(failed.GetFailure(), terminal) {
				return fmt.Errorf("workflow did not receive exhausted activity: %v", failed)
			}
			if propagate {
				propagated = &failure.Failure{Message: "activity failed", Source: "bootstrap-workflow", Cause: failed.Failure, FailureInfo: &failure.Failure_ActivityFailureInfo{
					ActivityFailureInfo: &failure.ActivityFailureInfo{
						ScheduledEventId: failed.ScheduledEventId, StartedEventId: failed.StartedEventId, Identity: failed.Identity,
						ActivityType: &common.ActivityType{Name: "binary"}, ActivityId: "bootstrap", RetryState: failed.RetryState,
					},
				}}
				cmd[0] = &command.Command{CommandType: api.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION, Attributes: &command.Command_FailWorkflowExecutionCommandAttributes{
					FailWorkflowExecutionCommandAttributes: &command.FailWorkflowExecutionCommandAttributes{Failure: propagated},
				}}
			} else {
				output = failed.Failure.Cause.GetApplicationFailureInfo().Details
				cmd[0].GetCompleteWorkflowExecutionCommandAttributes().Result = output
			}
		}
		_, err = client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: name, TaskToken: task.TaskToken, Identity: req.Identity, Commands: cmd,
		})
		return err
	}
	a := &command.ScheduleActivityTaskCommandAttributes{
		ActivityId: "bootstrap", ActivityType: &common.ActivityType{Name: "binary"}, TaskQueue: req.TaskQueue,
		Input: input, StartToCloseTimeout: durationpb.New(time.Minute),
	}
	if !continueRun && os.Getenv("RAW_ACTIVITY_PARALLEL") == "true" {
		return parallelActivityRoot(ctx, source, receiver, name, ns, run, req, respond, payload)
	}
	retry := continueRun || os.Getenv("RAW_ACTIVITY_RETRY") == "true"
	exhausted := !continueRun && os.Getenv("RAW_ACTIVITY_EXHAUSTED") == "true"
	if retry {
		a.RetryPolicy = &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 2, BackoffCoefficient: 1}
	}
	if err := respond(&command.Command{CommandType: api.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}}); err != nil {
		return nil, err
	}
	activity, err := client.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
	if err != nil || !proto.Equal(activity.GetWorkflowExecution(), run) || activity.ActivityId != a.ActivityId || activity.Attempt != 1 || !proto.Equal(activity.Input, input) {
		return nil, fmt.Errorf("bootstrap activity poll: %v", err)
	}
	worker, attempt := req.Identity, int32(1)
	var prior *failure.Failure
	if retry {
		prior = &failure.Failure{Message: "retry " + run.RunId, Source: "bootstrap-worker", FailureInfo: &failure.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "TransientBootstrap", Details: payload(4)},
		}}
		if _, err := client.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: activity.TaskToken, Identity: worker, Failure: prior}); err != nil {
			return nil, fmt.Errorf("fail bootstrap attempt one: %w", err)
		}
		worker, attempt = "bootstrap-retry-worker", 2
		second, err := client.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: worker})
		if err != nil || !proto.Equal(second.GetWorkflowExecution(), run) || second.ActivityId != a.ActivityId || second.Attempt != attempt || len(second.TaskToken) == 0 || bytes.Equal(second.TaskToken, activity.TaskToken) || !proto.Equal(second.Input, input) {
			return nil, fmt.Errorf("bootstrap retry pickup attempt=%d: %v", second.GetAttempt(), err)
		}
		activity = second
	}
	if exhausted {
		cause := &failure.Failure{Message: "upstream " + run.RunId, Source: "binary-service", FailureInfo: &failure.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "UpstreamFailure", Details: payload(5)},
		}}
		terminal = &failure.Failure{Message: "exhausted " + run.RunId, Source: worker, Cause: cause, FailureInfo: &failure.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "TransientBootstrap", Details: result},
		}}
		if _, err := client.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: activity.TaskToken, Identity: worker, Failure: terminal}); err != nil {
			return nil, fmt.Errorf("fail final bootstrap attempt: %w", err)
		}
	} else if _, err := client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: activity.TaskToken, Identity: worker, Result: result}); err != nil {
		return nil, err
	}
	close := &command.CompleteWorkflowExecutionCommandAttributes{Result: output}
	finish := &command.Command{CommandType: api.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: close}}
	outcome := finish
	if continueRun {
		outcome = &command.Command{CommandType: api.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION, Attributes: &command.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
			ContinueAsNewWorkflowExecutionCommandAttributes: &command.ContinueAsNewWorkflowExecutionCommandAttributes{WorkflowType: req.WorkflowType, TaskQueue: req.TaskQueue, Input: result, WorkflowTaskTimeout: req.WorkflowTaskTimeout},
		}}
	}
	if err := respond(outcome); err != nil {
		return nil, err
	}
	want, err := fullLocalHistory(ctx, client, name, run)
	if err != nil || len(want.GetEvents()) == 0 {
		return nil, fmt.Errorf("bootstrap activity history: %v", err)
	}
	var scheduled, picked, completed int64
	var taskSchedule, taskStart, taskDone int64
	for _, event := range want.Events {
		if attrs := event.GetWorkflowTaskScheduledEventAttributes(); attrs != nil {
			taskSchedule = event.EventId
		}
		if attrs := event.GetWorkflowTaskStartedEventAttributes(); attrs != nil {
			if taskSchedule == 0 || attrs.ScheduledEventId != taskSchedule {
				return nil, fmt.Errorf("wrong handling task start %d", event.EventId)
			}
			taskStart = event.EventId
		}
		if attrs := event.GetWorkflowTaskCompletedEventAttributes(); attrs != nil {
			if taskStart == 0 || attrs.ScheduledEventId != taskSchedule || attrs.StartedEventId != taskStart {
				return nil, fmt.Errorf("wrong handling task completion %d", event.EventId)
			}
			taskDone = event.EventId
		}
		if attrs := event.GetActivityTaskFailedEventAttributes(); attrs != nil {
			if !exhausted || picked == 0 || completed != 0 || attrs.ScheduledEventId != scheduled || attrs.StartedEventId != picked || attrs.Identity != worker || attrs.RetryState != api.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || !proto.Equal(attrs.Failure, terminal) {
				return nil, fmt.Errorf("invalid terminal activity failure %v", attrs)
			}
			completed = event.EventId
			fmt.Printf("bootstrap exhausted schedule=%d start=%d failed=%d retry=%v cause=%s\n", scheduled, picked, completed, attrs.RetryState, attrs.Failure.Cause.GetApplicationFailureInfo().Type)
		}
		if event.GetActivityTaskTimedOutEventAttributes() != nil {
			return nil, fmt.Errorf("intermediate failure persisted as terminal activity event")
		}
		if attrs := event.GetActivityTaskScheduledEventAttributes(); attrs != nil {
			if retry && (attrs.GetRetryPolicy().GetMaximumAttempts() != attempt || attrs.RetryPolicy.InitialInterval.AsDuration() != time.Second) {
				return nil, fmt.Errorf("wrong activity retry policy %v", attrs.RetryPolicy)
			}
			if taskDone == 0 || attrs.WorkflowTaskCompletedEventId != taskDone || scheduled != 0 || attrs.ActivityId != a.ActivityId || !proto.Equal(attrs.Input, input) {
				return nil, fmt.Errorf("invalid bootstrap activity schedule")
			}
			scheduled = event.EventId
		}
		if attrs := event.GetActivityTaskStartedEventAttributes(); attrs != nil {
			if attrs.Attempt != attempt || attrs.Identity != worker || !proto.Equal(attrs.LastFailure, prior) {
				return nil, fmt.Errorf("unexpected activity attempt=%d identity=%s last failure=%v", attrs.Attempt, attrs.Identity, attrs.LastFailure)
			}
			fmt.Printf("bootstrap activity attempt=%d worker=%s lastFailure=%s\n", attrs.Attempt, attrs.Identity, attrs.LastFailure.GetApplicationFailureInfo().GetType())
			if scheduled == 0 || picked != 0 || attrs.ScheduledEventId != scheduled {
				return nil, fmt.Errorf("invalid bootstrap activity start")
			}
			picked = event.EventId
		}
		if attrs := event.GetActivityTaskCompletedEventAttributes(); attrs != nil {
			if exhausted || picked == 0 || completed != 0 || attrs.ScheduledEventId != scheduled || attrs.StartedEventId != picked || !proto.Equal(attrs.Result, result) {
				return nil, fmt.Errorf("invalid bootstrap activity completion")
			}
			completed = event.EventId
		}
	}
	last := want.Events[len(want.Events)-1]
	if completed == 0 || taskSchedule <= completed {
		return nil, fmt.Errorf("missing activity outcome or follow-up task")
	}
	if continueRun {
		end := last.GetWorkflowExecutionContinuedAsNewEventAttributes()
		if end.GetWorkflowTaskCompletedEventId() != taskDone || end.GetNewExecutionRunId() == "" || end.NewExecutionRunId == run.RunId || !proto.Equal(end.Input, result) {
			return nil, fmt.Errorf("invalid continuation after activity retry %v", end)
		}
		head := &rawBootstrap{name, ns, run, want, receiver, nil, nil}
		run = &common.WorkflowExecution{WorkflowId: run.WorkflowId, RunId: end.NewExecutionRunId}
		if err := respond(finish); err != nil {
			return nil, err
		}
		tail, err := fullLocalHistory(ctx, client, name, run)
		if err != nil || len(tail.GetEvents()) != 5 {
			return nil, fmt.Errorf("continuation history: %v", err)
		}
		start := tail.Events[0].GetWorkflowExecutionStartedEventAttributes()
		done := tail.Events[4].GetWorkflowExecutionCompletedEventAttributes()
		if start.GetContinuedExecutionRunId() != head.run.RunId || start.FirstExecutionRunId != head.run.RunId || start.OriginalExecutionRunId != run.RunId || start.Attempt != 1 || !proto.Equal(start.Input, result) || done.GetWorkflowTaskCompletedEventId() != 4 || !proto.Equal(done.Result, output) {
			return nil, fmt.Errorf("invalid continuation links or output %v", start)
		}
		head.next = &rawBootstrap{name, ns, run, tail, receiver, nil, nil}
		return head, nil
	}
	if propagate {
		end := last.GetWorkflowExecutionFailedEventAttributes()
		if workflowRetry {
			next := &common.WorkflowExecution{WorkflowId: run.WorkflowId, RunId: end.GetNewExecutionRunId()}
			if end.GetWorkflowTaskCompletedEventId() != taskDone || end.GetRetryState() != api.RETRY_STATE_IN_PROGRESS || next.RunId == "" || next.RunId == run.RunId || !proto.Equal(end.GetFailure(), propagated) {
				return nil, fmt.Errorf("invalid retry predecessor %v", end)
			}
			chain := &rawBootstrap{name, ns, run, want, receiver, nil, nil}
			previous, continued := run, propagated
			root := want.Events[0].GetWorkflowExecutionStartedEventAttributes()
			for attempt := int32(2); attempt <= req.RetryPolicy.MaximumAttempts; attempt++ {
				task, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
				if err != nil || !proto.Equal(task.GetWorkflowExecution(), next) || len(task.GetTaskToken()) == 0 {
					return nil, fmt.Errorf("workflow retry pickup: %v", err)
				}
				recovery := payload(12)
				finish := &command.CompleteWorkflowExecutionCommandAttributes{Result: recovery}
				cmd := &command.Command{CommandType: api.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: finish}}
				var retry *failure.Failure
				if attempt < req.RetryPolicy.MaximumAttempts {
					retry = &failure.Failure{Message: "retry middle", Cause: continued, FailureInfo: &failure.Failure_ApplicationFailureInfo{
						ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "TransientMiddle", Details: payload(13)},
					}}
					cmd = &command.Command{CommandType: api.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION, Attributes: &command.Command_FailWorkflowExecutionCommandAttributes{
						FailWorkflowExecutionCommandAttributes: &command.FailWorkflowExecutionCommandAttributes{Failure: retry},
					}}
				}
				_, err = client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
					Namespace: name, TaskToken: task.TaskToken, Identity: req.Identity, Commands: []*command.Command{cmd},
				})
				if err != nil {
					return nil, err
				}
				history, err := fullLocalHistory(ctx, client, name, next)
				if err != nil || len(history.GetEvents()) != 5 {
					return nil, fmt.Errorf("retry history: %v", err)
				}
				e := history.Events
				s := e[0].GetWorkflowExecutionStartedEventAttributes()
				if s.GetAttempt() != attempt || s.Initiator != api.CONTINUE_AS_NEW_INITIATOR_RETRY || s.FirstExecutionRunId != run.RunId || s.ContinuedExecutionRunId != previous.RunId || s.OriginalExecutionRunId != next.RunId || !proto.Equal(s.ContinuedFailure, continued) || !proto.Equal(s.RetryPolicy, root.RetryPolicy) || s.GetFirstWorkflowTaskBackoff().AsDuration() != time.Second || e[1].GetWorkflowTaskScheduledEventAttributes() == nil || e[2].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 2 || e[3].GetWorkflowTaskCompletedEventAttributes().GetScheduledEventId() != 2 || e[3].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 3 {
					return nil, fmt.Errorf("invalid retry links %v", s)
				}
				fmt.Printf("bootstrap workflow retry predecessor=%s successor=%s attempt=%d continuedFailure=exact\n", previous.RunId, next.RunId, attempt)
				if retry == nil {
					close := e[4].GetWorkflowExecutionCompletedEventAttributes()
					if close.GetWorkflowTaskCompletedEventId() != 4 || !proto.Equal(close.GetResult(), recovery) {
						return nil, fmt.Errorf("invalid retry recovery %v", close)
					}
					chain.next = &rawBootstrap{name, ns, next, history, receiver, nil, nil}
					return chain, nil
				}
				close := e[4].GetWorkflowExecutionFailedEventAttributes()
				if close.GetWorkflowTaskCompletedEventId() != 4 || close.GetRetryState() != api.RETRY_STATE_IN_PROGRESS || !proto.Equal(close.GetFailure(), retry) || close.NewExecutionRunId == "" || close.NewExecutionRunId == run.RunId || close.NewExecutionRunId == next.RunId {
					return nil, fmt.Errorf("invalid retry middle %v", close)
				}
				chain.middle = &rawBootstrap{name, ns, next, history, receiver, nil, nil}
				previous, continued = next, retry
				next = &common.WorkflowExecution{WorkflowId: run.WorkflowId, RunId: close.NewExecutionRunId}
			}
		}
		if end.GetWorkflowTaskCompletedEventId() != taskDone || end.GetRetryState() != api.RETRY_STATE_RETRY_POLICY_NOT_SET || end.GetNewExecutionRunId() != "" || !proto.Equal(end.GetFailure(), propagated) {
			return nil, fmt.Errorf("wrong propagated failure %v", end)
		}
		fmt.Printf("bootstrap propagated workflow=%d task=%d retry=%v cause=%s\n", last.EventId, taskDone, end.RetryState, end.Failure.Cause.Cause.GetApplicationFailureInfo().Type)
	} else if last.GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != taskDone || !proto.Equal(last.GetWorkflowExecutionCompletedEventAttributes().GetResult(), output) {
		return nil, fmt.Errorf("missing binary activity or workflow result")
	}
	fmt.Printf("bootstrap binary activity schedule=%d start=%d result=%d workflow=%d\n", scheduled, picked, completed, last.EventId)
	return &rawBootstrap{name, ns, run, want, receiver, nil, nil}, nil
}

func parallelActivityRoot(ctx context.Context, source, receiver *restoreCluster, name, ns string, run *common.WorkflowExecution, req *wf.StartWorkflowExecutionRequest, respond func(...*command.Command) error, payload func(byte) *common.Payloads) (*rawBootstrap, error) {
	ids := []string{"first", "second"}
	buffered := os.Getenv("RAW_ACTIVITY_BUFFERED") == "true"
	mixed := os.Getenv("RAW_ACTIVITY_MIXED") == "true"
	retryMixed := os.Getenv("RAW_ACTIVITY_MIXED_RETRY") == "true"
	const retryWorker = "mixed-retry-worker"
	heartbeat := os.Getenv("RAW_ACTIVITY_MIXED_HEARTBEAT") == "true"
	finalWorker, attempts := retryWorker, int32(2)
	if heartbeat {
		finalWorker, attempts = "mixed-heartbeat-worker", 3
	}
	var prior *failure.Failure
	validStart := func(i int, a *history.ActivityTaskStartedEventAttributes) bool {
		if retryMixed && i == 1 {
			return prior != nil && a.GetAttempt() == attempts && a.GetIdentity() == finalWorker && proto.Equal(a.GetLastFailure(), prior)
		}
		return a.GetAttempt() == 1 && a.GetLastFailure() == nil
	}
	var signals []*history.WorkflowExecutionSignaledEventAttributes
	var held *wf.PollWorkflowTaskQueueResponse
	var err error
	interleaved := os.Getenv("RAW_ACTIVITY_INTERLEAVED") == "true"
	if interleaved {
		ids = append(ids, "third")
	}
	output := payload(byte(2*len(ids) + 1))
	results := make([]*common.Payloads, len(ids))
	var commands []*command.Command
	for i, id := range ids {
		results[i] = payload(byte(len(ids) + i + 1))
		a := &command.ScheduleActivityTaskCommandAttributes{
			ActivityId: id, ActivityType: &common.ActivityType{Name: "binary"}, TaskQueue: req.TaskQueue,
			Input: payload(byte(i + 1)), StartToCloseTimeout: durationpb.New(time.Minute),
			RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 2, BackoffCoefficient: 1},
		}
		if heartbeat && i == 1 {
			a.HeartbeatTimeout = durationpb.New(4 * time.Second)
			a.RetryPolicy.MaximumAttempts = attempts
		}
		commands = append(commands, &command.Command{CommandType: api.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}})
	}
	if err := respond(commands...); err != nil {
		return nil, err
	}
	client := source.workflow
	tokens := map[string][]byte{}
	for range ids {
		task, err := client.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || task.Attempt != 1 || len(task.TaskToken) == 0 || tokens[task.ActivityId] != nil {
			return nil, fmt.Errorf("parallel activity pickup: %v", err)
		}
		i := slices.Index(ids, task.ActivityId)
		if i < 0 || !proto.Equal(task.Input, payload(byte(i+1))) {
			return nil, fmt.Errorf("wrong parallel input for %q", task.ActivityId)
		}
		tokens[task.ActivityId] = task.TaskToken
	}
	for i := len(ids) - 1; i >= 0; i-- {
		if mixed && held != nil {
			s := &wf.SignalWorkflowExecutionRequest{
				Namespace: name, WorkflowExecution: run, SignalName: "before-" + ids[i],
				RequestId: uuid.NewString(), Identity: req.Identity, Input: payload(byte(8 + i)),
			}
			if _, err := client.SignalWorkflowExecution(ctx, s); err != nil {
				return nil, fmt.Errorf("buffer signal %s: %w", s.SignalName, err)
			}
			signals = append(signals, &history.WorkflowExecutionSignaledEventAttributes{
				SignalName: s.SignalName, RequestId: s.RequestId, Identity: s.Identity, Input: s.Input,
			})
		}
		worker := req.Identity
		if retryMixed && i == 1 {
			if held == nil || len(signals) != 1 {
				return nil, fmt.Errorf("retry requires a held task and buffered signal")
			}
			prior = &failure.Failure{Message: "retry second " + run.RunId, Source: req.Identity, FailureInfo: &failure.Failure_ApplicationFailureInfo{
				ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "TransientMixed", Details: payload(10)},
			}}
			if _, err := client.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: tokens[ids[i]], Identity: worker, Failure: prior}); err != nil {
				return nil, fmt.Errorf("fail mixed activity: %w", err)
			}
			worker = retryWorker
			next, err := client.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: worker})
			if err != nil || !proto.Equal(next.GetWorkflowExecution(), run) || next.ActivityId != ids[i] || next.Attempt != 2 || len(next.TaskToken) == 0 || bytes.Equal(tokens[ids[i]], next.TaskToken) || !proto.Equal(next.Input, payload(2)) {
				return nil, fmt.Errorf("mixed retry pickup attempt=%d: %v", next.GetAttempt(), err)
			}
			tokens[ids[i]] = next.TaskToken
			if heartbeat {
				beat := payload(11)
				ack, err := client.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: next.TaskToken, Identity: worker, Details: beat})
				if err != nil || ack.GetCancelRequested() {
					return nil, fmt.Errorf("mixed heartbeat: %v", err)
				}
				if err := checkMixedAttempt(ctx, source, run, ids[i], 2, prior, beat); err != nil {
					return nil, err
				}
				// Leave attempt two running until the server's heartbeat timer fires.
				worker = finalWorker
				third, err := client.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: worker})
				if err != nil || !proto.Equal(third.GetWorkflowExecution(), run) || third.ActivityId != ids[i] || third.Attempt != 3 || len(third.TaskToken) == 0 || bytes.Equal(third.TaskToken, next.TaskToken) || !proto.Equal(third.Input, payload(2)) || !proto.Equal(third.HeartbeatDetails, beat) {
					return nil, fmt.Errorf("mixed heartbeat pickup attempt=%d: %v", third.GetAttempt(), err)
				}
				prior = &failure.Failure{Message: "activity Heartbeat timeout", Source: "Server", FailureInfo: &failure.Failure_TimeoutFailureInfo{
					TimeoutFailureInfo: &failure.TimeoutFailureInfo{TimeoutType: api.TIMEOUT_TYPE_HEARTBEAT},
				}}
				if err := checkMixedAttempt(ctx, source, run, ids[i], 3, prior, beat); err != nil {
					return nil, err
				}
				tokens[ids[i]] = third.TaskToken
			}
		}
		if _, err := client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{
			Namespace: name, TaskToken: tokens[ids[i]], Identity: worker, Result: results[i],
		}); err != nil {
			return nil, fmt.Errorf("complete %s: %w", ids[i], err)
		}
		if interleaved && i == len(ids)-1 {
			if buffered {
				held, err = client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
				if err != nil || !proto.Equal(held.GetWorkflowExecution(), run) || len(held.GetTaskToken()) == 0 {
					return nil, fmt.Errorf("hold workflow task: %v", err)
				}
			} else if err := respond(); err != nil {
				return nil, fmt.Errorf("intermediate workflow task: %w", err)
			}
			desc, err := client.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: name, Execution: run})
			if err != nil || len(desc.GetPendingActivities()) != i {
				return nil, fmt.Errorf("intermediate pending count=%d: %v", len(desc.GetPendingActivities()), err)
			}
			remaining := map[string]bool{}
			for _, a := range desc.PendingActivities {
				if !slices.Contains(ids[:i], a.ActivityId) || remaining[a.ActivityId] || a.State != api.PENDING_ACTIVITY_STATE_STARTED || a.Attempt != 1 {
					return nil, fmt.Errorf("unexpected pending activity %q state=%v attempt=%d", a.ActivityId, a.State, a.Attempt)
				}
				remaining[a.ActivityId] = true
			}
			fmt.Printf("bootstrap intermediate started=%v\n", remaining)
		}
	}
	if buffered {
		before, err := fullLocalHistory(ctx, client, name, run)
		if err != nil || len(before.GetEvents()) == 0 || before.Events[len(before.Events)-1].EventId != held.StartedEventId {
			return nil, fmt.Errorf("history advanced during held task: %v", err)
		}
		schedules := map[string]int64{}
		for _, event := range before.Events {
			if a := event.GetActivityTaskScheduledEventAttributes(); a != nil {
				schedules[a.ActivityId] = event.EventId
			}
		}
		db := &workerCluster{restoreCluster: source}
		id := uuid.MustParse(run.RunId)
		query := fmt.Sprintf("SELECT encode(data,'hex') FROM buffered_events WHERE run_id=decode('%x','hex') ORDER BY id", id[:])
		rows, err := db.sql(ctx, query)
		if err != nil {
			return nil, err
		}
		events, err := bufferedBatches(rows)
		if err != nil || len(events) != 4+len(signals) {
			return nil, fmt.Errorf("buffered activity events=%d: %v", len(events), err)
		}
		for j, i := range []int{1, 0} {
			offset := 2 * j
			if mixed {
				if len(signals) != 2 || events[3*j].EventId >= 0 || !proto.Equal(events[3*j].GetWorkflowExecutionSignaledEventAttributes(), signals[j]) {
					return nil, fmt.Errorf("wrong persisted signal %d", j)
				}
				offset = 3*j + 1
			}
			start, done := events[offset], events[offset+1]
			a := done.GetActivityTaskCompletedEventAttributes()
			schedule := schedules[ids[i]]
			if !validStart(i, start.GetActivityTaskStartedEventAttributes()) || schedule == 0 || start.EventId >= 0 || done.EventId >= 0 || start.GetActivityTaskStartedEventAttributes().GetScheduledEventId() != schedule || a.GetScheduledEventId() != schedule || !proto.Equal(a.GetResult(), results[i]) {
				return nil, fmt.Errorf("wrong buffered activity %s", ids[i])
			}
		}
		desc, err := client.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: name, Execution: run})
		if err != nil || len(desc.GetPendingActivities()) != 0 {
			return nil, fmt.Errorf("pending during buffer=%d: %v", len(desc.GetPendingActivities()), err)
		}
		if _, err := client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: held.TaskToken, Identity: req.Identity}); err != nil {
			return nil, fmt.Errorf("flush activities: %w", err)
		}
		if rows, err := db.sql(ctx, query); err != nil || rows != "" {
			return nil, fmt.Errorf("activity buffer remains after flush: %v", err)
		}
		fmt.Printf("bootstrap held task=%d buffered=%d pending=0 flushed=true\n", held.StartedEventId, len(events))
	}
	close := &command.CompleteWorkflowExecutionCommandAttributes{Result: output}
	if err := respond(&command.Command{CommandType: api.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: close}}); err != nil {
		return nil, err
	}
	want, err := fullLocalHistory(ctx, client, name, run)
	if err != nil || len(want.GetEvents()) == 0 {
		return nil, fmt.Errorf("parallel history: %v", err)
	}
	var scheduled []int64
	starts := map[int64]int64{}
	var completed []int64
	var task, pending, started int64
	var intermediate int64
	for _, event := range want.Events {
		if event.GetActivityTaskFailedEventAttributes() != nil || event.GetActivityTaskTimedOutEventAttributes() != nil {
			return nil, fmt.Errorf("unexpected terminal parallel activity failure")
		}
		if event.GetWorkflowTaskScheduledEventAttributes() != nil {
			pending = event.EventId
		}
		if a := event.GetWorkflowTaskStartedEventAttributes(); a != nil {
			if pending == 0 || a.ScheduledEventId != pending {
				return nil, fmt.Errorf("wrong workflow start %d", event.EventId)
			}
			started = event.EventId
		}
		if a := event.GetWorkflowTaskCompletedEventAttributes(); a != nil {
			if a.ScheduledEventId != pending || a.StartedEventId != started || started == 0 {
				return nil, fmt.Errorf("wrong workflow completion %d", event.EventId)
			}
			task = event.EventId
			if len(completed) > 0 && len(completed) < len(ids) {
				if !interleaved || len(completed) != 1 || intermediate != 0 {
					return nil, fmt.Errorf("unexpected intermediate workflow task %d", task)
				}
				if buffered && started != held.StartedEventId {
					return nil, fmt.Errorf("wrong held workflow start %d", started)
				}
				intermediate = task
			}
		}
		if a := event.GetActivityTaskScheduledEventAttributes(); a != nil {
			i := len(scheduled)
			if i >= len(ids) || a.WorkflowTaskCompletedEventId != task || task == 0 || a.ActivityId != ids[i] || !proto.Equal(a.Input, payload(byte(i+1))) {
				return nil, fmt.Errorf("wrong parallel schedule %d", event.EventId)
			}
			if retryMixed && i == 1 && (a.GetRetryPolicy().GetMaximumAttempts() != attempts || a.RetryPolicy.InitialInterval.AsDuration() != time.Second || (heartbeat && a.HeartbeatTimeout.AsDuration() != 4*time.Second)) {
				return nil, fmt.Errorf("wrong mixed retry policy")
			}
			scheduled = append(scheduled, event.EventId)
		}
		if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
			if len(scheduled) != len(ids) || !slices.Contains(scheduled, a.ScheduledEventId) || starts[a.ScheduledEventId] != 0 || !validStart(slices.Index(scheduled, a.ScheduledEventId), a) {
				return nil, fmt.Errorf("wrong parallel start %d", event.EventId)
			}
			if buffered && len(starts) > 0 && (intermediate == 0 || event.EventId <= intermediate) {
				return nil, fmt.Errorf("activity start escaped buffer %d", event.EventId)
			}
			starts[a.ScheduledEventId] = event.EventId
			if a.Attempt == 3 {
				fmt.Printf("bootstrap mixed schedule=%d start=%d attempt=%d worker=%s timeout=%v\n", a.ScheduledEventId, event.EventId, a.Attempt, a.Identity, a.LastFailure.GetTimeoutFailureInfo().TimeoutType)
			}
			if a.Attempt == 2 {
				fmt.Printf("bootstrap mixed retry schedule=%d start=%d attempt=%d worker=%s failure=%s\n", a.ScheduledEventId, event.EventId, a.Attempt, a.Identity, a.LastFailure.GetApplicationFailureInfo().GetType())
			}
		}
		if a := event.GetActivityTaskCompletedEventAttributes(); a != nil {
			i := len(ids) - 1 - len(completed)
			if len(scheduled) != len(ids) || i < 0 || a.ScheduledEventId != scheduled[i] || a.StartedEventId == 0 || a.StartedEventId != starts[scheduled[i]] || !proto.Equal(a.Result, results[i]) {
				return nil, fmt.Errorf("wrong parallel result %d", event.EventId)
			}
			completed = append(completed, a.ScheduledEventId)
		}
	}
	last := want.Events[len(want.Events)-1].GetWorkflowExecutionCompletedEventAttributes()
	if len(completed) != len(ids) || (interleaved && intermediate == 0) || last.GetWorkflowTaskCompletedEventId() != task || !proto.Equal(last.GetResult(), output) {
		return nil, fmt.Errorf("incomplete parallel workflow")
	}
	if mixed {
		// The flush retains the order of signals and starts, then emits results.
		if len(signals) != 2 || intermediate <= 0 || intermediate+6 >= int64(len(want.Events)) {
			return nil, fmt.Errorf("missing mixed flush at %d", intermediate)
		}
		flush := want.Events[intermediate:]
		for j, signal := range signals {
			if !proto.Equal(flush[2*j].GetWorkflowExecutionSignaledEventAttributes(), signal) || flush[2*j+1].EventId != starts[scheduled[1-j]] || flush[4+j].GetActivityTaskCompletedEventAttributes().GetScheduledEventId() != scheduled[1-j] {
				return nil, fmt.Errorf("mixed flush mismatch at signal %d", j)
			}
		}
		if flush[6].GetWorkflowTaskScheduledEventAttributes() == nil {
			return nil, fmt.Errorf("missing task after mixed flush")
		}
		fmt.Printf("bootstrap mixed signals=%d flush=signal,start,signal,start,result,result,task\n", len(signals))
	}
	fmt.Printf("bootstrap parallel schedules=%v starts=%v completionOrder=%v intermediate=%d workflowTask=%d/%d/%d\n", scheduled, starts, completed, intermediate, pending, started, task)
	return &rawBootstrap{name, ns, run, want, receiver, nil, nil}, nil
}

func checkMixedAttempt(ctx context.Context, source *restoreCluster, run *common.WorkflowExecution, activity string, attempt int32, prior *failure.Failure, beat *common.Payloads) error {
	id := uuid.MustParse(run.RunId)
	rows, err := (&workerCluster{restoreCluster: source}).sql(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM activity_info_maps WHERE run_id=decode('%x','hex')", id[:]))
	if err != nil {
		return err
	}
	for _, row := range strings.Fields(rows) {
		data, err := hex.DecodeString(row)
		a := &pb.ActivityInfo{}
		if err != nil || proto.Unmarshal(data, a) != nil {
			return fmt.Errorf("invalid persisted activity")
		}
		if a.ActivityId != activity {
			continue
		}
		if a.Attempt != attempt || a.StartedEventId == 0 || !proto.Equal(a.RetryLastFailure, prior) || !proto.Equal(a.LastHeartbeatDetails, beat) || a.LastHeartbeatUpdateTime == nil {
			return fmt.Errorf("persisted mixed attempt=%d failure=%v details=%v time=%v", a.Attempt, a.RetryLastFailure, a.LastHeartbeatDetails, a.LastHeartbeatUpdateTime)
		}
		fmt.Printf("bootstrap persisted schedule=%d attempt=%d failure=%s heartbeat=exact\n", a.ScheduledEventId, a.Attempt, a.RetryLastFailure.Message)
		return nil
	}
	return fmt.Errorf("missing persisted activity %s", activity)
}
