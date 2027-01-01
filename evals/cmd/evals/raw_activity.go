package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"time"

	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func rawActivityRoot(ctx context.Context, source, receiver *restoreCluster, name, ns string) (*rawBootstrap, error) {
	client := source.workflow
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(ns, "closed-snapshot-")
	started, err := client.StartWorkflowExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	payload := func(tag byte) *common.Payloads {
		return &common.Payloads{Payloads: []*common.Payload{{
			Metadata: map[string][]byte{"encoding": []byte("binary/plain")},
			Data:     append([]byte{0, tag, 0xff, 0x80}, run.RunId...),
		}}}
	}
	input, result, output := payload(1), payload(2), payload(3)
	respond := func(cmd *command.Command) error {
		task, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || len(task.GetTaskToken()) == 0 {
			return fmt.Errorf("bootstrap workflow task: %v", err)
		}
		_, err = client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: name, TaskToken: task.TaskToken, Identity: req.Identity, Commands: []*command.Command{cmd},
		})
		return err
	}
	a := &command.ScheduleActivityTaskCommandAttributes{
		ActivityId: "bootstrap", ActivityType: &common.ActivityType{Name: "binary"}, TaskQueue: req.TaskQueue,
		Input: input, StartToCloseTimeout: durationpb.New(time.Minute),
	}
	retry := os.Getenv("RAW_ACTIVITY_RETRY") == "true"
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
	if _, err := client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: activity.TaskToken, Identity: worker, Result: result}); err != nil {
		return nil, err
	}
	close := &command.CompleteWorkflowExecutionCommandAttributes{Result: output}
	if err := respond(&command.Command{CommandType: api.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: close}}); err != nil {
		return nil, err
	}
	want, err := fullLocalHistory(ctx, client, name, run)
	if err != nil || len(want.GetEvents()) == 0 {
		return nil, fmt.Errorf("bootstrap activity history: %v", err)
	}
	var scheduled, picked, completed int64
	for _, event := range want.Events {
		if event.GetActivityTaskFailedEventAttributes() != nil {
			return nil, fmt.Errorf("intermediate failure persisted as terminal activity event")
		}
		if attrs := event.GetActivityTaskScheduledEventAttributes(); attrs != nil {
			if retry && (attrs.GetRetryPolicy().GetMaximumAttempts() != attempt || attrs.RetryPolicy.InitialInterval.AsDuration() != time.Second) {
				return nil, fmt.Errorf("wrong activity retry policy %v", attrs.RetryPolicy)
			}
			if scheduled != 0 || attrs.ActivityId != a.ActivityId || !proto.Equal(attrs.Input, input) {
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
			if picked == 0 || completed != 0 || attrs.ScheduledEventId != scheduled || attrs.StartedEventId != picked || !proto.Equal(attrs.Result, result) {
				return nil, fmt.Errorf("invalid bootstrap activity completion")
			}
			completed = event.EventId
		}
	}
	last := want.Events[len(want.Events)-1]
	if completed == 0 || !proto.Equal(last.GetWorkflowExecutionCompletedEventAttributes().GetResult(), output) {
		return nil, fmt.Errorf("missing binary activity or workflow result")
	}
	fmt.Printf("bootstrap binary activity schedule=%d start=%d result=%d workflow=%d\n", scheduled, picked, completed, last.EventId)
	return &rawBootstrap{name, ns, run, want, receiver}, nil
}
