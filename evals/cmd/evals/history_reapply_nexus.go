package main

import (
	"context"
	"fmt"
	"strings"

	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func nexusCommandRejections(ctx context.Context, client wf.WorkflowServiceClient, name string) (func(context.Context) error, error) {
	schedule := enums.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION
	cancel := enums.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION
	badSchedule := enums.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES
	badCancel := enums.WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES
	results := make(map[*common.WorkflowExecution]*history.History)
	for _, test := range []struct {
		cmd     *command.Command
		cause   enums.WorkflowTaskFailedCause
		message string
	}{
		{&command.Command{CommandType: schedule}, badSchedule, "empty ScheduleNexusOperationCommandAttributes"},
		{&command.Command{CommandType: cancel}, badCancel, "empty CancelNexusOperationCommandAttributes"},
		{&command.Command{CommandType: schedule, Attributes: &command.Command_ScheduleNexusOperationCommandAttributes{
			ScheduleNexusOperationCommandAttributes: &command.ScheduleNexusOperationCommandAttributes{Endpoint: "__temporal_system", NexusHeader: map[string]string{"x-test": "fixture"}},
		}}, badSchedule, "ScheduleNexusOperationCommandAttributes.NexusHeader must be empty when using __temporal_system endpoint"},
		{&command.Command{CommandType: cancel, Attributes: &command.Command_RequestCancelNexusOperationCommandAttributes{
			RequestCancelNexusOperationCommandAttributes: &command.RequestCancelNexusOperationCommandAttributes{ScheduledEventId: 99},
		}}, badCancel, "requested cancelation for a non-existing or already completed operation with scheduled event ID of 99"},
	} {
		start := smokeStartRequest(name)
		response, err := client.StartWorkflowExecution(ctx, start)
		if err != nil {
			return nil, err
		}
		run := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: response.RunId}
		task, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: start.TaskQueue, Identity: start.Identity})
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) {
			return nil, fmt.Errorf("Nexus task: %v", err)
		}
		_, err = client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: start.Identity, TaskToken: task.TaskToken, Commands: []*command.Command{test.cmd}})
		if status.Code(err) != codes.InvalidArgument || !strings.HasSuffix(status.Convert(err).Message(), test.message) {
			return nil, fmt.Errorf("expected %s, got %v", test.message, err)
		}
		before, err := fullLocalHistory(ctx, client, name, run)
		if err != nil || len(before.GetEvents()) != 5 || before.Events[3].GetWorkflowTaskFailedEventAttributes().GetCause() != test.cause || before.Events[4].GetWorkflowTaskScheduledEventAttributes() == nil {
			return nil, fmt.Errorf("Nexus failure history %v: %v", before, err)
		}
		results[run] = before
		fmt.Printf("Nexus rejection cause=%s message=%s\n", test.cause, test.message)
	}
	return func(call context.Context) error {
		for run, before := range results {
			after, err := fullLocalHistory(call, client, name, run)
			if err != nil || !proto.Equal(before, after) {
				return fmt.Errorf("Nexus rejection changed after replacement %v: %v", after, err)
			}
		}
		fmt.Printf("Nexus rejection histories unchanged=%d\n", len(results))
		return nil
	}, nil
}
