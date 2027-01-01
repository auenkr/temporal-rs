package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	history "go.temporal.io/api/history/v1"
	nexus "go.temporal.io/api/nexus/v1"
	operator "go.temporal.io/api/operatorservice/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	commonnexus "go.temporal.io/server/common/nexus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func missingNexusEndpoint(ctx context.Context, client wf.WorkflowServiceClient, name, owner string) error {
	start := smokeStartRequest(name)
	resp, err := client.StartWorkflowExecution(ctx, start)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: resp.RunId}
	task, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: start.TaskQueue, Identity: start.Identity})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) {
		return fmt.Errorf("missing endpoint poll: %v", err)
	}
	missing := "missing-" + uuid.NewString()
	cmd := &command.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION, Attributes: &command.Command_ScheduleNexusOperationCommandAttributes{
		ScheduleNexusOperationCommandAttributes: &command.ScheduleNexusOperationCommandAttributes{Endpoint: missing, Service: "test", Operation: "echo"},
	}}
	_, err = client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Identity: start.Identity, Commands: []*command.Command{cmd}})
	if status.Code(err) != codes.InvalidArgument || !strings.HasSuffix(status.Convert(err).Message(), fmt.Sprintf("endpoint %q not found", missing)) {
		return fmt.Errorf("missing endpoint status: %v", err)
	}
	h, err := fullLocalHistory(ctx, client, name, run)
	if err != nil || len(h.GetEvents()) != 5 || h.Events[3].GetWorkflowTaskFailedEventAttributes().GetCause() != enums.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES || h.Events[4].GetWorkflowTaskScheduledEventAttributes() == nil {
		return fmt.Errorf("missing endpoint history %v: %v", h, err)
	}
	fmt.Printf("Nexus missing endpoint rejected owner=%s\n", owner)
	return nil
}

func nexusDelivery(suite context.Context, active *restoreCluster, db *workerCluster, name, sourceID, workerName, target string, buffered, synchronous bool) error {
	ctx, cancel := context.WithTimeout(suite, 90*time.Second)
	defer cancel()
	client := active.workflow
	start, worker := smokeStartRequest(name), smokeStartRequest(workerName)
	endpoint := worker.TaskQueue.Name
	created, err := operator.NewOperatorServiceClient(active.conn).CreateNexusEndpoint(ctx, &operator.CreateNexusEndpointRequest{
		Spec: &nexus.EndpointSpec{Name: endpoint, Target: &nexus.EndpointTarget{Variant: &nexus.EndpointTarget_Worker_{
			Worker: &nexus.EndpointTarget_Worker{Namespace: workerName, TaskQueue: endpoint},
		}}},
	})
	if err != nil {
		return err
	}
	started, err := client.StartWorkflowExecution(ctx, start)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: started.RunId}
	poll := func() (*wf.PollWorkflowTaskQueueResponse, error) {
		task, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: start.TaskQueue, Identity: start.Identity})
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) {
			return nil, fmt.Errorf("workflow poll: %v", err)
		}
		return task, nil
	}
	task, err := poll()
	if err != nil {
		return err
	}
	payload := &common.Payload{Metadata: map[string][]byte{"encoding": []byte("binary/plain")}, Data: []byte("loopback")}
	schedule := &command.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION, Attributes: &command.Command_ScheduleNexusOperationCommandAttributes{
		ScheduleNexusOperationCommandAttributes: &command.ScheduleNexusOperationCommandAttributes{Endpoint: endpoint, Service: "test", Operation: "echo", Input: payload, ScheduleToCloseTimeout: durationpb.New(time.Minute)},
	}}
	complete := func(cmd *command.Command) error {
		_, err := client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Identity: start.Identity, Commands: []*command.Command{cmd}})
		return err
	}
	if err := complete(schedule); err != nil {
		return fmt.Errorf("schedule: %w", err)
	}
	before, err := fullLocalHistory(ctx, client, name, run)
	if err != nil || len(before.GetEvents()) != 5 {
		return fmt.Errorf("schedule history %v: %v", before, err)
	}
	scheduled := before.Events[4].GetNexusOperationScheduledEventAttributes()
	if scheduled.GetWorkflowTaskCompletedEventId() != 4 || scheduled.GetEndpointId() != created.Endpoint.Id || scheduled.GetRequestId() == "" || !proto.Equal(scheduled.Input, payload) {
		return fmt.Errorf("schedule linkage %v", scheduled)
	}
	fmt.Printf("Nexus scheduled request=%s\n", scheduled.RequestId)
	if workerName != name {
		call, stop := context.WithTimeout(ctx, 20*time.Second)
		window := time.AfterFunc(2*time.Second, stop)
		wrong, err := client.PollNexusTaskQueue(call, &wf.PollNexusTaskQueueRequest{Namespace: name, TaskQueue: worker.TaskQueue, Identity: "isolated-negative-control"})
		early := window.Stop()
		stop()
		if early || ctx.Err() != nil || (err != nil && status.Code(err) != codes.Canceled) || len(wrong.GetTaskToken()) != 0 || wrong.GetRequest() != nil {
			return fmt.Errorf("unexpected source namespace poll %v: %v", wrong, err)
		}
		_, err = client.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: workerName, Execution: run})
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("source execution visible in worker namespace: %v", err)
		}
		fmt.Printf("Nexus namespace isolation verified source=%s worker=%s endpoint=%s\n", name, workerName, endpoint)
	}
	pollNexus := func() (*wf.PollNexusTaskQueueResponse, error) {
		call, stop := context.WithTimeout(ctx, 20*time.Second)
		defer stop()
		return client.PollNexusTaskQueue(call, &wf.PollNexusTaskQueueRequest{Namespace: workerName, TaskQueue: worker.TaskQueue, Identity: worker.Identity})
	}
	retry := func(job *wf.PollNexusTaskQueueResponse) error {
		_, err := client.RespondNexusTaskFailed(ctx, &wf.RespondNexusTaskFailedRequest{
			Namespace: workerName, Identity: worker.Identity, TaskToken: job.TaskToken, PollerGroupId: job.PollerGroupId,
			Failure: &failure.Failure{Message: "retry later", FailureInfo: &failure.Failure_NexusHandlerFailureInfo{NexusHandlerFailureInfo: &failure.NexusHandlerFailureInfo{Type: "UNAVAILABLE", RetryBehavior: enums.NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE}}},
		})
		return err
	}
	var callback string
	for attempt := 1; attempt <= 2; attempt++ {
		job, err := pollNexus()
		req := job.GetRequest().GetStartOperation()
		if err != nil || req.GetRequestId() != scheduled.RequestId || !proto.Equal(req.GetPayload(), payload) || req.GetService() != "test" || req.GetOperation() != "echo" {
			return fmt.Errorf("start attempt=%d request=%v: %v", attempt, req, err)
		}
		if attempt == 1 && !synchronous {
			if err := retry(job); err != nil {
				return err
			}
			continue
		}
		for key, value := range req.CallbackHeader {
			if strings.EqualFold(key, "Temporal-Callback-Token") {
				callback = value
			}
		}
		success := &nexus.StartOperationResponse{Variant: &nexus.StartOperationResponse_AsyncSuccess{AsyncSuccess: &nexus.StartOperationResponse_Async{OperationToken: "test-token"}}}
		if synchronous {
			success.Variant = &nexus.StartOperationResponse_SyncSuccess{SyncSuccess: &nexus.StartOperationResponse_Sync{Payload: payload}}
		}
		_, err = client.RespondNexusTaskCompleted(ctx, &wf.RespondNexusTaskCompletedRequest{
			Namespace: workerName, Identity: worker.Identity, TaskToken: job.TaskToken, PollerGroupId: job.PollerGroupId,
			Response: &nexus.Response{Variant: &nexus.Response_StartOperation{StartOperation: success}},
		})
		if err != nil {
			return err
		}
		if synchronous {
			return awaitRestoreFor(ctx, 15*time.Second, "Nexus synchronous success owner="+target, func(call context.Context) error {
				h, err := fullLocalHistory(call, client, name, run)
				if err != nil || len(h.GetEvents()) != 7 || h.Events[6].GetWorkflowTaskScheduledEventAttributes() == nil {
					return fmt.Errorf("synchronous history: %v: %v", h, err)
				}
				done := h.Events[5].GetNexusOperationCompletedEventAttributes()
				if done.GetScheduledEventId() != 5 || done.GetRequestId() != scheduled.RequestId || !proto.Equal(done.GetResult(), payload) {
					return fmt.Errorf("synchronous result %v", done)
				}
				return nil
			})
		}
	}
	token, err := commonnexus.DecodeCallbackToken(callback)
	if err != nil {
		return err
	}
	ref, err := commonnexus.NewCallbackTokenGenerator().DecodeCompletion(token)
	if err != nil || ref.GetNamespaceId() != sourceID || ref.GetWorkflowId() != run.WorkflowId || ref.GetRequestId() != scheduled.RequestId || ref.GetRunId() != run.RunId {
		return fmt.Errorf("invalid callback reference: %v", err)
	}
	if err := awaitRestoreFor(ctx, 15*time.Second, "Nexus async retry started", func(call context.Context) error {
		h, err := fullLocalHistory(call, client, name, run)
		if err != nil || len(h.GetEvents()) != 7 || h.Events[5].GetNexusOperationStartedEventAttributes().GetScheduledEventId() != 5 {
			return fmt.Errorf("async start history %v: %v", h, err)
		}
		return nil
	}); err != nil {
		return err
	}
	key := uuid.MustParse(run.RunId)
	row, err := db.sql(ctx, fmt.Sprintf("SELECT db_record_version FROM executions WHERE run_id=decode('%x','hex') AND next_event_id=8", key[:]))
	if err != nil {
		return err
	}
	version, err := strconv.ParseInt(row, 10, 64)
	if err != nil {
		return err
	}
	swap := resetSwap{target: target, nextID: 8}
	if err := swap.replace(suite, active, db, start, run.RunId, version); err != nil {
		return err
	}
	task, err = poll()
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	finish := func() error {
		_, err := hs.NewHistoryServiceClient(conn).CompleteNexusOperation(ctx, &hs.CompleteNexusOperationRequest{
			Completion: ref, OperationToken: "test-token", State: "succeeded", Outcome: &hs.CompleteNexusOperationRequest_Success{Success: payload},
		})
		return err
	}
	if buffered {
		if err := finish(); err != nil {
			return fmt.Errorf("buffer completion: %w", err)
		}
	}
	if err := complete(&command.Command{CommandType: enums.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION, Attributes: &command.Command_RequestCancelNexusOperationCommandAttributes{
		RequestCancelNexusOperationCommandAttributes: &command.RequestCancelNexusOperationCommandAttributes{ScheduledEventId: 5},
	}}); err != nil {
		return fmt.Errorf("cancel command: %w", err)
	}
	if !buffered {
		job, err := pollNexus()
		if err != nil || job.GetRequest().GetCancelOperation().GetOperationToken() != "test-token" {
			return fmt.Errorf("cancel poll %v: %v", job.GetRequest(), err)
		}
		if err := retry(job); err != nil {
			return err
		}
		again, err := pollNexus()
		if err != nil || !proto.Equal(again.GetRequest().GetCancelOperation(), job.Request.GetCancelOperation()) {
			return fmt.Errorf("cancel retry %v: %v", again.GetRequest(), err)
		}
		job = again
		_, err = client.RespondNexusTaskCompleted(ctx, &wf.RespondNexusTaskCompletedRequest{
			Namespace: workerName, Identity: worker.Identity, TaskToken: job.TaskToken, PollerGroupId: job.PollerGroupId,
			Response: &nexus.Response{Variant: &nexus.Response_CancelOperation{CancelOperation: &nexus.CancelOperationResponse{}}},
		})
		if err != nil {
			return err
		}
		if err := awaitRestoreFor(ctx, 15*time.Second, "cancel delivery acknowledged", func(call context.Context) error {
			h, err := fullLocalHistory(call, client, name, run)
			if err != nil || len(h.GetEvents()) < 11 || h.Events[10].GetNexusOperationCancelRequestCompletedEventAttributes().GetRequestedEventId() != 10 {
				return fmt.Errorf("cancel history %v: %v", h, err)
			}
			return nil
		}); err != nil {
			return err
		}
		if err := finish(); err != nil {
			return fmt.Errorf("completion: %w", err)
		}
	}
	final, err := fullLocalHistory(ctx, client, name, run)
	want := 13
	if buffered {
		want = 12
	}
	if err != nil || len(final.GetEvents()) != want || final.Events[9].GetNexusOperationCancelRequestedEventAttributes().GetScheduledEventId() != 5 || final.Events[9].GetNexusOperationCancelRequestedEventAttributes().GetWorkflowTaskCompletedEventId() != 9 {
		return fmt.Errorf("operation history %v: %v", final, err)
	}
	count := 0
	for _, event := range final.Events {
		if result := event.GetNexusOperationCompletedEventAttributes(); result != nil {
			if result.ScheduledEventId != 5 || result.RequestId != scheduled.RequestId || !proto.Equal(result.Result, payload) || (buffered && event.EventId != 11) {
				return fmt.Errorf("invalid completion: %v", event)
			}
			count++
		}
	}
	if err := finish(); count != 1 || status.Code(err) != codes.NotFound {
		return fmt.Errorf("terminal events=%d duplicate=%v", count, err)
	}
	after, err := fullLocalHistory(ctx, client, name, run)
	if err != nil || !proto.Equal(final, after) {
		return fmt.Errorf("duplicate changed history: %v", err)
	}
	fmt.Printf("Nexus delivery verified target=%s buffered=%t events=%d\n", target, buffered, len(final.Events))
	return nil
}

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
