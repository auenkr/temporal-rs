package main

import (
	"context"
	"errors"
	"fmt"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	details "go.temporal.io/api/errordetails/v1"
	failurepb "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const invalidAmount = "amount must be positive"

func validationCounter(ctx workflow.Context) (int, error) {
	total := 0
	err := workflow.SetUpdateHandlerWithOptions(ctx, "add", func(_ workflow.Context, n int) (int, error) {
		total += n
		return total, nil
	}, workflow.UpdateHandlerOptions{Validator: func(n int) error {
		if n <= 0 {
			return errors.New(invalidAmount)
		}
		return nil
	}})
	if err != nil {
		return 0, err
	}
	workflow.GetSignalChannel(ctx, "finish").Receive(ctx, nil)
	return total, nil
}

func validateUpdateStart(ctx context.Context, c client.Client, first, second wf.WorkflowServiceClient, req *wf.ExecuteMultiOperationRequest, impl string) error {
	start := req.Operations[0].GetStartWorkflow()
	start.WorkflowType.Name = "ValidationCounter"
	update := req.Operations[1].GetUpdateWorkflow()
	update.WaitPolicy.LifecycleStage = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
	input := update.Request.Input
	input.Name = ""
	codec := converter.GetDefaultDataConverter()
	var err error
	input.Args, err = codec.ToPayloads(-1)
	if err != nil {
		return err
	}
	db, err := workflowEvalDB(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	// Frontend validation must abort both operations before History writes.
	var previous *status.Status
	for _, api := range []wf.WorkflowServiceClient{first, second} {
		_, err := api.ExecuteMultiOperation(ctx, req)
		st := status.Convert(err)
		if status.Code(err) != codes.InvalidArgument || st.Message() != "Update-with-Start could not be executed." || len(st.Details()) != 1 {
			return fmt.Errorf("malformed update status: %v", err)
		}
		f, ok := st.Details()[0].(*details.MultiOperationExecutionFailure)
		if !ok || len(f.Statuses) != 2 || f.Statuses[0].Code != int32(codes.Aborted) ||
			f.Statuses[0].Message != "Operation was aborted." || len(f.Statuses[0].Details) != 1 ||
			!f.Statuses[0].Details[0].MessageIs(&failurepb.MultiOperationExecutionAborted{}) ||
			f.Statuses[1].Code != int32(codes.InvalidArgument) || f.Statuses[1].Message != "Update name is not set on request." {
			return fmt.Errorf("malformed update operations: %v", st.Proto())
		}
		if previous != nil && !proto.Equal(previous.Proto(), st.Proto()) {
			return fmt.Errorf("validation changed across Frontends: %v %v", previous.Proto(), st.Proto())
		}
		previous = st
		var runs, current int
		err = db.QueryRow(ctx, `SELECT (SELECT count(*) FROM executions WHERE workflow_id=$1),
			(SELECT count(*) FROM current_executions WHERE workflow_id=$1)`, start.WorkflowId).Scan(&runs, &current)
		if err != nil || runs != 0 || current != 0 {
			return fmt.Errorf("malformed start persisted runs=%d current=%d: %v", runs, current, err)
		}
	}
	fmt.Printf("Update validation frontend=%s aborted=1 invalid=1 runs=0 current=0 cross_retry=true\n", impl)

	// Repair the envelope only. The worker rejects the negative argument
	// after creation. Neither rejection should consume the update ID.
	input.Name = "add"
	run := &commonpb.WorkflowExecution{WorkflowId: start.WorkflowId}
	call := func(api wf.WorkflowServiceClient, created bool, state enumspb.WorkflowExecutionStatus) (*wf.UpdateWorkflowExecutionResponse, error) {
		resp, err := api.ExecuteMultiOperation(ctx, req)
		if err != nil || len(resp.GetResponses()) != 2 {
			return nil, fmt.Errorf("expected OK multi-operation: %v %v", resp, err)
		}
		s := resp.Responses[0].GetStartWorkflow()
		u := resp.Responses[1].GetUpdateWorkflow()
		if created {
			run.RunId = s.GetRunId()
		}
		if run.RunId == "" || s.GetRunId() != run.RunId || s.GetStarted() != created || s.GetStatus() != state ||
			!proto.Equal(u.GetUpdateRef().GetWorkflowExecution(), run) || u.GetUpdateRef().GetUpdateId() != update.Request.Meta.UpdateId ||
			u.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED {
			return nil, fmt.Errorf("wrong start or update reference: %v", resp)
		}
		return u, nil
	}
	const running = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	for i, api := range []wf.WorkflowServiceClient{first, second} {
		u, err := call(api, i == 0, running)
		if err != nil || u.GetOutcome().GetFailure().GetMessage() != invalidAmount {
			return fmt.Errorf("worker rejection %d: %v %v", i, u, err)
		}
		h, err := fullLocalHistory(ctx, api, req.Namespace, run)
		if err != nil || len(h.GetEvents()) == 0 || h.Events[0].GetWorkflowExecutionStartedEventAttributes().GetFirstExecutionRunId() != run.RunId {
			return fmt.Errorf("missing start after worker rejection: %v %v", h, err)
		}
		for _, event := range h.Events {
			if event.GetWorkflowExecutionUpdateAcceptedEventAttributes() != nil || event.GetWorkflowExecutionUpdateCompletedEventAttributes() != nil {
				return fmt.Errorf("validator rejection persisted update: %v", event)
			}
		}
	}
	input.Args, err = codec.ToPayloads(7)
	if err != nil {
		return err
	}
	corrected, err := call(second, false, running)
	var total int
	if err != nil || codec.FromPayloads(corrected.GetOutcome().GetSuccess(), &total) != nil || total != 7 {
		return fmt.Errorf("corrected same-ID update: %v %v", corrected, err)
	}
	// Restore the rejected payload. A completed ID now wins over validation.
	input.Args, err = codec.ToPayloads(-1)
	if err != nil {
		return err
	}
	replay, err := call(first, false, running)
	if err != nil || !proto.Equal(replay, corrected) {
		return fmt.Errorf("running replay: %v %v", replay, err)
	}
	if err := c.SignalWorkflow(ctx, start.WorkflowId, run.RunId, "finish", true); err != nil {
		return err
	}
	var result int
	if err := c.GetWorkflow(ctx, start.WorkflowId, run.RunId).Get(ctx, &result); err != nil || result != 7 {
		return fmt.Errorf("workflow result %d: %v", result, err)
	}
	replay, err = call(second, false, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED)
	if err != nil || !proto.Equal(replay, corrected) {
		return fmt.Errorf("closed replay: %v %v", replay, err)
	}
	h, err := fullLocalHistory(ctx, first, req.Namespace, run)
	if err != nil {
		return err
	}
	var accepted int64
	completed := 0
	for _, event := range h.Events {
		if a := event.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil {
			if accepted != 0 || a.ProtocolInstanceId != update.Request.Meta.UpdateId {
				return fmt.Errorf("unexpected acceptance: %v", event)
			}
			accepted = event.EventId
		}
		if d := event.GetWorkflowExecutionUpdateCompletedEventAttributes(); d != nil {
			completed++
			if accepted == 0 || d.AcceptedEventId != accepted || !proto.Equal(d.Outcome, corrected.Outcome) {
				return fmt.Errorf("unexpected completion: %v", event)
			}
		}
	}
	if completed != 1 {
		return fmt.Errorf("expected one corrected completion, got %d", completed)
	}
	if err := checkCompletedWorkflowRows(ctx, first, req.Namespace, start.WorkflowId, start.RequestId, run.RunId, len(h.Events)); err != nil {
		return err
	}
	fmt.Printf("Worker validation frontend=%s rejected=2 runs=1 corrected=7 completed=1 running_replay=true closed_replay=true\n", impl)
	return nil
}
