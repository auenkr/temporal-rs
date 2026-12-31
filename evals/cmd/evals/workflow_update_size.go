package main

import (
	"context"
	"fmt"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	details "go.temporal.io/api/errordetails/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Go's payloadSizeLimiter includes the new update ID as both registry key
// and update field before checking the serialized request against the cap.
func updateByteBoundary(ctx context.Context, first, second wf.WorkflowServiceClient, req *wf.ExecuteMultiOperationRequest, impl string) error {
	start := req.Operations[0].GetStartWorkflow()
	start.WorkflowType.Name = "PolicyCounter"
	update := req.Operations[1].GetUpdateWorkflow()
	update.WaitPolicy.LifecycleStage = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
	body := update.Request
	header := &commonpb.Payload{Metadata: map[string][]byte{"empty": {}}}
	body.Input.Header = &commonpb.Header{Fields: map[string]*commonpb.Payload{"probe": header}}
	size := func() int { return 2*len(body.Meta.UpdateId) + proto.Size(body) }
	for size() < 512 {
		header.Data = append(header.Data, 'a')
	}
	if size() != 512 {
		return fmt.Errorf("unexpected boundary %d", size())
	}
	db, err := workflowEvalDB(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	for _, api := range []wf.WorkflowServiceClient{first, second} {
		resp, err := api.ExecuteMultiOperation(ctx, req)
		st := status.Convert(err)
		if status.Code(err) != codes.ResourceExhausted || len(st.Details()) != 1 {
			return fmt.Errorf("expected 512-byte limit error: %v %v", resp, err)
		}
		f, ok := st.Details()[0].(*details.MultiOperationExecutionFailure)
		if !ok || len(f.Statuses) != 2 || f.Statuses[0].Code != int32(codes.Aborted) ||
			f.Statuses[1].Code != int32(codes.ResourceExhausted) || len(f.Statuses[1].Details) != 1 ||
			f.Statuses[1].Message != "limit on total payload size of in-flight updates has been reached (512 bytes)" {
			return fmt.Errorf("unexpected limit statuses: %v", st.Proto())
		}
		var exhausted details.ResourceExhaustedFailure
		if f.Statuses[1].Details[0].UnmarshalTo(&exhausted) != nil ||
			exhausted.Cause != enumspb.RESOURCE_EXHAUSTED_CAUSE_CONCURRENT_LIMIT || exhausted.Scope != enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE {
			return fmt.Errorf("unexpected limit cause: %v", st.Proto())
		}
		var runs, current int
		err = db.QueryRow(ctx, `SELECT (SELECT count(*) FROM executions WHERE workflow_id=$1),
			(SELECT count(*) FROM current_executions WHERE workflow_id=$1)`, start.WorkflowId).Scan(&runs, &current)
		if err != nil || runs != 0 || current != 0 {
			return fmt.Errorf("limit left runs=%d current=%d: %v", runs, current, err)
		}
	}
	header.Data = header.Data[:len(header.Data)-1]
	if size() != 511 {
		return fmt.Errorf("unexpected corrected size %d", size())
	}
	var run *commonpb.WorkflowExecution
	for i, api := range []wf.WorkflowServiceClient{second, first} {
		resp, err := api.ExecuteMultiOperation(ctx, req)
		if err != nil || len(resp.GetResponses()) != 2 {
			return fmt.Errorf("corrected update: %v %v", resp, err)
		}
		s := resp.Responses[0].GetStartWorkflow()
		u := resp.Responses[1].GetUpdateWorkflow()
		if i == 0 {
			run = &commonpb.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: s.GetRunId()}
		}
		var value int
		if s.GetStarted() != (i == 0) || run.RunId == "" || s.GetRunId() != run.RunId ||
			u.GetUpdateRef().GetUpdateId() != body.Meta.UpdateId || !proto.Equal(u.GetUpdateRef().GetWorkflowExecution(), run) ||
			converter.GetDefaultDataConverter().FromPayloads(u.GetOutcome().GetSuccess(), &value) != nil || value != 1 {
			return fmt.Errorf("corrected retry: %v", resp)
		}
	}
	if _, err := first.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: req.Namespace, WorkflowExecution: run}); err != nil {
		return err
	}
	fmt.Printf("Update byte limit frontend=%s rejected=512 rows=0 corrected=511 outcome=1 replay=1\n", impl)
	return nil
}
