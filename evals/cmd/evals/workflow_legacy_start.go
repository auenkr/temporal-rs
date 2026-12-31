package main

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	details "go.temporal.io/api/errordetails/v1"
	failurepb "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// A new update must expose the original generated start ID under FAIL.
// Leave the original request empty for same-update attachment and replay.
func legacyStartConflict(ctx context.Context, clients []wf.WorkflowServiceClient, req *wf.ExecuteMultiOperationRequest, run *commonpb.WorkflowExecution) (string, error) {
	conflict := proto.CloneOf(req)
	conflict.Operations[1].GetUpdateWorkflow().Request.Meta.UpdateId = uuid.NewString()
	var baseline *status.Status
	var createID string
	for _, requestID := range []string{"", uuid.NewString()} {
		conflict.Operations[0].GetStartWorkflow().RequestId = requestID
		for i, api := range clients {
			resp, err := api.ExecuteMultiOperation(ctx, proto.CloneOf(conflict))
			st := status.Convert(err)
			if resp != nil || status.Code(err) != codes.AlreadyExists || len(st.Details()) != 1 {
				return "", fmt.Errorf("legacy conflict listener=%d: %v %v", i, resp, err)
			}
			f, ok := st.Details()[0].(*details.MultiOperationExecutionFailure)
			if !ok || len(f.Statuses) != 2 || f.Statuses[0].Code != int32(codes.AlreadyExists) ||
				f.Statuses[0].Message != fmt.Sprintf("Workflow execution is already running. WorkflowId: %s, RunId: %s.", run.WorkflowId, run.RunId) ||
				len(f.Statuses[0].Details) != 1 || f.Statuses[1].Code != int32(codes.Aborted) ||
				len(f.Statuses[1].Details) != 1 || !f.Statuses[1].Details[0].MessageIs(&failurepb.MultiOperationExecutionAborted{}) {
				return "", fmt.Errorf("legacy conflict operations listener=%d: %v", i, st.Proto())
			}
			var started details.WorkflowExecutionAlreadyStartedFailure
			if err := f.Statuses[0].Details[0].UnmarshalTo(&started); err != nil || started.RunId != run.RunId ||
				started.FirstExecutionRunId != run.RunId || uuid.Validate(started.StartRequestId) != nil || started.StartRequestId == requestID {
				return "", fmt.Errorf("legacy conflict identity listener=%d: %v %v", i, &started, err)
			}
			if baseline == nil {
				baseline, createID = st, started.StartRequestId
			} else if !proto.Equal(baseline.Proto(), st.Proto()) {
				return "", fmt.Errorf("legacy conflict differs listener=%d: %v vs %v", i, baseline.Proto(), st.Proto())
			}
		}
	}
	return createID, nil
}
