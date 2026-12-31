package main

import (
	"context"
	"fmt"

	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Only the harness keeps the decoded response. Recovery gets no learned run
// ID on Unavailable and cannot use the harness's persistence assertions.
func initialReset(ctx context.Context, client wf.WorkflowServiceClient, req *wf.ResetWorkflowExecutionRequest, lose bool, observed *string) (*wf.ResetWorkflowExecutionResponse, error) {
	resp, err := client.ResetWorkflowExecution(ctx, proto.CloneOf(req))
	if err != nil {
		return nil, err
	}
	*observed = resp.RunId
	if lose {
		return nil, status.Error(codes.Unavailable, "discarded successful reset response")
	}
	return resp, nil
}

type resetReader interface {
	DescribeWorkflowExecution(context.Context, *wf.DescribeWorkflowExecutionRequest, ...grpc.CallOption) (*wf.DescribeWorkflowExecutionResponse, error)
}

// An observation cannot authorize a subsequent reset. Return the recorded
// outcome or an explicit reconciliation decision without any write method.
func reconcileReset(ctx context.Context, reader resetReader, ns, workflowID, receipt string) (string, string, error) {
	desc, err := reader.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{
		Namespace: ns, Execution: &common.WorkflowExecution{WorkflowId: workflowID},
	})
	if err != nil {
		return "unresolved", "", err
	}
	current := desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	if current == "" {
		return "unresolved", "", fmt.Errorf("no current run")
	}
	if receipt == "" {
		return "unresolved", current, nil
	}
	if receipt != current {
		return "superseded", current, nil
	}
	return "recorded", current, nil
}
