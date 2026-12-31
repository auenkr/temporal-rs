package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	filterpb "go.temporal.io/api/filter/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func startDelayedRun(ctx context.Context, api wf.WorkflowServiceClient, ns string, delay time.Duration) (*commonpb.WorkflowExecution, error) {
	exec := &commonpb.WorkflowExecution{WorkflowId: "delayed-" + uuid.NewString()}
	start, err := api.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: exec.WorkflowId, RequestId: uuid.NewString(),
		WorkflowType:             &commonpb.WorkflowType{Name: "DelayedClose"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: exec.WorkflowId},
		WorkflowExecutionTimeout: durationpb.New(10 * time.Minute),
		WorkflowStartDelay:       durationpb.New(delay),
	})
	if err != nil || start.GetRunId() == "" {
		return nil, fmt.Errorf("start delayed workflow: %v %v", start, err)
	}
	exec.RunId = start.RunId
	open, err := api.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: exec})
	info := open.GetWorkflowExecutionInfo()
	if err != nil || info.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING || info.GetExecutionDuration() != nil ||
		info.GetExecutionTime().AsTime().Sub(info.GetStartTime().AsTime()) != delay {
		return nil, fmt.Errorf("open delayed workflow: %v %v", info, err)
	}
	return exec, nil
}

// Termination during backoff gives a negative duration without changing the clock.
func closeBeforeExecution(ctx context.Context, api wf.WorkflowServiceClient, ns string) (*commonpb.WorkflowExecution, error) {
	exec, err := startDelayedRun(ctx, api, ns, 5*time.Minute)
	if err != nil {
		return nil, err
	}
	_, err = api.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: exec, Reason: "before first task"})
	return exec, err
}

func checkWorkflowDuration(ctx context.Context, api wf.WorkflowServiceClient, ns, impl string, exec *commonpb.WorkflowExecution, expected enumspb.WorkflowExecutionStatus) error {
	resp, err := api.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: exec})
	info := resp.GetWorkflowExecutionInfo()
	if err != nil || info.GetStatus() != expected || !proto.Equal(info.GetExecution(), exec) ||
		info.GetCloseTime() == nil || info.GetExecutionTime() == nil {
		return fmt.Errorf("%s describe delayed close: %v %v", impl, info, err)
	}
	want := info.CloseTime.AsTime().Sub(info.ExecutionTime.AsTime())
	if want >= 0 || !proto.Equal(info.ExecutionDuration, durationpb.New(want)) {
		return fmt.Errorf("%s Describe duration %v, want %s", impl, info.ExecutionDuration, want)
	}
	check := func(rows []*workflowpb.WorkflowExecutionInfo, err error) error {
		if err != nil || len(rows) != 1 || !proto.Equal(rows[0].Execution, exec) || rows[0].Status != info.Status ||
			!proto.Equal(rows[0].ExecutionDuration, info.ExecutionDuration) {
			return fmt.Errorf("%s list delayed close: %v %v, want %s", impl, rows, err, want)
		}
		return nil
	}
	if err := retryStandalone(ctx, func() error {
		list, err := api.ListWorkflowExecutions(ctx, &wf.ListWorkflowExecutionsRequest{
			Namespace: ns, Query: "WorkflowId = '" + exec.WorkflowId + "' AND ExecutionDuration < 0", PageSize: 5,
		})
		return check(list.GetExecutions(), err)
	}); err != nil {
		return err
	}
	closed, err := api.ListClosedWorkflowExecutions(ctx, &wf.ListClosedWorkflowExecutionsRequest{
		Namespace: ns, MaximumPageSize: 5,
		Filters: &wf.ListClosedWorkflowExecutionsRequest_ExecutionFilter{ExecutionFilter: &filterpb.WorkflowExecutionFilter{WorkflowId: exec.WorkflowId}},
	})
	if err := check(closed.GetExecutions(), err); err != nil {
		return err
	}
	fmt.Printf("Signed workflow frontend=%s run=%s describe=list=closed=%s\n", impl, exec.RunId, want)
	return nil
}
