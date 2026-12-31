package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Unknown values should be interpreted only when the current state needs that
// policy. An attached request ID takes precedence even after termination.
func workflowPolicies(ctx context.Context, api wf.WorkflowServiceClient, ns, impl string) error {
	run, err := startDelayedRun(ctx, api, ns, 5*time.Minute)
	if err != nil {
		return err
	}
	req := &wf.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: run.WorkflowId, RequestId: uuid.NewString(),
		WorkflowType:             &commonpb.WorkflowType{Name: "DelayedClose"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: run.WorkflowId},
		WorkflowExecutionTimeout: durationpb.New(10 * time.Minute),
		WorkflowIdConflictPolicy: 77,
		WorkflowIdReusePolicy:    78,
	}
	reject := func(want string) error {
		_, err := api.StartWorkflowExecution(ctx, req)
		if status.Code(err) != codes.Internal || status.Convert(err).Message() != "Failed to process start workflow id "+want+"." {
			return fmt.Errorf("%s expected Internal %s, got %v", impl, want, err)
		}
		return nil
	}
	if err := reject("conflict policy: 77"); err != nil {
		return err
	}
	req.WorkflowIdConflictPolicy = enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
	req.OnConflictOptions = &workflowpb.OnConflictOptions{AttachRequestId: true}
	attached := req.RequestId
	check := func(want enumspb.WorkflowExecutionStatus) error {
		resp, err := api.StartWorkflowExecution(ctx, req)
		link := resp.GetLink().GetWorkflowEvent()
		if err != nil || resp.GetStarted() || resp.GetStatus() != want || resp.GetRunId() != run.RunId ||
			resp.GetFirstExecutionRunId() != run.RunId || link.GetRunId() != run.RunId ||
			link.GetRequestIdRef().GetRequestId() != attached ||
			link.GetRequestIdRef().GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED {
			return fmt.Errorf("%s attached start want %v: %v %v", impl, want, resp, err)
		}
		return nil
	}
	if err := check(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING); err != nil {
		return err
	}
	req.WorkflowIdConflictPolicy = 77
	req.OnConflictOptions = nil
	if err := check(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING); err != nil {
		return err
	}
	if _, err := api.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: run}); err != nil {
		return err
	}
	if err := check(enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED); err != nil {
		return err
	}
	req.RequestId = uuid.NewString()
	if err := reject("reuse policy: 78"); err != nil {
		return err
	}
	h, err := fullLocalHistory(ctx, api, ns, run)
	if err != nil || len(h.GetEvents()) != 3 ||
		h.Events[0].GetWorkflowExecutionStartedEventAttributes() == nil ||
		h.Events[1].GetWorkflowExecutionOptionsUpdatedEventAttributes().GetAttachedRequestId() != attached ||
		h.Events[2].GetWorkflowExecutionTerminatedEventAttributes() == nil {
		return fmt.Errorf("%s policy history: %v %v", impl, h, err)
	}
	fmt.Printf("Workflow policies verified frontend=%s conflict=77 reuse=78 attached=1 replay=running,terminated\n", impl)
	return nil
}
