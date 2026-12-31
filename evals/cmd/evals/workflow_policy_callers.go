package main

import (
	"context"
	"fmt"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	details "go.temporal.io/api/errordetails/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func policyCallers(ctx context.Context, api wf.WorkflowServiceClient, ns, impl string) error {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	if err := signalPolicies(ctx, api, ns); err != nil {
		return fmt.Errorf("%s SignalWithStart policies: %w", impl, err)
	}
	fmt.Printf("Signal policies verified frontend=%s signals=2 running+closed replay reuse=78\n", impl)
	if err := multiPolicies(ctx, api, ns); err != nil {
		return fmt.Errorf("%s Update-with-Start policies: %w", impl, err)
	}
	fmt.Printf("Multi policies verified frontend=%s updates=2 running+closed replay conflict=77 reuse=78\n", impl)
	return nil
}

func signalPolicies(ctx context.Context, api wf.WorkflowServiceClient, ns string) error {
	id := uuid.NewString()
	req := &wf.SignalWithStartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: id, RequestId: uuid.NewString(), SignalName: "probe",
		WorkflowType:             &commonpb.WorkflowType{Name: "PolicySignal"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: id},
		WorkflowStartDelay:       durationpb.New(5 * time.Minute),
		WorkflowExecutionTimeout: durationpb.New(10 * time.Minute),
		WorkflowIdConflictPolicy: 77,
		WorkflowIdReusePolicy:    78,
	}
	ids := []string{req.RequestId, uuid.NewString()}
	var run string
	var replies []*wf.SignalWithStartWorkflowExecutionResponse
	for i, rid := range ids {
		req.RequestId = rid
		resp, err := api.SignalWithStartWorkflowExecution(ctx, req)
		if i == 0 {
			run = resp.GetRunId()
		}
		if err != nil || run == "" || resp.GetRunId() != run || resp.GetFirstExecutionRunId() != run ||
			resp.GetStarted() != (i == 0) || resp.GetSignalLink().GetWorkflowEvent().GetRequestIdRef().GetRequestId() != rid {
			return fmt.Errorf("signal %d: %v %v", i, resp, err)
		}
		replies = append(replies, resp)
	}
	for _, closed := range []bool{false, true} {
		if closed {
			_, err := api.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{
				Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: run},
			})
			if err != nil {
				return err
			}
		}
		for i, rid := range ids {
			req.RequestId = rid
			got, err := api.SignalWithStartWorkflowExecution(ctx, req)
			if err != nil || !proto.Equal(got, replies[i]) {
				return fmt.Errorf("replay %d closed=%t: %v %v", i, closed, got, err)
			}
		}
	}
	req.RequestId = uuid.NewString()
	_, err := api.SignalWithStartWorkflowExecution(ctx, req)
	if status.Code(err) != codes.Internal || status.Convert(err).Message() != "Failed to process start workflow id reuse policy: 78." {
		return fmt.Errorf("closed signal: %v", err)
	}
	h, err := fullLocalHistory(ctx, api, ns, &commonpb.WorkflowExecution{WorkflowId: id})
	if err != nil {
		return err
	}
	var signals []string
	for _, event := range h.Events {
		if a := event.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
			signals = append(signals, a.RequestId)
		}
	}
	if len(signals) != 2 || signals[0] != ids[0] || signals[1] != ids[1] ||
		h.Events[0].GetWorkflowExecutionStartedEventAttributes().GetFirstExecutionRunId() != run ||
		h.Events[len(h.Events)-1].GetWorkflowExecutionTerminatedEventAttributes() == nil {
		return fmt.Errorf("signal side effects: %v", h)
	}
	return nil
}

func policyCounter(ctx workflow.Context) error {
	count := 0
	if err := workflow.SetUpdateHandler(ctx, "increment", func(workflow.Context) (int, error) {
		count++
		return count, nil
	}); err != nil {
		return err
	}
	return workflow.Await(ctx, func() bool { return false })
}

func multiPolicies(ctx context.Context, api wf.WorkflowServiceClient, ns string) error {
	id := uuid.NewString()
	c, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	if err != nil {
		return err
	}
	defer c.Close()
	w := worker.New(c, id, worker.Options{DisableRegistrationAliasing: true})
	w.RegisterWorkflowWithOptions(policyCounter, workflow.RegisterOptions{Name: "PolicyCounter"})
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	start := &wf.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: id, RequestId: uuid.NewString(),
		WorkflowType:             &commonpb.WorkflowType{Name: "PolicyCounter"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: id},
		WorkflowIdConflictPolicy: 77,
		WorkflowIdReusePolicy:    78,
	}
	update := &wf.UpdateWorkflowExecutionRequest{
		Namespace:         ns,
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id},
		Request:           &updatepb.Request{Meta: &updatepb.Meta{}, Input: &updatepb.Input{Name: "increment"}},
	}
	req := &wf.ExecuteMultiOperationRequest{Namespace: ns, Operations: []*wf.ExecuteMultiOperationRequest_Operation{
		{Operation: &wf.ExecuteMultiOperationRequest_Operation_StartWorkflow{StartWorkflow: start}},
		{Operation: &wf.ExecuteMultiOperationRequest_Operation_UpdateWorkflow{UpdateWorkflow: update}},
	}}
	var run string
	apply := func(uid string, want int, created bool, state enumspb.WorkflowExecutionStatus) error {
		update.Request.Meta.UpdateId = uid
		resp, err := api.ExecuteMultiOperation(ctx, req)
		if err != nil || len(resp.GetResponses()) != 2 {
			return fmt.Errorf("update %s: %v %v", uid, resp, err)
		}
		s := resp.Responses[0].GetStartWorkflow()
		u := resp.Responses[1].GetUpdateWorkflow()
		if created {
			run = s.GetRunId()
		}
		var n int
		if run == "" || s.GetRunId() != run || s.GetStarted() != created || s.GetStatus() != state ||
			u.GetUpdateRef().GetWorkflowExecution().GetRunId() != run || u.GetUpdateRef().GetUpdateId() != uid ||
			u.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED ||
			converter.GetDefaultDataConverter().FromPayloads(u.GetOutcome().GetSuccess(), &n) != nil || n != want {
			return fmt.Errorf("update %s want count=%d started=%t status=%v: %v", uid, want, created, state, resp)
		}
		return nil
	}
	reject := func(policy string) error {
		start.RequestId = uuid.NewString()
		update.Request.Meta.UpdateId = "rejected"
		_, err := api.ExecuteMultiOperation(ctx, req)
		st := status.Convert(err)
		if status.Code(err) != codes.Internal || len(st.Details()) != 1 {
			return fmt.Errorf("expected start failure %s: %v", policy, err)
		}
		f, ok := st.Details()[0].(*details.MultiOperationExecutionFailure)
		if !ok || len(f.Statuses) != 2 || f.Statuses[0].Code != int32(codes.Internal) ||
			f.Statuses[0].Message != "Failed to process start workflow id "+policy+"." || f.Statuses[1].Code != int32(codes.Aborted) {
			return fmt.Errorf("start failure %s: %v", policy, st.Proto())
		}
		return nil
	}
	const running = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	original := start.RequestId
	if err := apply("one", 1, true, running); err != nil {
		return err
	}
	if err := apply("one", 1, false, running); err != nil {
		return err
	}
	if err := reject("conflict policy: 77"); err != nil {
		return err
	}
	start.RequestId = original
	if err := apply("two", 2, false, running); err != nil {
		return err
	}
	_, err = api.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: run},
	})
	if err != nil {
		return err
	}
	if err := apply("two", 2, false, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED); err != nil {
		return err
	}
	if err := reject("reuse policy: 78"); err != nil {
		return err
	}
	h, err := fullLocalHistory(ctx, api, ns, &commonpb.WorkflowExecution{WorkflowId: id})
	if err != nil {
		return err
	}
	var accepted []string
	completed := 0
	for _, event := range h.Events {
		if a := event.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil {
			accepted = append(accepted, a.ProtocolInstanceId)
		}
		if event.GetWorkflowExecutionUpdateCompletedEventAttributes() != nil {
			completed++
		}
	}
	if len(accepted) != 2 || accepted[0] != "one" || accepted[1] != "two" || completed != 2 ||
		h.Events[0].GetWorkflowExecutionStartedEventAttributes().GetFirstExecutionRunId() != run ||
		h.Events[len(h.Events)-1].GetWorkflowExecutionTerminatedEventAttributes() == nil {
		return fmt.Errorf("update side effects: %v", h)
	}
	return nil
}
