package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	details "go.temporal.io/api/errordetails/v1"
	"go.temporal.io/api/serviceerror"
	updatepb "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Cancel only the waiting RPC. Use separate workflow IDs for each barrier.
// The worker starts after the first cancellation and stays up for the second.
func cancelUpdateStart(ctx context.Context, c client.Client, first, second wf.WorkflowServiceClient, template *wf.ExecuteMultiOperationRequest, impl string, startWorker func() error) error {
	for _, accepted := range []bool{false, true} {
		req := proto.CloneOf(template)
		start := req.Operations[0].GetStartWorkflow()
		update := req.Operations[1].GetUpdateWorkflow()
		start.WorkflowId, start.RequestId = uuid.NewString(), uuid.NewString()
		update.WorkflowExecution.WorkflowId = start.WorkflowId
		update.Request.Meta.UpdateId = uuid.NewString()
		update.WaitPolicy.LifecycleStage = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
		if err := cancelUpdateAt(ctx, c, first, second, req, accepted, startWorker); err != nil {
			return fmt.Errorf("cancel frontend=%s accepted=%t: %w", impl, accepted, err)
		}
		fmt.Printf("Update cancellation frontend=%s accepted=%t error=Canceled runs=1 outcome=1 corrected=true replay=true\n", impl, accepted)
	}
	return nil
}

func cancelUpdateAt(ctx context.Context, c client.Client, first, second wf.WorkflowServiceClient, req *wf.ExecuteMultiOperationRequest, accepted bool, startWorker func() error) error {
	ctx, stop := context.WithTimeout(ctx, 35*time.Second)
	defer stop()
	start := req.Operations[0].GetStartWorkflow()
	update := req.Operations[1].GetUpdateWorkflow()
	id := update.Request.Meta.UpdateId
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	type reply struct {
		resp *wf.ExecuteMultiOperationResponse
		err  error
	}
	done := make(chan reply, 1)
	go func() {
		resp, err := first.ExecuteMultiOperation(call, proto.CloneOf(req))
		done <- reply{resp, err}
	}()
	poll := &wf.PollWorkflowExecutionUpdateRequest{
		Namespace: req.Namespace,
		UpdateRef: &updatepb.UpdateRef{WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: start.WorkflowId}, UpdateId: id},
	}
	want := enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED
	if accepted {
		want = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED
	}
	tick := time.NewTicker(30 * time.Millisecond)
	defer tick.Stop()
	var observed *wf.PollWorkflowExecutionUpdateResponse
	for {
		select {
		case early := <-done:
			return fmt.Errorf("returned before cancellation: %v %v", early.resp, early.err)
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
		got, err := second.PollWorkflowExecutionUpdate(ctx, poll)
		if status.Code(err) == codes.NotFound || (accepted && got.GetStage() == enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED) {
			continue
		}
		if err != nil || got.GetStage() != want || got.GetOutcome() != nil || got.GetUpdateRef().GetUpdateId() != id {
			return fmt.Errorf("poll before cancellation: %v %v", got, err)
		}
		observed = got
		break
	}
	run := observed.UpdateRef.WorkflowExecution
	if run.GetRunId() == "" || run.GetWorkflowId() != start.WorkflowId {
		return fmt.Errorf("unexpected run: %v", run)
	}
	before, err := fullLocalHistory(ctx, second, req.Namespace, run)
	if err != nil {
		return err
	}
	var acceptance int64
	for _, event := range before.Events {
		if a := event.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil {
			if acceptance != 0 || a.ProtocolInstanceId != id {
				return fmt.Errorf("wrong acceptance: %v", event)
			}
			acceptance = event.EventId
		}
		if event.GetWorkflowExecutionUpdateCompletedEventAttributes() != nil {
			return fmt.Errorf("early completion: %v", event)
		}
	}
	if accepted != (acceptance != 0) || (!accepted && len(before.Events) != 2) {
		return fmt.Errorf("unexpected cancellation barrier: %v", before)
	}
	cancel()
	lost := <-done
	if lost.resp != nil || status.Code(lost.err) != codes.Canceled {
		return fmt.Errorf("expected canceled RPC: %v %v", lost.resp, lost.err)
	}
	again, err := first.PollWorkflowExecutionUpdate(ctx, poll)
	if err != nil || !proto.Equal(observed, again) {
		return fmt.Errorf("cancellation changed update: %v %v", again, err)
	}
	bad := proto.CloneOf(req)
	bad.Operations[1].GetUpdateWorkflow().Request.Input.Name = ""
	_, err = second.ExecuteMultiOperation(ctx, bad)
	st := status.Convert(err)
	if status.Code(err) != codes.InvalidArgument || len(st.Details()) != 1 {
		return fmt.Errorf("invalid retry: %v", err)
	}
	f, ok := st.Details()[0].(*details.MultiOperationExecutionFailure)
	if !ok || len(f.Statuses) != 2 || f.Statuses[0].Code != int32(codes.Aborted) || f.Statuses[1].Code != int32(codes.InvalidArgument) {
		return fmt.Errorf("invalid retry operations: %v", st.Proto())
	}
	after, err := fullLocalHistory(ctx, first, req.Namespace, run)
	if err != nil || !proto.Equal(before, after) {
		return fmt.Errorf("cancellation or malformed retry changed history: %v %v", after, err)
	}
	if !accepted {
		if err := startWorker(); err != nil {
			return err
		}
	}
	fixed := proto.CloneOf(req)
	fixed.Operations[1].GetUpdateWorkflow().WaitPolicy.LifecycleStage = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED
	retry, err := second.ExecuteMultiOperation(ctx, fixed)
	if err != nil || len(retry.GetResponses()) != 2 {
		return fmt.Errorf("corrected retry: %v %v", retry, err)
	}
	s := retry.Responses[0].GetStartWorkflow()
	u := retry.Responses[1].GetUpdateWorkflow()
	if s.GetStarted() || s.GetRunId() != run.RunId || u.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED ||
		!proto.Equal(u.GetUpdateRef(), observed.UpdateRef) || u.GetOutcome() != nil {
		return fmt.Errorf("corrected retry did not attach: %v", retry)
	}
	if err := c.SignalWorkflow(ctx, run.WorkflowId, run.RunId, "release", true); err != nil {
		return err
	}
	var outcome *updatepb.Outcome
	for i, api := range []wf.WorkflowServiceClient{second, first} {
		if i == 1 {
			if err := c.SignalWorkflow(ctx, run.WorkflowId, run.RunId, "finish", true); err != nil {
				return err
			}
			var count int
			if err := c.GetWorkflow(ctx, run.WorkflowId, run.RunId).Get(ctx, &count); err != nil || count != 1 {
				return fmt.Errorf("handler count=%d: %v", count, err)
			}
		}
		resp, err := api.ExecuteMultiOperation(ctx, req)
		if err != nil || len(resp.GetResponses()) != 2 {
			return fmt.Errorf("replay: %v %v", resp, err)
		}
		a := resp.Responses[0].GetStartWorkflow()
		b := resp.Responses[1].GetUpdateWorkflow()
		var value int
		if a.GetStarted() || a.GetRunId() != run.RunId || !proto.Equal(b.GetUpdateRef(), observed.UpdateRef) ||
			b.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED ||
			converter.GetDefaultDataConverter().FromPayloads(b.GetOutcome().GetSuccess(), &value) != nil || value != 1 ||
			(outcome != nil && !proto.Equal(outcome, b.Outcome)) {
			return fmt.Errorf("replay outcome: %v", resp)
		}
		outcome = b.Outcome
	}
	h, err := fullLocalHistory(ctx, second, req.Namespace, run)
	if err != nil {
		return err
	}
	accepts, completions := 0, 0
	for _, event := range h.Events {
		if a := event.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil {
			accepts++
			if a.ProtocolInstanceId != id || (acceptance != 0 && acceptance != event.EventId) {
				return fmt.Errorf("acceptance changed: %v", event)
			}
			acceptance = event.EventId
		}
		if d := event.GetWorkflowExecutionUpdateCompletedEventAttributes(); d != nil {
			completions++
			if d.AcceptedEventId != acceptance || d.GetMeta().GetUpdateId() != id || !proto.Equal(d.Outcome, outcome) {
				return fmt.Errorf("completion changed: %v", event)
			}
		}
	}
	if accepts != 1 || completions != 1 {
		return fmt.Errorf("accepts=%d completions=%d", accepts, completions)
	}
	if err := checkCompletedWorkflowRows(ctx, second, req.Namespace, run.WorkflowId, start.RequestId, run.RunId, len(h.Events)); err != nil {
		return err
	}
	for _, missing := range []string{"missing", "missing-\"probe\"\\\n\x07", "missing-雪"} {
		poll.UpdateRef.UpdateId = missing
		want := serviceerror.ToStatus(serviceerror.NewNotFoundf("update %q not found", missing)).Proto()
		for i, api := range []wf.WorkflowServiceClient{first, second} {
			resp, err := api.PollWorkflowExecutionUpdate(ctx, poll)
			if resp != nil || err == nil || !proto.Equal(status.Convert(err).Proto(), want) {
				return fmt.Errorf("missing update %q listener=%d got %v %v want %v", missing, i, resp, err, want)
			}
		}
	}
	fmt.Printf("Missing update statuses accepted=%t exact=6\n", accepted)
	return nil
}
