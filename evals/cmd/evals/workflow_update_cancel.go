package main

import (
	"context"
	"fmt"
	"os"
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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type admissionLoss struct {
	history bool
	crash   func(string) error
	restart func(string) error
}

// With process loss enabled, stop after the pre-acceptance barrier.
// The worker starts after the first cancellation and stays up for the second.
func cancelUpdateStart(ctx context.Context, c client.Client, first, second wf.WorkflowServiceClient, template *wf.ExecuteMultiOperationRequest, impl string, startWorker func() error, loss *admissionLoss) error {
	for _, accepted := range []bool{false, true} {
		req := proto.CloneOf(template)
		start := req.Operations[0].GetStartWorkflow()
		update := req.Operations[1].GetUpdateWorkflow()
		start.WorkflowId, start.RequestId = uuid.NewString(), uuid.NewString()
		update.WorkflowExecution.WorkflowId = start.WorkflowId
		update.Request.Meta.UpdateId = uuid.NewString()
		update.WaitPolicy.LifecycleStage = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
		if os.Getenv("EVALS_BEFORE_ADMISSION") == "true" {
			if loss == nil || !loss.history {
				return fmt.Errorf("pre-admission fault requires the isolated History loss fixture")
			}
			if err := failBeforeAdmission(ctx, first, second, req, impl, loss); err != nil {
				return err
			}
			if err := cancelUpdateAt(ctx, c, second, first, req, false, startWorker, impl, nil); err != nil {
				return err
			}
			return verifyRecoveredWaits(update.Request.Meta.UpdateId, impl)
		}
		if err := cancelUpdateAt(ctx, c, first, second, req, accepted, startWorker, impl, loss); err != nil {
			return fmt.Errorf("cancel frontend=%s accepted=%t: %w", impl, accepted, err)
		}
		if loss != nil {
			if loss.history {
				fmt.Printf("History loss frontend=%s retry_waiters=0 outcomes=1,2 replay=true\n", impl)
				return nil
			}
			fmt.Printf("Admitted loss frontend=%s unavailable=1 pending=0 outcomes=1,2 replay=true\n", impl)
			return nil
		}
		if os.Getenv("EVALS_MULTI_WAITS") == "true" {
			fmt.Printf("Multi wait frontend=%s accepted=%t canceled=1 pending=0 outcomes=1,2\n", impl, accepted)
			continue
		}
		fmt.Printf("Update cancellation frontend=%s accepted=%t error=Canceled runs=1 outcome=1 corrected=true replay=true\n", impl, accepted)
	}
	return nil
}

func cancelUpdateAt(ctx context.Context, c client.Client, first, second wf.WorkflowServiceClient, req *wf.ExecuteMultiOperationRequest, accepted bool, startWorker func() error, impl string, loss *admissionLoss) error {
	timeout := 35 * time.Second
	if loss != nil {
		timeout = 85 * time.Second
		if loss.history {
			timeout = 140 * time.Second
		}
	}
	ctx, stop := context.WithTimeout(ctx, timeout)
	defer stop()
	start := req.Operations[0].GetStartWorkflow()
	update := req.Operations[1].GetUpdateWorkflow()
	id := update.Request.Meta.UpdateId
	historyLoss := loss != nil && loss.history
	callParent := ctx
	if historyLoss {
		var expire context.CancelFunc
		callParent, expire = context.WithTimeout(ctx, 12*time.Second)
		defer expire()
	}
	call, cancel := context.WithCancel(callParent)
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
	probe := os.Getenv("EVALS_MULTI_WAITS") == "true"
	paired := os.Getenv("EVALS_PAIRED_RETRY") == "true"
	survivor := make(chan reply, 1)
	if paired && (!probe || loss != nil || os.Getenv("EVALS_BEFORE_ADMISSION") != "true") {
		return fmt.Errorf("paired retries require the post-replacement wait fixture")
	}
	if probe {
		if err := observeUpdateWait(ctx, id, 1, false); err != nil {
			return err
		}
	}
	if paired {
		go func() {
			resp, err := second.ExecuteMultiOperation(ctx, proto.CloneOf(req))
			survivor <- reply{resp, err}
		}()
		if err := observePendingWaits(ctx, id, 2, 0, 0); err != nil {
			return err
		}
	}
	if historyLoss {
		got, err := first.PollWorkflowExecutionUpdate(ctx, poll)
		if err != nil || !proto.Equal(observed, got) {
			return fmt.Errorf("initiator admission: %v %v", got, err)
		}
	}
	wantCode := codes.Canceled
	if loss != nil {
		if err := loss.crash(impl); err != nil {
			return err
		}
		wantCode = codes.Unavailable
	} else {
		cancel()
	}
	lost := <-done
	if historyLoss {
		fmt.Printf("History interruption frontend=%s status=%v\n", impl, lost.err)
		if status.Code(lost.err) == codes.DeadlineExceeded {
			wantCode = codes.DeadlineExceeded
		}
	}
	if lost.resp != nil || status.Code(lost.err) != wantCode {
		return fmt.Errorf("expected %s RPC: %v %v", wantCode, lost.resp, lost.err)
	}
	if probe && !historyLoss {
		entries := 1
		if paired {
			entries++
		}
		if err := observePendingWaits(ctx, id, entries, 1, 0); err != nil {
			return err
		}
	}
	if loss != nil && !historyLoss {
		survived, err := second.PollWorkflowExecutionUpdate(ctx, poll)
		if err != nil || !proto.Equal(observed, survived) {
			return fmt.Errorf("survivor lost admission: %v %v", survived, err)
		}
		if err := loss.restart(impl); err != nil {
			return err
		}
	}
	if historyLoss {
		// SIGKILL cannot emit a drop callback. One entry belongs to the
		// reaped History process. Check the new process independently.
		if err := loss.restart(impl); err != nil {
			return err
		}
		for _, api := range []wf.WorkflowServiceClient{first, second} {
			found, err := api.PollWorkflowExecutionUpdate(ctx, poll)
			if status.Code(err) != codes.NotFound || found != nil {
				return fmt.Errorf("expected lost volatile admission: %v %v", found, err)
			}
		}
		retryCtx, stopRetry := context.WithCancel(ctx)
		defer stopRetry()
		go func() {
			resp, err := second.ExecuteMultiOperation(retryCtx, proto.CloneOf(req))
			done <- reply{resp, err}
		}()
		if err := observeUpdateWaitAfterLoss(ctx, id, 1, false, 1); err != nil {
			return err
		}
		readmitted, err := first.PollWorkflowExecutionUpdate(ctx, poll)
		if err != nil || !proto.Equal(observed, readmitted) {
			return fmt.Errorf("retry did not restore original admission: %v %v", readmitted, err)
		}
		stopRetry()
		retried := <-done
		if retried.resp != nil || status.Code(retried.err) != codes.Canceled {
			return fmt.Errorf("cancel readmitted wait: %v %v", retried.resp, retried.err)
		}
		if err := observeUpdateWaitAfterLoss(ctx, id, 1, true, 1); err != nil {
			return err
		}
	}
	again, err := first.PollWorkflowExecutionUpdate(ctx, poll, grpc.WaitForReady(true))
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
	if paired {
		if err := observePendingWaits(ctx, id, 2, 1, 0); err != nil {
			return err
		}
		select {
		case early := <-survivor:
			return fmt.Errorf("survivor returned before release: %v %v", early.resp, early.err)
		default:
		}
	}
	if err := c.SignalWorkflow(ctx, run.WorkflowId, run.RunId, "release", true); err != nil {
		return err
	}
	var outcome *updatepb.Outcome
	var laterID string
	var laterOutcome *updatepb.Outcome
	wantCount := 1
	for i, api := range []wf.WorkflowServiceClient{second, first} {
		if i == 1 {
			if probe && os.Getenv("EVALS_BEFORE_ADMISSION") != "true" {
				later := proto.CloneOf(update)
				laterID = uuid.NewString()
				later.Request.Meta.UpdateId = laterID
				later.WorkflowExecution = proto.CloneOf(run)
				later.WaitPolicy.LifecycleStage = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED
				attached, err := first.UpdateWorkflowExecution(ctx, later)
				if err != nil || attached.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED {
					return fmt.Errorf("later acceptance: %v %v", attached, err)
				}
				if err := c.SignalWorkflow(ctx, run.WorkflowId, run.RunId, "release", true); err != nil {
					return err
				}
				later.WaitPolicy.LifecycleStage = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
				completed, err := second.UpdateWorkflowExecution(ctx, later)
				var value int
				if err != nil || completed.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED ||
					completed.GetUpdateRef().GetUpdateId() != laterID || !proto.Equal(completed.GetUpdateRef().GetWorkflowExecution(), run) ||
					converter.GetDefaultDataConverter().FromPayloads(completed.GetOutcome().GetSuccess(), &value) != nil || value != 2 {
					return fmt.Errorf("later completion: %v %v", completed, err)
				}
				laterOutcome = completed.Outcome
				wantCount = 2
			}
			if err := c.SignalWorkflow(ctx, run.WorkflowId, run.RunId, "finish", true); err != nil {
				return err
			}
			var count int
			if err := c.GetWorkflow(ctx, run.WorkflowId, run.RunId).Get(ctx, &count); err != nil || count != wantCount {
				return fmt.Errorf("handler count=%d: %v", count, err)
			}
		}
		var resp *wf.ExecuteMultiOperationResponse
		if paired && i == 0 {
			select {
			case result := <-survivor:
				resp, err = result.resp, result.err
			case <-ctx.Done():
				return fmt.Errorf("stranded surviving retry: %w", ctx.Err())
			}
		} else {
			resp, err = api.ExecuteMultiOperation(ctx, req)
		}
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
	remaining := map[string]*updatepb.Outcome{id: outcome}
	if laterID != "" {
		remaining[laterID] = laterOutcome
	}
	acceptedIDs := make(map[string]int64)
	for _, event := range h.Events {
		if a := event.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil {
			key := a.ProtocolInstanceId
			if remaining[key] == nil || acceptedIDs[key] != 0 || (key == id && acceptance != 0 && acceptance != event.EventId) {
				return fmt.Errorf("unexpected acceptance: %v", event)
			}
			acceptedIDs[key] = event.EventId
		}
		if d := event.GetWorkflowExecutionUpdateCompletedEventAttributes(); d != nil {
			key := d.GetMeta().GetUpdateId()
			if acceptedIDs[key] == 0 || d.AcceptedEventId != acceptedIDs[key] || remaining[key] == nil || !proto.Equal(d.Outcome, remaining[key]) {
				return fmt.Errorf("unexpected completion: %v", event)
			}
			delete(remaining, key)
		}
	}
	if len(remaining) != 0 || len(acceptedIDs) != wantCount {
		return fmt.Errorf("accepted=%v unfinished=%v", acceptedIDs, remaining)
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
