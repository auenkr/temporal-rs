package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	updatepb "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
)

func linkCounter(ctx workflow.Context) (int, error) {
	err := workflow.SetUpdateHandlerWithOptions(ctx, "reject", func(workflow.Context) error {
		return errors.New("validator was bypassed")
	}, workflow.UpdateHandlerOptions{Validator: func() error { return errors.New("validator refusal") }})
	if err != nil {
		return 0, err
	}
	return heldCounter(ctx)
}

func checkUpdateLinks(ctx context.Context, c client.Client, first, second wf.WorkflowServiceClient, start *wf.StartWorkflowExecutionRequest, replace func(context.Context) error, impl string, startWorker func() error) error {
	legacy := os.Getenv("EVALS_LEGACY_UPDATE_LINKS") == "true"
	if !legacy {
		if err := startWorker(); err != nil {
			return err
		}
	}
	deliveries := make(chan string, 16)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case deliveries <- r.URL.Path:
		default:
			http.Error(w, "too many deliveries", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	server.Listener.Close()
	var err error
	server.Listener, err = net.Listen("tcp", "127.0.0.1:18988")
	if err != nil {
		return err
	}
	server.Start()
	defer server.Close()
	start.WorkflowType.Name = "LinkCounter"
	created, err := first.StartWorkflowExecution(ctx, start)
	if err != nil {
		return err
	}
	run := &commonpb.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: created.RunId}
	const accepted = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED
	const completed = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
	const initial = enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED
	const later = enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED
	request := func(id, name, route string) *wf.UpdateWorkflowExecutionRequest {
		req := &wf.UpdateWorkflowExecutionRequest{
			Namespace: start.Namespace, WorkflowExecution: run,
			Request:    &updatepb.Request{Meta: &updatepb.Meta{UpdateId: id}, Input: &updatepb.Input{Name: name}, RequestId: uuid.NewString()},
			WaitPolicy: &updatepb.WaitPolicy{LifecycleStage: accepted},
		}
		if route != "" {
			req.Request.CompletionCallbacks = []*commonpb.Callback{{Variant: &commonpb.Callback_Nexus_{
				Nexus: &commonpb.Callback_Nexus{Url: server.URL + "/" + route},
			}}}
		}
		return req
	}
	id := uuid.NewString()
	original := request(id, "increment", "initial")
	attached := request(id, "increment", "later")
	fresh := request(id, "increment", "fresh")
	plain := proto.CloneOf(original)
	plain.Request.CompletionCallbacks = nil
	if legacy {
		if err := beforeUpdateAcceptance(ctx, first, second, original, plain, replace); err != nil {
			return err
		}
		if err := startWorker(); err != nil {
			return err
		}
	}
	rejections := []*wf.UpdateWorkflowExecutionRequest{
		request(uuid.NewString(), "reject", ""), request(uuid.NewString(), "reject", "rejected"),
	}
	reject := func(api wf.WorkflowServiceClient) error {
		for _, req := range rejections {
			resp, err := api.UpdateWorkflowExecution(ctx, req)
			link := resp.GetLink().GetWorkflow()
			if err != nil || resp.GetStage() != completed || resp.GetOutcome().GetFailure().GetMessage() != "validator refusal" ||
				link.GetNamespace() != start.Namespace || link.GetWorkflowId() != run.WorkflowId || link.GetRunId() != run.RunId ||
				link.GetReason() != "Update rejected" || resp.GetLink().GetWorkflowEvent() != nil {
				return fmt.Errorf("rejected update callbacks=%d: %v %v", len(req.Request.CompletionCallbacks), resp, err)
			}
		}
		return nil
	}
	var eventID int64
	var outcome *updatepb.Outcome
	check := func(api wf.WorkflowServiceClient, req *wf.UpdateWorkflowExecutionRequest, kind enumspb.EventType, done bool) error {
		stage := accepted
		if done {
			stage = completed
		}
		req.WaitPolicy.LifecycleStage = stage
		resp, err := api.UpdateWorkflowExecution(ctx, req)
		link := resp.GetLink().GetWorkflowEvent()
		if err != nil || resp.GetStage() != stage || resp.GetUpdateRef().GetUpdateId() != id ||
			link.GetNamespace() != start.Namespace || link.GetWorkflowId() != run.WorkflowId || link.GetRunId() != run.RunId {
			return fmt.Errorf("update link stage=%v kind=%v: %v %v", stage, kind, resp, err)
		}
		if kind == enumspb.EVENT_TYPE_UNSPECIFIED {
			if eventID == 0 || link.GetEventRef().GetEventId() != eventID || link.GetEventRef().GetEventType() != initial || link.GetRequestIdRef() != nil {
				return fmt.Errorf("expected acceptance event %d: %v", eventID, link)
			}
		} else if link.GetRequestIdRef().GetRequestId() != req.Request.RequestId || link.GetRequestIdRef().GetEventType() != kind || link.GetEventRef() != nil {
			return fmt.Errorf("expected request %s kind=%v: %v", req.Request.RequestId, kind, link)
		}
		if done {
			if resp.GetOutcome().GetSuccess() == nil || (outcome != nil && !proto.Equal(outcome, resp.Outcome)) {
				return fmt.Errorf("wrong completed outcome: %v", resp)
			}
			outcome = resp.Outcome
		} else if resp.Outcome != nil {
			return fmt.Errorf("early outcome: %v", resp)
		}
		return nil
	}
	if err := reject(first); err != nil {
		return err
	}
	for pass, api := range []wf.WorkflowServiceClient{first, second} {
		if pass == 1 {
			if err := replace(ctx); err != nil {
				return err
			}
			if err := reject(api); err != nil {
				return err
			}
		}
		if err := check(api, original, initial, false); err != nil {
			return err
		}
		if err := check(api, attached, later, false); err != nil {
			return err
		}
		h, err := fullLocalHistory(ctx, api, start.Namespace, run)
		if err != nil {
			return err
		}
		accepts, attachments := 0, 0
		var attachmentID int64
		for _, event := range h.Events {
			if a := event.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil {
				accepts++
				if a.ProtocolInstanceId != id || a.GetAcceptedRequest().GetRequestId() != original.Request.RequestId || (eventID != 0 && eventID != event.EventId) {
					return fmt.Errorf("unexpected acceptance: %v", event)
				}
				eventID = event.EventId
			}
			for _, a := range event.GetWorkflowExecutionOptionsUpdatedEventAttributes().GetWorkflowUpdateOptions() {
				attachments++
				attachmentID = event.EventId
				if a.GetUpdateId() != id || a.GetAttachedRequestId() != attached.Request.RequestId {
					return fmt.Errorf("unexpected attachment: %v", a)
				}
			}
		}
		if accepts != 1 || attachments != 1 {
			return fmt.Errorf("acceptances=%d attachments=%d", accepts, attachments)
		}
		if legacy {
			if err := verifyLegacyLinks(ctx, run, original.Request.RequestId, attached.Request.RequestId, eventID, attachmentID); err != nil {
				return err
			}
		}
		if err := check(api, plain, enumspb.EVENT_TYPE_UNSPECIFIED, false); err != nil {
			return err
		}
		fmt.Printf("Update links creator=%s pass=%d rejected=workflow initial=accepted attached=options plain=event event=%d\n", impl, pass, eventID)
	}
	if err := c.SignalWorkflow(ctx, run.WorkflowId, run.RunId, "release", true); err != nil {
		return err
	}
	for pass, api := range []wf.WorkflowServiceClient{second, first} {
		if legacy && pass == 1 {
			if err := replace(ctx); err != nil {
				return err
			}
		}
		for _, test := range []struct {
			req  *wf.UpdateWorkflowExecutionRequest
			kind enumspb.EventType
		}{{original, initial}, {attached, later}, {plain, 0}, {fresh, 0}} {
			if err := check(api, test.req, test.kind, true); err != nil {
				return err
			}
		}
	}
	wait := time.NewTimer(25 * time.Second)
	defer wait.Stop()
	seen := map[string]bool{}
	for !legacy && len(seen) < 2 {
		select {
		case route := <-deliveries:
			if seen[route] || (route != "/initial" && route != "/later") {
				return fmt.Errorf("unexpected delivery %s", route)
			}
			seen[route] = true
		case <-wait.C:
			return fmt.Errorf("missing callbacks: %v", seen)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := c.SignalWorkflow(ctx, run.WorkflowId, run.RunId, "finish", true); err != nil {
		return err
	}
	var count int
	if err := c.GetWorkflow(ctx, run.WorkflowId, run.RunId).Get(ctx, &count); err != nil || count != 1 {
		return fmt.Errorf("workflow count=%d: %v", count, err)
	}
	if err := check(first, original, initial, true); err != nil {
		return err
	}
	if err := check(second, attached, later, true); err != nil {
		return err
	}
	if err := check(second, fresh, 0, true); err != nil {
		return err
	}
	if len(deliveries) != 0 {
		return fmt.Errorf("unexpected callback after replay")
	}
	fmt.Printf("Update links verified creator=%s callbacks=%d completed=true closed=true fresh=event\n", impl, len(seen))
	return nil
}
