package main

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	updatepb "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
)

func distinctCounter(ctx workflow.Context) (int, error) {
	count := 0
	if err := workflow.SetUpdateHandler(ctx, "echo", func(_ workflow.Context, token string) (string, error) {
		count++
		return "result-" + token, nil
	}); err != nil {
		return 0, err
	}
	var finish bool
	workflow.GetSignalChannel(ctx, "finish").Receive(ctx, &finish)
	return count, nil
}

// Keep FAIL and one start request ID. Each update must be applied separately
// even though all four starts deduplicate. Delivery order is unspecified.
func distinctUpdateCreation(ctx context.Context, c client.Client, clients []wf.WorkflowServiceClient, addresses []string, template *wf.ExecuteMultiOperationRequest, startWorker func() error) error {
	codec := converter.GetDefaultDataConverter()
	var requests [4]*wf.ExecuteMultiOperationRequest
	want := make(map[string]string)
	start := template.Operations[0].GetStartWorkflow()
	start.WorkflowType.Name = "DistinctCounter"
	for i := range requests {
		req := proto.CloneOf(template)
		u := req.Operations[1].GetUpdateWorkflow()
		token := uuid.NewString()
		args, err := codec.ToPayloads(token)
		if err != nil {
			return err
		}
		u.Request.Meta.UpdateId = uuid.NewString()
		u.Request.Input = &updatepb.Input{Name: "echo", Args: args}
		u.WaitPolicy.LifecycleStage = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
		want[u.Request.Meta.UpdateId] = "result-" + token
		requests[i] = req
	}
	burst, err := updateCreationBurst(ctx, clients, addresses, requests, startWorker)
	if err != nil {
		return err
	}
	run := &commonpb.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: burst.replies[burst.creator].Responses[0].GetStartWorkflow().RunId}
	outcomes := make(map[string]*updatepb.Outcome)
	for i, resp := range burst.replies {
		id := requests[i].Operations[1].GetUpdateWorkflow().Request.Meta.UpdateId
		u := resp.Responses[1].GetUpdateWorkflow()
		var value string
		if u.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED ||
			u.GetUpdateRef().GetUpdateId() != id || !proto.Equal(u.GetUpdateRef().GetWorkflowExecution(), run) ||
			codec.FromPayloads(u.GetOutcome().GetSuccess(), &value) != nil || value != want[id] {
			return fmt.Errorf("caller %d expected %s=%s: %v", i, id, want[id], resp)
		}
		outcomes[id] = u.Outcome
	}
	replay := func(state enumspb.WorkflowExecutionStatus) error {
		for i := len(requests) - 1; i >= 0; i-- {
			// Reverse the order and switch Frontends to catch result reuse.
			resp, err := clients[1-i%2].ExecuteMultiOperation(ctx, requests[i])
			if err != nil || len(resp.GetResponses()) != 2 {
				return fmt.Errorf("replay caller %d: %v %v", i, resp, err)
			}
			s := resp.Responses[0].GetStartWorkflow()
			if s.GetStarted() || s.GetRunId() != run.RunId || s.GetStatus() != state ||
				!proto.Equal(resp.Responses[1], burst.replies[i].Responses[1]) {
				return fmt.Errorf("replay caller %d expected state %v: %v", i, state, resp)
			}
		}
		return nil
	}
	if err := replay(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING); err != nil {
		return err
	}
	if err := c.SignalWorkflow(ctx, run.WorkflowId, run.RunId, "finish", true); err != nil {
		return err
	}
	var count int
	if err := c.GetWorkflow(ctx, run.WorkflowId, run.RunId).Get(ctx, &count); err != nil || count != len(requests) {
		return fmt.Errorf("handler count=%d: %v", count, err)
	}
	if err := replay(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED); err != nil {
		return err
	}
	h, err := fullLocalHistory(ctx, clients[0], template.Namespace, run)
	if err != nil {
		return err
	}
	accepted := make(map[string]int64)
	finished := make(map[string]bool)
	for _, event := range h.Events {
		if a := event.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil {
			id := a.ProtocolInstanceId
			if outcomes[id] == nil || accepted[id] != 0 {
				return fmt.Errorf("unexpected acceptance: %v", event)
			}
			accepted[id] = event.EventId
		}
		if d := event.GetWorkflowExecutionUpdateCompletedEventAttributes(); d != nil {
			id := d.GetMeta().GetUpdateId()
			if accepted[id] == 0 || d.AcceptedEventId != accepted[id] || finished[id] || !proto.Equal(d.Outcome, outcomes[id]) {
				return fmt.Errorf("unexpected completion: %v", event)
			}
			finished[id] = true
		}
	}
	if len(accepted) != len(requests) || len(finished) != len(requests) {
		return fmt.Errorf("accepted=%v finished=%v", accepted, finished)
	}
	if err := mixedSignalReadback(ctx, clients[0], template.Namespace, run, len(h.Events)); err != nil {
		return err
	}
	if err := checkCompletedWorkflowRows(ctx, clients[0], template.Namespace, run.WorkflowId, start.RequestId, run.RunId, len(h.Events)); err != nil {
		return err
	}
	fmt.Printf("Distinct Update-with-Start runs=1 accepted=4 completed=4 isolated=4 running_replays=4 closed_replays=4 run=%s\n", run.RunId)
	return nil
}
