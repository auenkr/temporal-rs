package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"
)

// Both listeners disable client retries. The overlay turns one successful
// History response into Unavailable inside the Frontend retry boundary.
func checkUpdateRetryIDs(ctx context.Context, c client.Client, first, other wf.WorkflowServiceClient, req *wf.ExecuteMultiOperationRequest, impl string) error {
	start := req.Operations[0].GetStartWorkflow()
	start.WorkflowType.Name = "ValidationCounter"
	start.RequestId = ""
	start.WorkflowIdConflictPolicy = enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
	update := req.Operations[1].GetUpdateWorkflow()
	update.WaitPolicy.LifecycleStage = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
	update.Request.Input.Name = "add"
	codec := converter.GetDefaultDataConverter()
	args, err := codec.ToPayloads(1)
	if err != nil {
		return err
	}
	update.Request.Input.Args = args
	path := filepath.Join(os.Getenv("RUNNER_TEMP"), "update-attempts")
	defer os.Remove(path)
	ids := make(map[string]int64)
	var createID string
	var mismatch bool
	for i := 0; i < 3; i++ {
		update.Request.Meta.UpdateId = ""
		if i == 2 {
			update.Request.Meta.UpdateId = uuid.NewString()
		}
		if err := os.WriteFile(path, nil, 0600); err != nil {
			return err
		}
		var got *wf.UpdateWorkflowExecutionResponse
		if i == 0 {
			reply, err := first.ExecuteMultiOperation(ctx, req)
			if err != nil || len(reply.GetResponses()) != 2 || reply.Responses[0].GetStartWorkflow().GetStarted() {
				return fmt.Errorf("retried multi-operation: %v %v", reply, err)
			}
			got = reply.Responses[1].GetUpdateWorkflow()
			update.WorkflowExecution.RunId = reply.Responses[0].GetStartWorkflow().GetRunId()
		} else {
			got, err = first.UpdateWorkflowExecution(ctx, update)
			if err != nil {
				return err
			}
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err := os.Remove(path); err != nil {
			return err
		}
		fields := strings.Fields(string(data))
		if len(fields) != 4 || uuid.Validate(fields[1]) != nil || got.GetUpdateRef().GetUpdateId() != fields[3] ||
			!proto.Equal(got.GetUpdateRef().GetWorkflowExecution(), update.WorkflowExecution) || got.GetStage() != update.WaitPolicy.LifecycleStage {
			return fmt.Errorf("expected two successful attempts: %q %v", data, got)
		}
		if i == 0 {
			createID = fields[0]
			if uuid.Validate(createID) != nil || createID == fields[1] {
				return fmt.Errorf("invalid generated IDs: %q", data)
			}
		}
		var total int
		if err := codec.FromPayloads(got.GetOutcome().GetSuccess(), &total); err != nil {
			return err
		}
		stable := fields[0] == fields[2] && fields[1] == fields[3]
		fmt.Printf("Update attempts frontend=%s case=%d stable=%t total=%d ids=%q\n", impl, i, stable, total, data)
		if !stable || total != i+1 || (i == 2 && fields[1] != update.Request.Meta.UpdateId) {
			mismatch = true
		}
		ids[fields[1]] = 0
		update.Request.Meta.UpdateId = fields[3]
		replay, err := other.UpdateWorkflowExecution(ctx, update)
		if err != nil || !proto.Equal(got, replay) {
			return fmt.Errorf("opposite replay: %v %v %v", got, replay, err)
		}
	}
	run := update.WorkflowExecution
	if err := c.SignalWorkflow(ctx, run.WorkflowId, run.RunId, "finish", true); err != nil {
		return err
	}
	var count int
	if err := c.GetWorkflow(ctx, run.WorkflowId, run.RunId).Get(ctx, &count); err != nil {
		return err
	}
	h, err := fullLocalHistory(ctx, other, req.Namespace, run)
	if err != nil {
		return err
	}
	accepted, completed := 0, 0
	for _, event := range h.Events {
		if a := event.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil {
			accepted++
			prev, ok := ids[a.ProtocolInstanceId]
			if !ok || prev != 0 {
				mismatch = true
			}
			ids[a.ProtocolInstanceId] = event.EventId
		}
		if d := event.GetWorkflowExecutionUpdateCompletedEventAttributes(); d != nil {
			completed++
			if d.AcceptedEventId == 0 || ids[d.GetMeta().GetUpdateId()] != d.AcceptedEventId {
				mismatch = true
			}
			delete(ids, d.GetMeta().GetUpdateId())
		}
	}
	if mismatch || count != 3 || accepted != 3 || completed != 3 || len(ids) != 0 {
		return fmt.Errorf("frontend=%s result=%d accepted=%d completed=%d mismatch=%t", impl, count, accepted, completed, mismatch)
	}
	if err := checkCompletedWorkflowRows(ctx, other, req.Namespace, run.WorkflowId, createID, run.RunId, len(h.Events)); err != nil {
		return err
	}
	fmt.Printf("Update retry frontend=%s losses=3 accepted=3 completed=3 result=3\n", impl)
	return nil
}
