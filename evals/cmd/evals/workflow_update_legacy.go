package main

import (
	"context"
	"fmt"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

// Request ACCEPTED with no poller. A soft server timeout exposes ADMITTED
// without bypassing the Frontend guard against requesting ADMITTED directly.
func beforeUpdateAcceptance(ctx context.Context, first, second wf.WorkflowServiceClient, original, plain *wf.UpdateWorkflowExecutionRequest, replace func(context.Context) error) error {
	before, err := fullLocalHistory(ctx, first, original.Namespace, original.WorkflowExecution)
	if err != nil || len(before.GetEvents()) != 2 || before.Events[1].GetWorkflowTaskScheduledEventAttributes() == nil {
		return fmt.Errorf("expected unpolled initial task: %v %v", before, err)
	}
	for pass, api := range []wf.WorkflowServiceClient{first, second} {
		if pass == 1 {
			if err := replace(ctx); err != nil {
				return err
			}
		}
		for _, req := range []*wf.UpdateWorkflowExecutionRequest{original, plain} {
			resp, err := api.UpdateWorkflowExecution(ctx, req)
			if err != nil || resp.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED ||
				resp.GetLink() != nil || resp.GetOutcome() != nil || resp.GetUpdateRef().GetUpdateId() != req.Request.Meta.UpdateId ||
				!proto.Equal(resp.GetUpdateRef().GetWorkflowExecution(), original.WorkflowExecution) {
				return fmt.Errorf("pre-acceptance pass=%d callbacks=%d: %v %v", pass, len(req.Request.CompletionCallbacks), resp, err)
			}
		}
		after, err := fullLocalHistory(ctx, api, original.Namespace, original.WorkflowExecution)
		if err != nil || !proto.Equal(before, after) {
			return fmt.Errorf("admission changed workflow history: %v %v", after, err)
		}
		fmt.Printf("Pre-acceptance pass=%d admitted=2 links=0 outcomes=0 history=2 run=%s\n", pass, original.WorkflowExecution.RunId)
	}
	return nil
}

// Inspect the actual persistence source for response links. Identical wire
// links alone cannot distinguish CHASM references from legacy request IDs.
func verifyLegacyLinks(ctx context.Context, run *commonpb.WorkflowExecution, original, attached string, acceptance, options int64) error {
	db, err := workflowEvalDB(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	var blob []byte
	var nodes int
	err = db.QueryRow(ctx, `SELECT e.state, (SELECT count(*) FROM chasm_node_maps n
		WHERE n.namespace_id=e.namespace_id AND n.workflow_id=e.workflow_id AND n.run_id=e.run_id
		AND convert_from(n.chasm_path,'UTF8') LIKE 'Updates%')
		FROM executions e WHERE e.workflow_id=$1 AND e.run_id=uuid_send($2::text::uuid)`, run.WorkflowId, run.RunId).Scan(&blob, &nodes)
	if err != nil {
		return err
	}
	var state persistence.WorkflowExecutionState
	if err := proto.Unmarshal(blob, &state); err != nil {
		return err
	}
	a, b := state.RequestIds[original], state.RequestIds[attached]
	if nodes != 0 || state.RunId != run.RunId || a.GetAttachTime() != nil || b.GetAttachTime() != nil ||
		a.GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED || a.GetEventId() != acceptance ||
		b.GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED || b.GetEventId() != options {
		return fmt.Errorf("legacy request references: nodes=%d original=%v attached=%v", nodes, a, b)
	}
	fmt.Printf("Legacy links verified nodes=0 acceptance=%d options=%d run=%s\n", acceptance, options, run.RunId)
	return nil
}
