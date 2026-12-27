package scenarios

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
)

type pendingUpdate struct {
	run     client.WorkflowRun
	options client.UpdateWorkflowOptions
	handle  client.WorkflowUpdateHandle
}

func acceptBeforeHandoff(ctx context.Context, env *Env) (*pendingUpdate, error) {
	run, err := env.start(ctx, blockedUpdateWorkflow)
	if err != nil {
		return nil, err
	}
	options := client.UpdateWorkflowOptions{
		WorkflowID: run.GetID(), RunID: run.GetRunID(), UpdateID: uuid.NewString(),
		UpdateName: addUpdate, Args: []any{2}, WaitForStage: client.WorkflowUpdateStageAccepted,
	}
	handle, err := env.Client.UpdateWorkflow(ctx, options)
	if err != nil {
		return nil, err
	}
	pending := &pendingUpdate{run: run, options: options, handle: handle}
	return pending, pending.checkAccepted(ctx, env)
}

func (pending *pendingUpdate) checkAccepted(ctx context.Context, env *Env) error {
	options := pending.options
	poll, err := env.Client.WorkflowService().PollWorkflowExecutionUpdate(ctx, &workflowservice.PollWorkflowExecutionUpdateRequest{
		Namespace: env.Namespace,
		UpdateRef: &updatepb.UpdateRef{UpdateId: options.UpdateID, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: options.WorkflowID, RunId: options.RunID}},
	})
	if err != nil {
		return err
	}
	if poll.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED || poll.GetOutcome() != nil || poll.GetUpdateRef().GetUpdateId() != options.UpdateID || poll.GetUpdateRef().GetWorkflowExecution().GetRunId() != options.RunID {
		return fmt.Errorf("expected accepted update without outcome, got %v", poll)
	}
	if err := env.wantEvents(ctx, pending.run, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED, 1); err != nil {
		return err
	}
	return env.wantEvents(ctx, pending.run, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED, 0)
}

func (pending *pendingUpdate) acceptedAfterTakeover(ctx context.Context, env *Env) error {
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := pending.checkAccepted(ctx, env)
		if err == nil {
			return nil
		}
		if !strings.Contains(err.Error(), "dial tcp 127.0.0.1:7234: connect: connection refused") || time.Now().After(deadline) {
			return fmt.Errorf("poll after takeover: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (pending *pendingUpdate) complete(ctx context.Context, env *Env) error {
	if err := pending.acceptedAfterTakeover(ctx, env); err != nil {
		return err
	}
	options := pending.options
	options.Args = []any{99}
	retry, err := env.Client.UpdateWorkflow(ctx, options)
	if err != nil {
		return fmt.Errorf("retry accepted ID: %w", err)
	}
	if err := pending.checkAccepted(ctx, env); err != nil {
		return err
	}
	if err := env.Client.SignalWorkflow(ctx, options.WorkflowID, options.RunID, "release", nil); err != nil {
		return err
	}
	for _, handle := range []client.WorkflowUpdateHandle{pending.handle, retry} {
		var value int
		if err := handle.Get(ctx, &value); err != nil {
			return fmt.Errorf("poll completion: %w", err)
		}
		if err := equal("recovered update result", value, 2); err != nil {
			return err
		}
	}
	if err := env.Client.SignalWorkflow(ctx, options.WorkflowID, options.RunID, finishSignal, nil); err != nil {
		return err
	}
	if err := wantResult(ctx, pending.run, 2); err != nil {
		return err
	}
	for _, kind := range []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED} {
		if err := env.wantEvents(ctx, pending.run, kind, 1); err != nil {
			return err
		}
	}
	return retryCompletedUpdate(ctx, env, pending.run, options.UpdateID)
}
