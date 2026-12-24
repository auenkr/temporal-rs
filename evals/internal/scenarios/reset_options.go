package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func resetPriority(path string, key int32) *workflowpb.PostResetOperation {
	fairness := "original"
 if path != "priority" {
  fairness = "ignored"
 }
 return &workflowpb.PostResetOperation{
		Variant: &workflowpb.PostResetOperation_UpdateWorkflowOptions_{
			UpdateWorkflowOptions: &workflowpb.PostResetOperation_UpdateWorkflowOptions{
				WorkflowExecutionOptions: &workflowpb.WorkflowExecutionOptions{
					Priority: &commonpb.Priority{PriorityKey: key, FairnessKey: fairness},
				},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{path}},
			},
		},
	}
}

// ResetOptions checks the transaction boundary, event order and state after Go takeover.
func ResetOptions(original string) Scenario {
	return Scenario{Name: "reset_options", Once: true, Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		queue := "reset-options-" + uuid.NewString()
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "reset")
		if err != nil {
			return err
		}
		w := resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue}
		first := run.GetRunID()
		if err := w.completeTask(ctx, first, false); err != nil {
			return err
		}
		for _, signal := range []string{"a", "b"} {
			if err := w.signal(ctx, first, signal); err != nil {
				return err
			}
		}
		request := &workflowservice.ResetWorkflowExecutionRequest{
			Namespace: env.Namespace, WorkflowExecution: w.execution(first), Reason: "options",
			RequestId: uuid.NewString(), WorkflowTaskFinishEventId: 4,
			PostResetOperations: []*workflowpb.PostResetOperation{resetPriority("priority", 2), resetPriority("priority.unknown", 3)},
		}
		_, err = env.Client.ResetWorkflowExecution(ctx, request)
		var invalid *serviceerror.InvalidArgument
		if !errors.As(err, &invalid) {
			return fmt.Errorf("invalid post-reset mask returned %v", err)
		}
		before, err := env.Client.DescribeWorkflowExecution(ctx, w.id, "")
		if err != nil {
			return err
		}
		if err := equal("current run after invalid reset", before.GetWorkflowExecutionInfo().GetExecution().GetRunId(), first); err != nil {
			return err
		}
		request.RequestId = uuid.NewString()
		request.PostResetOperations = []*workflowpb.PostResetOperation{
			resetPriority("priority", 2), resetPriority("priority.priority_key", 2), resetPriority("priority.priority_key", 3),
		}
		response, err := env.Client.ResetWorkflowExecution(ctx, request)
		if err != nil {
			return err
		}
		next := response.GetRunId()
		if err := w.wantTerminated(ctx, first); err != nil {
			return err
		}
		updated := enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED
		want := slices.Insert(slices.Clone(resetPrefix), len(resetPrefix)-1, updated, updated)
		if err := w.wantHistory(ctx, next, first, want); err != nil {
			return err
		}
		events, err := w.history(ctx, next)
		if err != nil {
			return err
		}
		for i, key := range []int32{2, 3} {
			attrs := events[6+i].GetWorkflowExecutionOptionsUpdatedEventAttributes()
			if attrs.GetIdentity() != "" || attrs.GetPriority().GetPriorityKey() != key || attrs.GetPriority().GetFairnessKey() != "original" {
				return fmt.Errorf("options update %d: %v", i, attrs)
			}
		}
		if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		if err := w.wantState(ctx, first, next); err != nil {
			return err
		}
		after, err := env.Client.DescribeWorkflowExecution(ctx, w.id, next)
		if err != nil {
			return err
		}
		if err := equal("persisted reset priority", after.GetWorkflowExecutionInfo().GetPriority().GetPriorityKey(), int32(3)); err != nil {
			return err
		}
		if err := w.completeTask(ctx, next, true); err != nil {
			return err
		}
		return env.Cluster.SwapHistory(ctx, original)
	}}
}
