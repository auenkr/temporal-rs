package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enum "go.temporal.io/api/enums/v1"
	queue "go.temporal.io/api/taskqueue/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Only the producer is simulated. Leave the system workflow untouched and
// submit its validated signal to a separate namespace for the scoped Worker.
func scopedProcessor(ctx context.Context, c client.Client, dir, scope string, ids map[string]string) error {
	const kind = "temporal-sys-parent-close-policy-workflow"
	const tq = "temporal-sys-processor-parent-close-policy"
	const channel = "ParentClosePolicyProcessorChannelName"
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("CANARY_POLICY_CHILDREN") != "11" ||
		!strings.HasPrefix(scope, "evals-processor-") || uuid.Validate(strings.TrimPrefix(scope, "evals-processor-")) != nil {
		return fmt.Errorf("invalid processor fixture")
	}
	ctx, cancel := context.WithTimeout(ctx, 100*time.Second)
	defer cancel()
	source, err := client.DialContext(ctx, client.Options{HostPort: "127.0.0.1:7233", Namespace: "temporal-system"})
	if err != nil {
		return err
	}
	defer source.Close()
	var ex *common.WorkflowExecution
	if err := poll(ctx, func() error {
		page, err := source.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: "temporal-system", Query: "WorkflowType = '" + kind + "'"})
		if err != nil {
			return err
		}
		if len(page.Executions) != 1 || len(page.NextPageToken) != 0 || page.Executions[0].Status != enum.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return fmt.Errorf("expected one queued automatic processor")
		}
		ex = page.Executions[0].Execution
		return nil
	}); err != nil {
		return err
	}
	h, err := collect(ctx, source, dir, ex.WorkflowId, ex.RunId)
	if err != nil {
		return err
	}
	if len(h.Events) != 3 || h.Events[0].GetWorkflowExecutionStartedEventAttributes().GetTaskQueue().GetName() != tq ||
		h.Events[1].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != channel ||
		h.Events[2].EventType != enum.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED {
		return fmt.Errorf("unexpected automatic processor history %v", h)
	}
	input := h.Events[1].GetWorkflowExecutionSignaledEventAttributes().Input
	var batch struct {
		ParentExecution *common.WorkflowExecution
		Executions      []struct {
			Namespace, NamespaceID, WorkflowID, RunID string
			Policy                                    enum.ParentClosePolicy
		}
	}
	desc, err := c.WorkflowService().DescribeNamespace(ctx, &api.DescribeNamespaceRequest{Namespace: os.Args[1]})
	if err != nil {
		return err
	}
	if len(input.GetPayloads()) != 1 || json.Unmarshal(input.Payloads[0].Data, &batch) != nil || len(batch.Executions) != 3 ||
		batch.ParentExecution.GetWorkflowId() != "policy-parent" || batch.ParentExecution.GetRunId() != ids["policy-parent"] {
		return fmt.Errorf("unexpected automatic batch")
	}
	want := map[string]enum.ParentClosePolicy{"policy-default": enum.PARENT_CLOSE_POLICY_TERMINATE, "policy-terminate": enum.PARENT_CLOSE_POLICY_TERMINATE, "policy-cancel": enum.PARENT_CLOSE_POLICY_REQUEST_CANCEL}
	for _, target := range batch.Executions {
		policy, ok := want[target.WorkflowID]
		if !ok || target.Policy != policy || target.Namespace != os.Args[1] || target.NamespaceID != desc.GetNamespaceInfo().GetId() || target.RunID != ids[target.WorkflowID] {
			return fmt.Errorf("unexpected processor target %+v", target)
		}
		delete(want, target.WorkflowID)
	}
	if _, err := c.WorkflowService().RegisterNamespace(ctx, &api.RegisterNamespaceRequest{Namespace: scope, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)}); err != nil {
		return err
	}
	dst, err := client.DialContext(ctx, client.Options{HostPort: "127.0.0.1:7233", Namespace: scope})
	if err != nil {
		return err
	}
	defer dst.Close()
	if err := poll(ctx, func() error {
		_, err := dst.CountWorkflow(ctx, &api.CountWorkflowExecutionsRequest{Namespace: scope})
		return err
	}); err != nil {
		return err
	}
	const id = "scoped-parent-processor"
	reply, err := dst.WorkflowService().SignalWithStartWorkflowExecution(ctx, &api.SignalWithStartWorkflowExecutionRequest{
		Namespace: scope, WorkflowId: id, WorkflowType: &common.WorkflowType{Name: kind}, TaskQueue: &queue.TaskQueue{Name: tq},
		SignalName: channel, SignalInput: input, Input: h.Events[0].GetWorkflowExecutionStartedEventAttributes().Input,
		WorkflowTaskTimeout: durationpb.New(time.Minute), RequestId: uuid.NewString(), Identity: "evals-scoped-producer",
	})
	if err != nil {
		return err
	}
	fmt.Printf("automatic processor pending=%s scoped run=%s namespace=%s\n", ex.RunId, reply.RunId, scope)
	if err := dst.GetWorkflow(ctx, id, reply.RunId).Get(ctx, nil); err != nil {
		return err
	}
	if _, err := collect(ctx, dst, dir, id, reply.RunId); err != nil {
		return err
	}
	return write(dir, "processor.json", []string{ex.RunId, reply.RunId, scope})
}
