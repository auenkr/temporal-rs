package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	batch "go.temporal.io/api/batch/v1"
	common "go.temporal.io/api/common/v1"
	enum "go.temporal.io/api/enums/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func BatchTarget(ctx workflow.Context) (string, error) {
	if err := workflow.SetQueryHandler(ctx, "state", func() (string, error) { return "waiting", nil }); err != nil {
		return "", err
	}
	var result string
	s := workflow.NewSelector(ctx)
	s.AddReceive(workflow.GetSignalChannel(ctx, "finish"), func(ch workflow.ReceiveChannel, more bool) {
		ch.Receive(ctx, &result)
	})
	s.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) {})
	s.Select(ctx)
	return result, ctx.Err()
}

func batchCancel(ctx context.Context, c client.Client, ns, dir string) error {
	if !strings.HasPrefix(ns, "evals-canary-") || uuid.Validate(strings.TrimPrefix(ns, "evals-canary-")) != nil {
		return fmt.Errorf("requires a dedicated batch namespace")
	}
	w := worker.New(c, "sdk-canary", worker.Options{})
	w.RegisterWorkflow(BatchTarget)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	var runs []client.WorkflowRun
	var targets []*common.Execution
	ids := map[string]string{}
	for _, name := range []string{"target-1", "target-2", "target-3", "control"} {
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: name, TaskQueue: "sdk-canary", WorkflowExecutionTimeout: 4 * time.Minute,
		}, BatchTarget)
		if err != nil {
			return err
		}
		runs = append(runs, run)
		ids[name] = run.GetRunID()
		if name != "control" {
			targets = append(targets, &common.Execution{BusinessId: name, RunId: run.GetRunID(), Type: enum.EXECUTION_TYPE_WORKFLOW})
		}
	}
	waiting := func(r client.WorkflowRun) error {
		value, err := c.QueryWorkflow(ctx, r.GetID(), r.GetRunID(), "state")
		if err != nil {
			return err
		}
		var state string
		if err := value.Get(&state); err != nil || state != "waiting" {
			return fmt.Errorf("unexpected query %q: %v", state, err)
		}
		return nil
	}
	for _, r := range runs {
		if err := poll(ctx, func() error { return waiting(r) }); err != nil {
			return err
		}
	}
	const job, identity, reason = "cancel-job", "batch-canceler", "scoped cancellation"
	svc := c.WorkflowService()
	_, err := svc.StartBatchOperation(ctx, &api.StartBatchOperationRequest{
		Namespace: ns, JobId: job, Reason: reason, TargetExecutions: targets,
		Operation: &api.StartBatchOperationRequest_CancellationOperation{
			CancellationOperation: &batch.BatchOperationCancellation{Identity: identity},
		},
	})
	if err != nil {
		return err
	}
	if err := c.GetWorkflow(ctx, job, "").Get(ctx, nil); err != nil {
		return err
	}
	desc, err := svc.DescribeBatchOperation(ctx, &api.DescribeBatchOperationRequest{Namespace: ns, JobId: job})
	if err != nil {
		return err
	}
	if desc.JobId != job || desc.State != enum.BATCH_OPERATION_STATE_COMPLETED || desc.OperationType != enum.BATCH_OPERATION_TYPE_CANCEL_WORKFLOW ||
		desc.Identity != identity || desc.Reason != reason || desc.Query != "" || desc.CompleteOperationCount != 3 || desc.FailureOperationCount != 0 || len(desc.Executions) != 3 {
		return fmt.Errorf("unexpected batch result %v", desc)
	}
	for i, target := range targets {
		if !proto.Equal(target, desc.Executions[i]) {
			return fmt.Errorf("wrong batch target %d: %v", i, desc.Executions[i])
		}
	}
	save := func(name string, message proto.Message) error {
		b, err := protojson.Marshal(message)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dir, name+".json"), b, 0600)
	}
	if err := save("batch", desc); err != nil {
		return err
	}
	jobInfo, err := c.DescribeWorkflowExecution(ctx, job, "")
	if err != nil {
		return err
	}
	ids[job] = jobInfo.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	for _, r := range runs[:3] {
		if err := r.Get(ctx, nil); !temporal.IsCanceledError(err) {
			return fmt.Errorf("expected canceled %s: %v", r.GetID(), err)
		}
	}
	if err := waiting(runs[3]); err != nil {
		return err
	}
	control, err := c.DescribeWorkflowExecution(ctx, "control", ids["control"])
	if err != nil || control.GetWorkflowExecutionInfo().GetStatus() != enum.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return fmt.Errorf("control no longer running: %v", err)
	}
	if err := save("control-open", control); err != nil {
		return err
	}
	if err := c.SignalWorkflow(ctx, "control", ids["control"], "finish", "untouched"); err != nil {
		return err
	}
	var result string
	if err := runs[3].Get(ctx, &result); err != nil || result != "untouched" {
		return fmt.Errorf("control %q: %v", result, err)
	}
	for name, id := range ids {
		if _, err := collect(ctx, c, dir, name, id); err != nil {
			return err
		}
	}
	if err := write(dir, "runs.json", ids); err != nil {
		return err
	}
	return poll(ctx, func() error {
		list, err := svc.ListBatchOperations(ctx, &api.ListBatchOperationsRequest{Namespace: ns})
		if err != nil {
			return err
		}
		if len(list.OperationInfo) != 1 || list.OperationInfo[0].JobId != job || list.OperationInfo[0].OperationType != desc.OperationType || list.OperationInfo[0].State != desc.State {
			return fmt.Errorf("batch list %v", list)
		}
		page, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: ns, PageSize: 100})
		if err != nil {
			return err
		}
		if len(page.Executions) != 4 || len(page.NextPageToken) != 0 {
			return fmt.Errorf("unexpected public visibility count %d", len(page.Executions))
		}
		for _, row := range page.Executions {
			if row.CloseTime == nil {
				return fmt.Errorf("open visibility row")
			}
		}
		if err := save("list", list); err != nil {
			return err
		}
		return save("visibility", page)
	})
}
