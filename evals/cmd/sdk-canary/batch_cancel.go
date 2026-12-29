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
	prefix := ""
	count := 3
	chain := os.Getenv("CANARY_BATCH_CHAIN") == "true"
	if chain {
		if os.Getenv("CANARY_BATCH_QUERY") != "true" {
			return fmt.Errorf("chain requires scoped query")
		}
		count = 11
	}
	var names []string
	for i := 1; i <= count; i++ {
		names = append(names, fmt.Sprintf("target-%d", i))
	}
	names = append(names, "control")
	if os.Getenv("CANARY_BATCH_QUERY") == "true" {
		prefix = ns + "-"
		names = append(names, "targetX-1")
	}
	for _, name := range names {
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: prefix + name, TaskQueue: "sdk-canary", WorkflowExecutionTimeout: 4 * time.Minute,
		}, BatchTarget)
		if err != nil {
			return err
		}
		runs = append(runs, run)
		ids[name] = run.GetRunID()
		if strings.HasPrefix(name, "target-") {
			targets = append(targets, &common.Execution{BusinessId: run.GetID(), RunId: run.GetRunID(), Type: enum.EXECUTION_TYPE_WORKFLOW})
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
	const identity, reason = "batch-canceler", "scoped cancellation"
	job := prefix + "cancel-job"
	query, filter := "", ""
	if prefix != "" {
		query = fmt.Sprintf("WorkflowId STARTS_WITH '%starget-' AND WorkflowType = 'BatchTarget'", prefix)
		if os.Getenv("CANARY_BATCH_MEMBERSHIP") == "true" {
			var literals []string
			for _, r := range runs[:count] {
				literals = append(literals, "'"+r.GetID()+"'")
			}
			query = "WorkflowId IN (" + strings.Join(literals, ", ") + ")"
		}
		if err := preflightBatch(ctx, c, ns, dir, query, runs, count); err != nil {
			return err
		}
		if err := membershipSnapshot(ctx, c, ns, dir, query, "before"); err != nil {
			return err
		}
		filter = query
		if os.Getenv("CANARY_BATCH_EXPLICIT_SWAP") == "true" {
			query = ""
		} else {
			targets = nil
		}
	}
	svc := c.WorkflowService()
	request := &api.StartBatchOperationRequest{
		Namespace: ns, JobId: job, Reason: reason, TargetExecutions: targets, VisibilityQuery: query,
		Operation: &api.StartBatchOperationRequest_CancellationOperation{
			CancellationOperation: &batch.BatchOperationCancellation{Identity: identity},
		},
	}
	if chain {
		request.MaxOperationsPerSecond = 1
	}
	_, err := svc.StartBatchOperation(ctx, request)
	if err != nil {
		return err
	}
	if chain {
		if err := observeCanceled(ctx, c, ns, dir, filter, count, runs); err != nil {
			return err
		}
	}
	if err := c.GetWorkflow(ctx, job, "").Get(ctx, nil); err != nil {
		return err
	}
	desc, err := svc.DescribeBatchOperation(ctx, &api.DescribeBatchOperationRequest{Namespace: ns, JobId: job})
	if err != nil {
		return err
	}
	var resultErr error
	if desc.JobId != job || desc.State != enum.BATCH_OPERATION_STATE_COMPLETED || desc.OperationType != enum.BATCH_OPERATION_TYPE_CANCEL_WORKFLOW ||
		desc.Identity != identity || desc.Reason != reason || desc.Query != query || desc.CompleteOperationCount != int64(count) || desc.FailureOperationCount != 0 || len(desc.Executions) != len(targets) {
		resultErr = fmt.Errorf("unexpected batch result %v", desc)
		if os.Getenv("CANARY_BATCH_SWAP") != "true" {
			return resultErr
		}
	}
	for i, target := range targets {
		if i >= len(desc.Executions) || !proto.Equal(target, desc.Executions[i]) {
			return fmt.Errorf("wrong batch target %d", i)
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
	ids["cancel-job"] = jobInfo.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	for _, r := range runs[:count] {
		if err := r.Get(ctx, nil); !temporal.IsCanceledError(err) {
			return fmt.Errorf("expected canceled %s: %v", r.GetID(), err)
		}
	}
	for i, r := range runs[count:] {
		if err := waiting(r); err != nil {
			return err
		}
		control, err := c.DescribeWorkflowExecution(ctx, r.GetID(), r.GetRunID())
		if err != nil || control.GetWorkflowExecutionInfo().GetStatus() != enum.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return fmt.Errorf("control no longer running: %v", err)
		}
		if err := save(names[i+count]+"-open", control); err != nil {
			return err
		}
		if err := c.SignalWorkflow(ctx, r.GetID(), r.GetRunID(), "finish", "untouched"); err != nil {
			return err
		}
		var result string
		if err := r.Get(ctx, &result); err != nil || result != "untouched" {
			return fmt.Errorf("control %q: %v", result, err)
		}
	}
	for name, id := range ids {
		if _, err := collect(ctx, c, dir, prefix+name, id); err != nil {
			return err
		}
	}
	if err := write(dir, "runs.json", ids); err != nil {
		return err
	}
	err = poll(ctx, func() error {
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
		// The namespace cap also applies to the final public visibility read.
		seen := map[string]bool{}
		for len(page.NextPageToken) != 0 {
			token := string(page.NextPageToken)
			if seen[token] || len(seen) >= len(names) {
				return fmt.Errorf("invalid final visibility continuation")
			}
			seen[token] = true
			next, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{
				Namespace: ns, PageSize: 100, NextPageToken: page.NextPageToken,
			})
			if err != nil {
				return err
			}
			page.Executions = append(page.Executions, next.Executions...)
			page.NextPageToken = next.NextPageToken
		}
		if len(page.Executions) != len(names) || len(page.NextPageToken) != 0 {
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
	if err != nil {
		return err
	}
	if err := membershipSnapshot(ctx, c, ns, dir, query, "final"); err != nil {
		return err
	}
	return resultErr
}
