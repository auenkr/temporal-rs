package main

import (
	"context"
	"fmt"
	"os"
	"time"

	enum "go.temporal.io/api/enums/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func ClosePolicyParent(ctx workflow.Context) (map[string]string, error) {
	return closePolicy(ctx, false)
}

func CloseProcessorParent(ctx workflow.Context) (map[string]string, error) {
	return closePolicy(ctx, true)
}

func policyTargets(above bool) []workflow.ChildWorkflowOptions {
	opts := []workflow.ChildWorkflowOptions{
		{WorkflowID: "policy-default"},
		{WorkflowID: "policy-terminate", ParentClosePolicy: enum.PARENT_CLOSE_POLICY_TERMINATE},
		{WorkflowID: "policy-cancel", ParentClosePolicy: enum.PARENT_CLOSE_POLICY_REQUEST_CANCEL},
		{WorkflowID: "policy-abandon", ParentClosePolicy: enum.PARENT_CLOSE_POLICY_ABANDON},
	}
	if above {
		for i := 2; i <= 8; i++ {
			opts = append(opts, workflow.ChildWorkflowOptions{WorkflowID: fmt.Sprintf("policy-abandon-%d", i), ParentClosePolicy: enum.PARENT_CLOSE_POLICY_ABANDON})
		}
	}
	return opts
}

func closePolicy(ctx workflow.Context, above bool) (map[string]string, error) {
	ready := map[string]string{}
	if err := workflow.SetQueryHandler(ctx, "ready-runs", func() (map[string]string, error) { return ready, nil }); err != nil {
		return nil, err
	}
	for _, opt := range policyTargets(above) {
		child := workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, opt), CancelTarget)
		var ex workflow.Execution
		if err := child.GetChildWorkflowExecution().Get(ctx, &ex); err != nil {
			return nil, err
		}
		var run string
		workflow.GetSignalChannel(ctx, "started").Receive(ctx, &run)
		if ex.ID != opt.WorkflowID || run == "" || run != ex.RunID {
			return nil, fmt.Errorf("wrong child readiness %v", ex)
		}
		ready[ex.ID] = run
	}
	var resume string
	workflow.GetSignalChannel(ctx, "resume").Receive(ctx, &resume)
	if resume != workflow.GetInfo(ctx).WorkflowExecution.RunID {
		return nil, fmt.Errorf("wrong parent run")
	}
	// Complete normally with every child pending. History owns dispatch.
	return ready, nil
}

func policyCanary(ctx context.Context, c client.Client, ns, dir string) error {
	const parent = "policy-parent"
	above := os.Getenv("CANARY_POLICY_CHILDREN") == "11"
	parentFn := ClosePolicyParent
	owner := "history-service"
	if above {
		parentFn = CloseProcessorParent
		owner = "temporal-sys-parent-close-policy-workflow"
	}
	names := []string{parent}
	for _, opt := range policyTargets(above) {
		names = append(names, opt.WorkflowID)
	}
	w := worker.New(c, "sdk-policy", worker.Options{})
	w.RegisterWorkflow(parentFn)
	w.RegisterWorkflow(CancelTarget)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: parent, TaskQueue: "sdk-policy", WorkflowExecutionTimeout: 120 * time.Second}, parentFn)
	if err != nil {
		return err
	}
	if err := childCheckpoint(ctx, c, ns, dir, r.GetRunID()); err != nil {
		return err
	}
	var ids map[string]string
	if err := r.Get(ctx, &ids); err != nil || len(ids) != len(names)-1 {
		return fmt.Errorf("parent result %v: %v", ids, err)
	}
	ids[parent] = r.GetRunID()
	if scope := os.Getenv("CANARY_PROCESSOR_NAMESPACE"); scope != "" {
		if err := scopedProcessor(ctx, c, dir, scope, ids); err != nil {
			return err
		}
	}
	replay := worker.NewWorkflowReplayer()
	replay.RegisterWorkflow(parentFn)
	replay.RegisterWorkflow(CancelTarget)
	statuses := map[string]enum.WorkflowExecutionStatus{}
	for _, id := range names {
		run := ids[id]
		if run == "" {
			return fmt.Errorf("missing run %s", id)
		}
		status := enum.WORKFLOW_EXECUTION_STATUS_COMPLETED
		terminal := enum.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED
		switch id {
		case "policy-default", "policy-terminate":
			if err := c.GetWorkflow(ctx, id, run).Get(ctx, nil); !temporal.IsTerminatedError(err) {
				return fmt.Errorf("%s expected termination: %v", id, err)
			}
			status = enum.WORKFLOW_EXECUTION_STATUS_TERMINATED
			terminal = enum.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED
		case "policy-cancel":
			if err := c.GetWorkflow(ctx, id, run).Get(ctx, nil); !temporal.IsCanceledError(err) {
				return fmt.Errorf("expected child cancellation: %v", err)
			}
			status = enum.WORKFLOW_EXECUTION_STATUS_CANCELED
			terminal = enum.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED
		case parent:
			// The parent already completed above.
		default:
			desc, err := c.DescribeWorkflowExecution(ctx, id, run)
			if err != nil || desc.GetWorkflowExecutionInfo().GetStatus() != enum.WORKFLOW_EXECUTION_STATUS_RUNNING || desc.GetWorkflowExecutionInfo().GetExecution().GetRunId() != run {
				return fmt.Errorf("abandoned run did not survive: %v", err)
			}
			if err := c.SignalWorkflow(ctx, id, run, "release", "survived-parent"); err != nil {
				return err
			}
			var result string
			if err := c.GetWorkflow(ctx, id, run).Get(ctx, &result); err != nil || result != "survived-parent" {
				return fmt.Errorf("abandon result %q: %v", result, err)
			}
		}
		statuses[id] = status
		h, err := collect(ctx, c, dir, id, run)
		if err != nil {
			return err
		}
		if id != parent {
			p := h.Events[0].GetWorkflowExecutionStartedEventAttributes().GetParentWorkflowExecution()
			if p.GetWorkflowId() != parent || p.GetRunId() != ids[parent] {
				return fmt.Errorf("wrong parent for %s", id)
			}
		}
		counts := map[enum.EventType]int{}
		for _, e := range h.Events {
			counts[e.EventType]++
			if a := e.GetWorkflowExecutionTerminatedEventAttributes(); a != nil && (a.Reason != "by parent close policy" || a.Identity != owner) {
				return fmt.Errorf("wrong termination %v", a)
			}
			if a := e.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil && (a.Identity != owner || a.ExternalWorkflowExecution.GetRunId() != ids[parent] || a.ExternalWorkflowExecution.GetWorkflowId() != parent) {
				return fmt.Errorf("wrong cancellation source %v", a)
			}
		}
		requests := 0
		if id == "policy-cancel" {
			requests = 1
		}
		if h.Events[len(h.Events)-1].EventType != terminal || counts[terminal] != 1 || counts[enum.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED] != requests ||
			counts[enum.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED]+counts[enum.EVENT_TYPE_WORKFLOW_TASK_FAILED]+counts[enum.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT] != 0 {
			return fmt.Errorf("unexpected %s history %v", id, counts)
		}
		if err := replay.ReplayWorkflowHistory(nil, h); err != nil {
			return fmt.Errorf("replay %s: %w", id, err)
		}
		fmt.Printf("%s run=%s status=%s events=%d replay passed\n", id, run, status, len(h.Events))
	}
	if err := poll(ctx, func() error {
		page, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: ns})
		if err != nil {
			return err
		}
		seen := map[string]bool{}
		for _, v := range page.Executions {
			id := v.Execution.WorkflowId
			if seen[id] || ids[id] != v.Execution.RunId || statuses[id] != v.Status || v.CloseTime == nil {
				return fmt.Errorf("unexpected policy visibility %v", v)
			}
			seen[id] = true
		}
		if len(seen) != len(names) || len(page.NextPageToken) != 0 {
			return fmt.Errorf("waiting for policy visibility")
		}
		return nil
	}); err != nil {
		return err
	}
	if err := write(dir, "children.json", ids); err != nil {
		return err
	}
	return write(dir, "outcomes.json", statuses)
}
