package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"time"

	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

type childCanceller struct{ c client.Client }

func (a *childCanceller) CancelFromActivity(ctx context.Context, id, run string) error {
	if activity.GetInfo(ctx).Attempt != 1 || id != "cancel-activity" || run == "" {
		return fmt.Errorf("unexpected activity cancel %s/%s", id, run)
	}
	return a.c.CancelWorkflow(ctx, id, run)
}

func CancelTarget(ctx workflow.Context) (string, error) {
	info := workflow.GetInfo(ctx)
	parent := info.ParentWorkflowExecution
	if err := workflow.SignalExternalWorkflow(ctx, parent.ID, parent.RunID, "started", info.WorkflowExecution.RunID).Get(ctx, nil); err != nil {
		return "", err
	}
	var result string
	sel := workflow.NewSelector(ctx)
	sel.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) {})
	sel.AddReceive(workflow.GetSignalChannel(ctx, "release"), func(ch workflow.ReceiveChannel, _ bool) {
		ch.Receive(ctx, &result)
	})
	sel.Select(ctx)
	return result, ctx.Err()
}

func CancelParent(ctx workflow.Context) ([]string, error) {
	return cancelFamily(ctx, false)
}

func CancelHandoffParent(ctx workflow.Context) ([]string, error) {
	return cancelFamily(ctx, true)
}

func cancelFamily(ctx workflow.Context, handoff bool) ([]string, error) {
	var control workflow.ChildWorkflowFuture
	var results []string
	type target struct {
		child  workflow.ChildWorkflowFuture
		cancel workflow.CancelFunc
		ex     workflow.Execution
	}
	readyRuns := map[string]string{}
	start := func(route string) (target, error) {
		id := "cancel-" + route
		childCtx, cancel := workflow.WithCancel(workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: id, WaitForCancellation: true}))
		child := workflow.ExecuteChildWorkflow(childCtx, CancelTarget)
		var ex workflow.Execution
		if err := child.GetChildWorkflowExecution().Get(ctx, &ex); err != nil {
			return target{}, err
		}
		var ready string
		workflow.GetSignalChannel(ctx, "started").Receive(ctx, &ready)
		if ex.ID != id || ex.RunID == "" || ready != ex.RunID {
			return target{}, fmt.Errorf("wrong ready child %s/%s", id, ready)
		}
		readyRuns[id] = ready
		return target{child, cancel, ex}, nil
	}
	routes := []string{"control", "context", "external", "activity"}
	pending := map[string]target{}
	if handoff {
		if err := workflow.SetQueryHandler(ctx, "ready-runs", func() (map[string]string, error) { return readyRuns, nil }); err != nil {
			return nil, err
		}
		for _, route := range routes {
			t, err := start(route)
			if err != nil {
				return nil, err
			}
			pending[route] = t
		}
		var resume string
		workflow.GetSignalChannel(ctx, "resume").Receive(ctx, &resume)
		if resume != workflow.GetInfo(ctx).WorkflowExecution.RunID {
			return nil, fmt.Errorf("wrong resume run")
		}
	}
	for _, route := range routes {
		t := pending[route]
		if !handoff {
			var err error
			t, err = start(route)
			if err != nil {
				return nil, err
			}
		}
		child, cancel, ex := t.child, t.cancel, t.ex
		id := ex.ID
		switch route {
		case "control":
			control = child
			continue
		case "context":
			cancel()
		case "external":
			if err := workflow.RequestCancelExternalWorkflow(ctx, id, ex.RunID).Get(ctx, nil); err != nil {
				return nil, err
			}
		case "activity":
			act := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 15 * time.Second, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}})
			if err := workflow.ExecuteActivity(act, "CancelFromActivity", id, ex.RunID).Get(ctx, nil); err != nil {
				return nil, err
			}
		}
		// Observe the child future on the still-live parent context.
		err := child.Get(ctx, nil)
		var childErr *temporal.ChildWorkflowExecutionError
		if !errors.As(err, &childErr) || !temporal.IsCanceledError(err) || ctx.Err() != nil || control.IsReady() {
			return nil, fmt.Errorf("unexpected %s child outcome %v", route, err)
		}
		results = append(results, route+"-canceled")
	}
	if err := control.SignalChildWorkflow(ctx, "release", "control-survived").Get(ctx, nil); err != nil {
		return nil, err
	}
	var result string
	if err := control.Get(ctx, &result); err != nil {
		return nil, err
	}
	return append(results, result), nil
}

func cancelLinks(h *history.History) (map[string]string, error) {
	ids := map[string]string{}
	starts := map[string]int64{}
	requests := map[int64]string{}
	var closed []string
	for _, e := range h.Events {
		switch e.EventType {
		case enum.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED:
			ex := e.GetChildWorkflowExecutionStartedEventAttributes().WorkflowExecution
			if ex.GetRunId() == "" || ids[ex.WorkflowId] != "" {
				return nil, fmt.Errorf("invalid child start %v", ex)
			}
			ids[ex.WorkflowId], starts[ex.WorkflowId] = ex.RunId, e.EventId
		case enum.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED:
			a := e.GetRequestCancelExternalWorkflowExecutionInitiatedEventAttributes()
			ex := a.WorkflowExecution
			id := ex.GetWorkflowId()
			if (id != "cancel-context" && id != "cancel-external") || a.ChildWorkflowOnly != (id == "cancel-context") ||
				(ex.GetRunId() != ids[id] && !(a.ChildWorkflowOnly && ex.GetRunId() == "")) {
				return nil, fmt.Errorf("wrong cancellation target %v", a)
			}
			requests[e.EventId] = id
		case enum.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED:
			a := e.GetExternalWorkflowExecutionCancelRequestedEventAttributes()
			if requests[a.InitiatedEventId] == "" || requests[a.InitiatedEventId] != a.WorkflowExecution.GetWorkflowId() {
				return nil, fmt.Errorf("unmatched cancel acknowledgment %v", a)
			}
			delete(requests, a.InitiatedEventId)
		case enum.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED:
			a := e.GetChildWorkflowExecutionCanceledEventAttributes()
			id := a.WorkflowExecution.GetWorkflowId()
			if ids[id] != a.WorkflowExecution.GetRunId() || starts[id] != a.StartedEventId {
				return nil, fmt.Errorf("unmatched child cancellation %v", a)
			}
			closed = append(closed, id)
		case enum.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED:
			a := e.GetChildWorkflowExecutionCompletedEventAttributes()
			if a.WorkflowExecution.GetRunId() != ids["cancel-control"] || a.StartedEventId != starts["cancel-control"] {
				return nil, fmt.Errorf("unexpected completion %v", a)
			}
			closed = append(closed, "cancel-control")
		}
	}
	if len(ids) != 4 || len(requests) != 0 || !reflect.DeepEqual(closed, []string{"cancel-context", "cancel-external", "cancel-activity", "cancel-control"}) {
		return nil, fmt.Errorf("wrong child links %v pending %v closed %v", ids, requests, closed)
	}
	return ids, nil
}

func childCancelCanary(ctx context.Context, c client.Client, ns, dir string) error {
	w := worker.New(c, "sdk-cancel", worker.Options{})
	parentFn := CancelParent
	signals := 4
	handoff := os.Getenv("CANARY_CHILD_HISTORY") == "true"
	if handoff {
		parentFn = CancelHandoffParent
		signals++
	}
	w.RegisterWorkflow(parentFn)
	w.RegisterWorkflow(CancelTarget)
	w.RegisterActivity(&childCanceller{c})
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	const parent = "cancel-parent"
	r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: parent, TaskQueue: "sdk-cancel", WorkflowExecutionTimeout: 100 * time.Second}, parentFn)
	if err != nil {
		return err
	}
	if handoff {
		if err := childCheckpoint(ctx, c, ns, dir, r.GetRunID()); err != nil {
			return err
		}
	}
	var results []string
	if err := r.Get(ctx, &results); err != nil || !reflect.DeepEqual(results, []string{"context-canceled", "external-canceled", "activity-canceled", "control-survived"}) {
		return fmt.Errorf("parent %s returned %v: %v", r.GetRunID(), results, err)
	}
	h, err := collect(ctx, c, dir, parent, r.GetRunID())
	if err != nil {
		return err
	}
	ids, err := cancelLinks(h)
	if err != nil {
		return err
	}
	ids[parent] = r.GetRunID()
	replay := worker.NewWorkflowReplayer()
	replay.RegisterWorkflow(parentFn)
	replay.RegisterWorkflow(CancelTarget)
	for _, id := range []string{parent, "cancel-context", "cancel-external", "cancel-activity", "cancel-control"} {
		run := ids[id]
		canceled := id != parent && id != "cancel-control"
		if id != parent {
			h, err = collect(ctx, c, dir, id, run)
			if err != nil {
				return err
			}
			if h.Events[0].GetWorkflowExecutionStartedEventAttributes().GetParentWorkflowExecution().GetRunId() != ids[parent] {
				return fmt.Errorf("wrong parent %s", id)
			}
			err := c.GetWorkflow(ctx, id, run).Get(ctx, nil)
			if (canceled && !temporal.IsCanceledError(err)) || (!canceled && err != nil) {
				return fmt.Errorf("wrong child result %s: %v", id, err)
			}
		}
		counts := map[enum.EventType]int{}
		for _, e := range h.Events {
			counts[e.EventType]++
		}
		want := 0
		if canceled {
			want = 1
		}
		if counts[enum.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED] != want || counts[enum.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED] != want ||
			counts[enum.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED] != 1-want || counts[enum.EVENT_TYPE_WORKFLOW_TASK_FAILED]+counts[enum.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT] != 0 {
			return fmt.Errorf("wrong terminal counts %s %v", id, counts)
		}
		if id == parent && (counts[enum.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED] != 2 ||
			counts[enum.EVENT_TYPE_ACTIVITY_TASK_COMPLETED] != 1 || counts[enum.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED] != signals) {
			return fmt.Errorf("wrong parent command counts %v", counts)
		}
		if err := replay.ReplayWorkflowHistory(nil, h); err != nil {
			return fmt.Errorf("replay %s: %w", id, err)
		}
		fmt.Printf("%s run=%s events=%d canceled=%t replay passed\n", id, run, len(h.Events), canceled)
	}
	if err := poll(ctx, func() error {
		page, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: ns})
		if err != nil {
			return err
		}
		seen := map[string]bool{}
		for _, v := range page.Executions {
			id := v.Execution.WorkflowId
			status := enum.WORKFLOW_EXECUTION_STATUS_CANCELED
			if id == parent || id == "cancel-control" {
				status = enum.WORKFLOW_EXECUTION_STATUS_COMPLETED
			}
			if seen[id] || ids[id] != v.Execution.RunId || v.Status != status || v.CloseTime == nil {
				return fmt.Errorf("unexpected visibility %v", v)
			}
			seen[id] = true
		}
		if len(seen) != 5 || len(page.NextPageToken) != 0 {
			return fmt.Errorf("waiting for all five runs")
		}
		return nil
	}); err != nil {
		return err
	}
	if err := write(dir, "children.json", ids); err != nil {
		return err
	}
	return write(dir, "outcomes.json", results)
}
