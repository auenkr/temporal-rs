package main

import (
	"os"
	"strconv"

	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
	pcp "go.temporal.io/server/service/worker/parentclosepolicy"
)

const routeID = "parent-close-policy-workflow-0"

func routedParent(ctx workflow.Context) ([]workflow.Execution, error) {
	var children []workflow.Execution
	for i, policy := range []enums.ParentClosePolicy{enums.PARENT_CLOSE_POLICY_TERMINATE, enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL, enums.PARENT_CLOSE_POLICY_ABANDON} {
		opts := workflow.ChildWorkflowOptions{WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID + "-" + strconv.Itoa(i), ParentClosePolicy: policy}
		var child workflow.Execution
		if err := workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, opts), sequentialChild).GetChildWorkflowExecution().Get(ctx, &child); err != nil {
			return nil, err
		}
		children = append(children, child)
	}
	return children, nil
}

// Snapshot loaded from the durable handoff row for each dispatch request.
type parentGate struct {
	requestID      string
	parent, run    string
	expected       map[string]pcp.RequestDetail
	previous, next int
	exited         bool
}

func (g *parentGate) bind(ns, id string, parent client.WorkflowRun, children []workflow.Execution, pid int) {
	g.parent, g.run, g.previous = parent.GetID(), parent.GetRunID(), pid
	g.expected = map[string]pcp.RequestDetail{}
	for i, p := range []enums.ParentClosePolicy{enums.PARENT_CLOSE_POLICY_TERMINATE, enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL} {
		c := children[i]
		g.expected[c.ID] = pcp.RequestDetail{Namespace: ns, NamespaceID: id, WorkflowID: c.ID, RunID: c.RunID, Policy: p}
	}
}

func (g *parentGate) matches(batch pcp.Request) bool {
	if g.run == "" || batch.ParentExecution.GetWorkflowId() != g.parent || batch.ParentExecution.GetRunId() != g.run || len(batch.Executions) != 2 {
		return false
	}
	if batch.Executions[0].WorkflowID == batch.Executions[1].WorkflowID {
		return false
	}
	for _, c := range batch.Executions {
		if want, ok := g.expected[c.WorkflowID]; !ok || want != c {
			return false
		}
	}
	return true
}

func (g *parentGate) exclusive() bool {
	if !g.exited || g.previous <= 0 || g.next <= 0 || g.next == g.previous {
		return false
	}
	_, oldErr := os.Stat("/proc/" + strconv.Itoa(g.previous))
	_, newErr := os.Stat("/proc/" + strconv.Itoa(g.next) + "/exe")
	return os.IsNotExist(oldErr) && newErr == nil
}
