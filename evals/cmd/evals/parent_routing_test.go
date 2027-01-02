package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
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

// One disposable gate per database. The controller owns both processes and
// alone can record Wait and the successor's completed queue canary.
type parentGate struct {
	mu             sync.Mutex
	parent, run    string
	expected       map[string]pcp.RequestDetail
	previous, next int
	exited, ready  bool
	denied         int
}

func (g *parentGate) bind(ns, id string, parent client.WorkflowRun, children []workflow.Execution, pid int) {
	g.mu.Lock()
	defer g.mu.Unlock()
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

func (g *parentGate) listen(t *testing.T) string {
	path := "/" + uuid.NewString()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var batch pcp.Request
		if r.Method != http.MethodPost || r.URL.Path != path || json.NewDecoder(http.MaxBytesReader(w, r.Body, 16384)).Decode(&batch) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		g.mu.Lock()
		defer g.mu.Unlock()
		if !g.matches(batch) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if !g.ready || !g.exclusive() {
			g.denied++
			w.WriteHeader(http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	return server.URL + path
}

func (g *parentGate) blocked(t *testing.T, ctx context.Context, cli client.Client, phase string) {
	g.mu.Lock()
	before := g.denied
	g.mu.Unlock()
	require.Eventually(t, func() bool { g.mu.Lock(); defer g.mu.Unlock(); return g.denied > before }, 45*time.Second, 50*time.Millisecond, phase)
	_, err := cli.DescribeWorkflowExecution(ctx, routeID, "")
	var missing *serviceerror.NotFound
	require.ErrorAs(t, err, &missing)
	t.Logf("TRACE history held %s", phase)
}
func (g *parentGate) reaped()         { g.mu.Lock(); defer g.mu.Unlock(); g.exited = true }
func (g *parentGate) started(pid int) { g.mu.Lock(); defer g.mu.Unlock(); g.next = pid }
func (g *parentGate) authorize(t *testing.T, ctx context.Context, cli client.Client, ns, id string) {
	d, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	require.False(t, d.IsGlobalNamespace)
	require.Equal(t, id, d.NamespaceInfo.Id)
	g.mu.Lock()
	defer g.mu.Unlock()
	require.True(t, g.exclusive())
	g.ready = true
	t.Log("TRACE history released after queue canary")
}
func (g *parentGate) closeRoute() { g.mu.Lock(); defer g.mu.Unlock(); g.ready = false }
