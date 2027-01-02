package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	pcp "go.temporal.io/server/service/worker/parentclosepolicy"
	"google.golang.org/protobuf/proto"
)

// Only an originally vacant, single-producer fixture can use this check.
// SignalWithStart has no expected-run field. An observed successor always wins.
func vacantParentSlot(ctx context.Context, api ws.WorkflowServiceClient, ns, id, slot string) bool {
	d, e := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	if e != nil || d == nil || d.IsGlobalNamespace || id == "" || d.GetNamespaceInfo().GetId() != id || d.GetNamespaceInfo().GetName() != ns {
		return false
	}
	current, e := api.DescribeWorkflowExecution(ctx, &ws.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: &common.WorkflowExecution{WorkflowId: slot}})
	var missing *serviceerror.NotFound
	return current == nil && errors.As(e, &missing)
}

// Recheck in the controller after the supervisor's SQL authorization. A
// failed lookup consumes no permit and leaves the handoff withheld.
func (g *parentGate) vacant(ctx context.Context, batch pcp.Request) bool {
	if !g.matches(batch) {
		return false
	}
	child := batch.Executions[0]
	ctx, cancel := context.WithTimeout(ctx, 800*time.Millisecond)
	defer cancel()
	cli, e := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: child.Namespace})
	if e != nil {
		return false
	}
	defer cli.Close()
	return vacantParentSlot(ctx, cli.WorkflowService(), child.Namespace, child.NamespaceID, routeID)
}

type parentSuccessor struct {
	kind, previous, next, first, nsID string
	request                           *ws.SignalWithStartWorkflowExecutionRequest
	prior, current                    *history.History
}

// Create the successor with the first History owner. Use a private queue
// and one manual workflow task for Continue-As-New, never a shared poller.
func prepareSuccessor(t *testing.T, ctx context.Context, cli client.Client, base *ws.SignalWithStartWorkflowExecutionRequest, kind string) parentSuccessor {
	api := cli.WorkflowService()
	req := proto.Clone(base).(*ws.SignalWithStartWorkflowExecutionRequest)
	req.WorkflowId = routeID + "-" + kind
	req.TaskQueue = &tq.TaskQueue{Name: "evals-parent-" + uuid.NewString()}
	req.RequestId = uuid.NewString()
	req.WorkflowIdReusePolicy = enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE
	payload, e := converter.GetDefaultDataConverter().ToPayloads(pcp.Request{ParentExecution: &common.WorkflowExecution{WorkflowId: "parent-" + uuid.NewString(), RunId: uuid.NewString()}})
	require.NoError(t, e)
	req.SignalInput = payload
	ns := req.Namespace
	d, e := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, e)
	s := parentSuccessor{kind: kind, request: req, nsID: d.NamespaceInfo.Id}
	require.True(t, vacantParentSlot(ctx, api, ns, s.nsID, req.WorkflowId))
	require.False(t, vacantParentSlot(ctx, api, ns, uuid.NewString(), req.WorkflowId))
	initial, e := api.SignalWithStartWorkflowExecution(ctx, req)
	require.NoError(t, e)
	require.True(t, initial.Started)
	s.previous = initial.RunId
	if kind == "continue" {
		poll, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		task, e := api.PollWorkflowTaskQueue(poll, &ws.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: req.TaskQueue, Identity: "parent-continuation"})
		require.NoError(t, e)
		require.Equal(t, s.previous, task.GetWorkflowExecution().GetRunId())
		cmd := &command.Command{CommandType: enums.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION, Attributes: &command.Command_ContinueAsNewWorkflowExecutionCommandAttributes{ContinueAsNewWorkflowExecutionCommandAttributes: &command.ContinueAsNewWorkflowExecutionCommandAttributes{WorkflowType: req.WorkflowType, TaskQueue: req.TaskQueue, WorkflowTaskTimeout: req.WorkflowTaskTimeout}}}
		_, e = api.RespondWorkflowTaskCompleted(ctx, &ws.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: task.TaskToken, Identity: "parent-continuation", Commands: []*command.Command{cmd}})
		require.NoError(t, e)
		s.first = s.previous
	} else {
		require.NoError(t, cli.TerminateWorkflow(ctx, req.WorkflowId, s.previous, "release synthetic processor slot"))
		require.False(t, vacantParentSlot(ctx, api, ns, s.nsID, req.WorkflowId))
		other := proto.Clone(req).(*ws.SignalWithStartWorkflowExecutionRequest)
		other.RequestId = uuid.NewString()
		other.WorkflowIdReusePolicy = enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
		next, e := api.SignalWithStartWorkflowExecution(ctx, other)
		require.NoError(t, e)
		require.True(t, next.Started)
		s.first = next.RunId
	}
	s.prior, e = fullLocalHistory(ctx, api, ns, &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: s.previous})
	require.NoError(t, e)
	require.Equal(t, req.RequestId, s.prior.Events[1].GetWorkflowExecutionSignaledEventAttributes().GetRequestId())
	// Continue-As-New may delay the first task. Snapshot only once its
	// scheduling event is durable so a normal timer cannot mimic a replay.
	require.Eventually(t, func() bool {
		h, err := fullLocalHistory(ctx, api, ns, &common.WorkflowExecution{WorkflowId: req.WorkflowId})
		if err != nil || len(h.Events) < 2 || h.Events[len(h.Events)-1].GetWorkflowTaskScheduledEventAttributes() == nil {
			return false
		}
		s.current = h
		return true
	}, 30*time.Second, 100*time.Millisecond)
	start := s.current.Events[0].GetWorkflowExecutionStartedEventAttributes()
	s.next = start.GetOriginalExecutionRunId()
	require.NoError(t, uuid.Validate(s.next))
	require.NotEqual(t, s.previous, s.next)
	if kind == "continue" {
		require.Equal(t, s.previous, start.ContinuedExecutionRunId)
		require.Equal(t, s.next, s.prior.Events[len(s.prior.Events)-1].GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId())
	} else {
		require.Equal(t, s.first, s.next)
	}
	s.withhold(t, ctx, api, "before")
	return s
}
func (s parentSuccessor) withhold(t *testing.T, ctx context.Context, api ws.WorkflowServiceClient, stage string) {
	req := s.request
	require.False(t, vacantParentSlot(ctx, api, req.Namespace, s.nsID, req.WorkflowId))
	require.False(t, sameParentSlot(s.previous, s.next))
	current, e := fullLocalHistory(ctx, api, req.Namespace, &common.WorkflowExecution{WorkflowId: req.WorkflowId})
	require.NoError(t, e)
	require.True(t, proto.Equal(s.current, current), "before=%v after=%v", s.current, current)
	for _, event := range current.Events {
		require.NotEqual(t, req.RequestId, event.GetWorkflowExecutionSignaledEventAttributes().GetRequestId())
	}
	t.Logf("REPLAY %s %s successor withheld unchanged", stage, s.kind)
}

// Deliberately bypass the gate only in the isolated normal-server control.
// The successor has no Worker. This demonstrates the effect of unsafe replay.
func (s parentSuccessor) counterexample(t *testing.T, ctx context.Context, cli client.Client) {
	api := cli.WorkflowService()
	req := s.request
	s.withhold(t, ctx, api, "after")
	for i := 0; i < 2; i++ {
		out, e := api.SignalWithStartWorkflowExecution(ctx, req)
		require.NoError(t, e)
		require.False(t, out.Started)
		require.Equal(t, s.next, out.RunId)
		require.Equal(t, s.first, out.FirstExecutionRunId)
		require.Equal(t, req.RequestId, out.GetSignalLink().GetWorkflowEvent().GetRequestIdRef().GetRequestId())
		current, e := fullLocalHistory(ctx, api, req.Namespace, &common.WorkflowExecution{WorkflowId: req.WorkflowId})
		require.NoError(t, e)
		require.Len(t, current.Events, len(s.current.Events)+1)
		x := current.Events[len(current.Events)-1].GetWorkflowExecutionSignaledEventAttributes()
		require.Equal(t, req.RequestId, x.GetRequestId())
		require.True(t, proto.Equal(req.SignalInput, x.Input))
		prior, e := fullLocalHistory(ctx, api, req.Namespace, &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: s.previous})
		require.NoError(t, e)
		require.True(t, proto.Equal(s.prior, prior))
		for label, h := range map[string]*history.History{"previous": prior, "withheld": s.current, "unguarded": current} {
			raw, e := proto.Marshal(h)
			require.NoError(t, e)
			require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), s.kind+"-"+label+".pb"), raw, 0600))
		}
	}
	require.NoError(t, cli.TerminateWorkflow(ctx, req.WorkflowId, s.next, "close successor"))
	require.False(t, vacantParentSlot(ctx, api, req.Namespace, s.nsID, req.WorkflowId))
	// A fresh ID cannot create a third run over a closed successor.
	fresh := proto.Clone(req).(*ws.SignalWithStartWorkflowExecutionRequest)
	fresh.RequestId = uuid.NewString()
	_, err := api.SignalWithStartWorkflowExecution(ctx, fresh)
	var conflict *serviceerror.WorkflowExecutionAlreadyStarted
	require.ErrorAs(t, err, &conflict)
	closed, err := cli.DescribeWorkflowExecution(ctx, req.WorkflowId, "")
	require.NoError(t, err)
	require.Equal(t, s.next, closed.WorkflowExecutionInfo.Execution.RunId)
	t.Logf("REPLAY %s unguarded old ID delivered once to successor across two calls, closed successor withheld", s.kind)
}
