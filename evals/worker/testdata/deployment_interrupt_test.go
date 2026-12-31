package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/stretchr/testify/require"
	e "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/workflow"
)

// Suspend only the isolated controller's delete handler. Acceptance is persisted
// by the SDK before the test releases it, even when the submitting process dies.
type deletionGate struct {
	interceptor.WorkerInterceptorBase
}
type gatedController struct {
	interceptor.WorkflowInboundInterceptorBase
}

func (*deletionGate) InterceptWorkflow(_ workflow.Context, next interceptor.WorkflowInboundInterceptor) interceptor.WorkflowInboundInterceptor {
	return &gatedController{interceptor.WorkflowInboundInterceptorBase{Next: next}}
}
func (g *gatedController) ExecuteUpdate(ctx workflow.Context, in *interceptor.UpdateInput) (any, error) {
	if in.Name == "delete-worker-controller-instance" {
		var release bool
		workflow.GetSignalChannel(ctx, "eval-release-delete").Receive(ctx, &release)
	}
	return g.Next.ExecuteUpdate(ctx, in)
}

type deletionSwap struct {
	servers     *cluster.Cluster
	services    map[string]string
	initial     map[string]int
	replacement int
}

func (s *deletionSwap) interrupt(t *testing.T, ctx context.Context, cli client.Client, ns, name, build, id string, cr client.WorkflowRun) {
	t.Helper()
	s.interruptRequest(t, ctx, cli, ns, id, cr, func(request context.Context) error {
		return requestPublicDelete(request, cli, ns, name, build)
	})
}

func (s *deletionSwap) interruptRequest(t *testing.T, ctx context.Context, cli client.Client, ns, id string, cr client.WorkflowRun, submit func(context.Context) error) {
	t.Helper()
	request, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- submit(request) }()
	for deadline := time.Now().Add(40 * time.Second); ; {
		it := cli.GetWorkflowHistory(ctx, cr.GetID(), cr.GetRunID(), false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		accepted := false
		for it.HasNext() {
			ev, err := it.Next()
			require.NoError(t, err)
			if ev.GetWorkflowExecutionUpdateAcceptedEventAttributes().GetAcceptedRequest().GetInput().GetName() == "delete-worker-controller-instance" {
				accepted = true
			}
			require.Nil(t, ev.GetWorkflowExecutionUpdateCompletedEventAttributes())
		}
		if accepted {
			break
		}
		select {
		case err := <-result:
			t.Fatalf("delete returned before acceptance: %v", err)
		default:
		}
		require.True(t, time.Now().Before(deadline), "controller did not accept deletion")
		time.Sleep(150 * time.Millisecond)
	}
	desc, err := cli.DescribeWorkflowExecution(ctx, id, "")
	require.NoError(t, err)
	require.Len(t, desc.PendingActivities, 1)
	pending := desc.PendingActivities[0]
	require.Equal(t, "DeleteWorkerControllerInstance", pending.ActivityType.Name)
	require.Equal(t, e.PENDING_ACTIVITY_STATE_STARTED, pending.State)
	require.Equal(t, int32(1), pending.Attempt)
	require.NotEmpty(t, pending.LastWorkerIdentity)
	old := s.services["worker"]
	next := cluster.Rust
	if old == cluster.Rust {
		require.Equal(t, fmt.Sprintf("temporal-system@rust-worker-%d@%s", s.initial["worker"], ns), pending.LastWorkerIdentity)
		next = cluster.Go
	}
	t.Logf("controller update accepted, %s attempt one identity %s", old, pending.LastWorkerIdentity)
	require.NoError(t, s.servers.CrashService("worker"))
	cancel()
	require.Error(t, <-result)
	require.NoError(t, cli.SignalWorkflow(ctx, cr.GetID(), cr.GetRunID(), "eval-release-delete", true))
	require.NoError(t, cr.Get(ctx, nil))
	s.services["worker"] = next
	require.NoError(t, s.servers.StartService(ctx, "worker"))
	pids := s.servers.PIDs()
	s.replacement = pids["worker"]
	require.NotEqual(t, s.initial["worker"], s.replacement)
	_, err = verifiedExecutable(s.replacement, next)
	require.NoError(t, err)
	for _, peer := range []string{"frontend", "history", "matching"} {
		require.Equal(t, s.initial[peer], pids[peer])
	}
	run := desc.WorkflowExecutionInfo.Execution.RunId
	require.NoError(t, cli.GetWorkflow(ctx, id, run).Get(ctx, nil))
	it := cli.GetWorkflowHistory(ctx, id, run, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var scheduled, started int64
	var completed int
	for it.HasNext() {
		ev, err := it.Next()
		require.NoError(t, err)
		if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil && a.ActivityType.Name == "DeleteWorkerControllerInstance" {
			require.Zero(t, scheduled)
			scheduled = ev.EventId
		}
		if a := ev.GetActivityTaskStartedEventAttributes(); a != nil && a.ScheduledEventId == scheduled {
			require.Equal(t, int32(2), a.Attempt)
			require.Equal(t, e.TIMEOUT_TYPE_START_TO_CLOSE, a.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType())
			require.NotEmpty(t, a.Identity)
			require.NotEqual(t, pending.LastWorkerIdentity, a.Identity)
			if next == cluster.Rust {
				require.Equal(t, fmt.Sprintf("temporal-system@rust-worker-%d@%s", s.replacement, ns), a.Identity)
			}
			started = ev.EventId
		}
		if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil && a.ScheduledEventId == scheduled {
			require.Equal(t, started, a.StartedEventId)
			completed++
		}
	}
	require.Positive(t, started)
	require.Equal(t, 1, completed)
	t.Log("verified interruption accepted=true attempt=2 timeout=start_to_close completions=1")
}
