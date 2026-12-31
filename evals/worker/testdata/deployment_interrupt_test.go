package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	e "go.temporal.io/api/enums/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	wci "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	d "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/common/sdk"
	wd "go.temporal.io/server/service/worker/workerdeployment"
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

// DeleteWorkerDeploymentVersion allocates its own update ID. Reattach through
// the public update API using the exact request accepted by the parent.
func retryLegacyDelete(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, services map[string]string, ns, nsID, parent, run, old, oldRun string, fresh bool) (string, string) {
	t.Helper()
	const queue = "eval-legacy-delete-controller"
	cw := worker.New(c, queue, worker.Options{Interceptors: []interceptor.WorkerInterceptor{&deletionGate{}}})
	cw.RegisterWorkflowWithOptions(spareController, workflow.RegisterOptions{Name: wci.WorkerControllerInstanceWorkflowType})
	require.NoError(t, cw.Start())
	defer cw.Stop()
	controller := wciclient.GenerateWorkerControllerInstanceWorkflowID(&deploymentpb.WorkerDeploymentVersion{DeploymentName: "provider", BuildId: "current"})
	spec := &wci.WorkerControllerInstanceSpec{ScalingGroupSpecs: map[string]wci.ScalingGroupSpec{"primary": {TaskTypes: []e.TaskQueueType{e.TASK_QUEUE_TYPE_WORKFLOW}, Compute: wci.ComputeProviderSpec{ProviderType: wci.ComputeProviderTypeTestInvoke}}}}
	cr, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: controller, TaskQueue: queue}, wci.WorkerControllerInstanceWorkflowType, &wci.WorkerControllerInstanceWorkflowArgs{
		NamespaceName: ns, NamespaceId: nsID, DeploymentName: "provider", BuildId: "current",
		State: &wci.WorkerControllerInstanceLocalState{Spec: spec, ValidationStatus: wci.NewValidationStatusSuccess(time.Now().UTC())},
	})
	require.NoError(t, err)
	_, err = c.QueryWorkflow(ctx, controller, cr.GetRunID(), wci.QueryDescribeWorkerControllerInstance)
	require.NoError(t, err)
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- requestPublicDelete(call, c, ns, "provider", "current") }()
	var accepted *updatepb.Request
	for deadline := time.Now().Add(30 * time.Second); ; {
		it := c.GetWorkflowHistory(ctx, controller, cr.GetRunID(), false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		gated := false
		for it.HasNext() {
			ev, err := it.Next()
			require.NoError(t, err)
			if ev.GetWorkflowExecutionUpdateAcceptedEventAttributes().GetAcceptedRequest().GetInput().GetName() == "delete-worker-controller-instance" {
				gated = true
			}
			require.Nil(t, ev.GetWorkflowExecutionUpdateCompletedEventAttributes())
		}
		if gated {
			break
		}
		select {
		case err := <-result:
			t.Fatalf("public deletion returned before controller gate: %v", err)
		default:
		}
		require.True(t, time.Now().Before(deadline), "controller acceptance timeout")
		time.Sleep(150 * time.Millisecond)
	}
	hist, rev, next := legacyHistory(t, ctx, c, parent, run)
	require.Equal(t, 1, rev)
	require.Empty(t, next)
	for _, ev := range hist.Events {
		if a := ev.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil {
			require.Nil(t, accepted)
			accepted = a.AcceptedRequest
		}
		require.Nil(t, ev.GetWorkflowExecutionUpdateCompletedEventAttributes())
	}
	require.Equal(t, wd.DeleteVersion, accepted.GetInput().GetName())
	id := accepted.GetMeta().GetUpdateId()
	require.NotEmpty(t, id)
	var args d.DeleteVersionArgs
	require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(accepted.Input.Args, &args))
	require.Equal(t, "provider.current", args.Version)
	require.Equal(t, "operator", args.Identity)
	require.False(t, args.SkipDrainage)
	desc, err := c.DescribeWorkflowExecution(ctx, old, oldRun)
	require.NoError(t, err)
	require.Len(t, desc.PendingActivities, 1)
	require.Equal(t, "DeleteWorkerControllerInstance", desc.PendingActivities[0].ActivityType.Name)
	require.Equal(t, int32(1), desc.PendingActivities[0].Attempt)
	initial := services["frontend"]
	opposite := cluster.Rust
	if initial == cluster.Rust {
		opposite = cluster.Go
	}
	before := servers.PIDs()
	select {
	case err := <-result:
		t.Fatalf("public deletion returned before loss: %v", err)
	default:
	}
	require.NoError(t, servers.CrashService("frontend"))
	cancel() // prevent the SDK from automatically issuing another public deletion
	require.Error(t, <-result)
	services["frontend"] = opposite
	require.NoError(t, servers.StartService(ctx, "frontend"))
	after := servers.PIDs()
	require.NotEqual(t, before["frontend"], after["frontend"])
	path, err := verifiedExecutable(after["frontend"], opposite)
	require.NoError(t, err)
	for _, service := range []string{"matching", "history", "worker"} {
		require.Equal(t, before[service], after[service])
	}
	require.Eventually(t, func() bool {
		_, err := c.DescribeWorkflowExecution(ctx, parent, run)
		return err == nil
	}, 20*time.Second, 250*time.Millisecond)
	if fresh {
		// Submit the same public arguments without supplying the original ID.
		// Hold the controller until both parent handlers are durably accepted.
		retryCtx, stop := context.WithCancel(ctx)
		defer stop()
		retry := make(chan error, 1)
		go func() { retry <- requestPublicDelete(retryCtx, c, ns, "provider", "current") }()
		var second string
		for deadline := time.Now().Add(20 * time.Second); second == ""; {
			pending, revision, continued := legacyHistory(t, ctx, c, parent, run)
			require.Equal(t, 1, revision)
			require.Empty(t, continued)
			for _, ev := range pending.Events {
				require.Nil(t, ev.GetWorkflowExecutionUpdateCompletedEventAttributes())
				a := ev.GetWorkflowExecutionUpdateAcceptedEventAttributes()
				if a == nil || a.GetAcceptedRequest().GetMeta().GetUpdateId() == id {
					continue
				}
				require.Empty(t, second)
				req := a.GetAcceptedRequest()
				second = req.GetMeta().GetUpdateId()
				require.NotEmpty(t, second)
				require.Equal(t, wd.DeleteVersion, req.GetInput().GetName())
				var repeated d.DeleteVersionArgs
				require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(req.Input.Args, &repeated))
				require.Equal(t, args.Identity, repeated.Identity)
				require.Equal(t, args.Version, repeated.Version)
				require.False(t, repeated.SkipDrainage)
				require.False(t, repeated.ServerDelete)
			}
			select {
			case err := <-retry:
				t.Fatalf("dedicated retry returned before release: %v", err)
			default:
			}
			require.True(t, time.Now().Before(deadline), "second update was not accepted")
			if second == "" {
				time.Sleep(150 * time.Millisecond)
			}
		}
		require.NotEqual(t, id, second)
		require.NoError(t, c.SignalWorkflow(ctx, controller, cr.GetRunID(), "eval-release-delete", true))
		require.NoError(t, cr.Get(ctx, nil))
		require.NoError(t, <-retry)
		t.Logf("verified fresh retry initial=%s opposite=%s original=%s retry=%s parent=%s binary=%s", initial, opposite, id, second, run, path)
		return id, second
	}
	execution := &common.WorkflowExecution{WorkflowId: parent, RunId: run}
	resp, err := c.WorkflowService().UpdateWorkflowExecution(ctx, &workflowservice.UpdateWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: execution, Request: accepted,
		WaitPolicy: &updatepb.WaitPolicy{LifecycleStage: e.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED},
	})
	require.NoError(t, err)
	require.Equal(t, e.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED, resp.Stage)
	require.Nil(t, resp.Outcome)
	require.Equal(t, id, resp.UpdateRef.UpdateId)
	require.Equal(t, run, resp.UpdateRef.WorkflowExecution.RunId)
	require.NoError(t, c.SignalWorkflow(ctx, controller, cr.GetRunID(), "eval-release-delete", true))
	require.NoError(t, cr.Get(ctx, nil))
	done, err := c.WorkflowService().PollWorkflowExecutionUpdate(ctx, &workflowservice.PollWorkflowExecutionUpdateRequest{
		Namespace: ns, UpdateRef: resp.UpdateRef,
		WaitPolicy: &updatepb.WaitPolicy{LifecycleStage: e.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED},
	})
	require.NoError(t, err)
	require.Equal(t, e.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED, done.Stage)
	require.Equal(t, id, done.UpdateRef.UpdateId)
	require.Equal(t, run, done.UpdateRef.WorkflowExecution.RunId)
	require.NotNil(t, done.Outcome.GetSuccess())
	t.Logf("verified lost deletion initial=%s opposite=%s update=%s parent=%s binary=%s", initial, opposite, id, run, path)
	return id, ""
}
