package scenarios

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	op "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	commonnexus "go.temporal.io/server/common/nexus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func NexusCancelSwap(owner, scenario string) Scenario {
	return Scenario{Name: scenario, Once: true, Run: func(ctx context.Context, env *Env) error {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "temporal_baseline" && os.Getenv("DBNAME") != "temporal_rust_history" {
			return fmt.Errorf("requires disposable History databases")
		}
		target := env
		if scenario == "nexus_cross_namespace" {
			other, err := setupNamespace(ctx, env.Cluster, "evals-target-"+uuid.NewString(), false)
			if err != nil {
				return err
			}
			defer other.Close()
			target = other
		}
		pairs := [][2]string{{owner, cluster.Go}}
		if owner == cluster.Rust {
			pairs = append(pairs, [2]string{owner, owner}, [2]string{cluster.Go, owner})
		}
		for _, pair := range pairs {
			if err := cancelSwapRound(ctx, env, target, pair[0], pair[1], scenario == "nexus_external" || scenario == "nexus_external_tls"); err != nil {
				return fmt.Errorf("cancel swap %s->%s: %w", pair[0], pair[1], err)
			}
		}
		return nil
	}}
}

func cancelSwapRound(ctx context.Context, env, target *Env, from, to string, external bool) error {
	if err := env.Cluster.SwapHistory(ctx, from); err != nil {
		return err
	}
	const canceled = enums.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED
	var controlKey nexusSyncKey
	var before nexusSyncRow
	if target != env {
		sibling, err := standaloneRequest(ctx, target, canceled, nil, nil, true)
		if err != nil {
			return fmt.Errorf("same-namespace control: %w", err)
		}
		controlKey.ns, controlKey.id, controlKey.run, err = commonnexus.CompletionTarget(sibling.Completion)
		if err != nil {
			return err
		}
		before, err = controlKey.read(ctx)
		if err != nil {
			return err
		}
	}
	var fixture *historyNexusLoopback
	var completion *h.CompleteNexusOperationChasmRequest
	var err error
	if external {
		fixture, err = newExternalNexus(ctx, env)
		if err != nil {
			return err
		}
		defer fixture.server.Close()
		completion, err = standaloneCapture(ctx, env, canceled, nil, nil, true, fixture.id, fixture.tokens)
	} else {
		completion, err = standaloneTarget(ctx, env, target, canceled, nil, nil, true)
	}
	if err != nil {
		return err
	}
	ns, id, run, err := commonnexus.CompletionTarget(completion.Completion)
	if err != nil {
		return err
	}
	if target != env || fixture != nil {
		source, err := env.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil || ns != source.GetNamespaceInfo().GetId() || ns == controlKey.ns {
			return fmt.Errorf("completion namespace source=%s token=%s target=%s: %v", source.GetNamespaceInfo().GetId(), ns, controlKey.ns, err)
		}
	}
	queue := "standalone-" + id
	list, err := env.Client.OperatorService().ListNexusEndpoints(ctx, &operatorservice.ListNexusEndpointsRequest{Name: queue})
	if err != nil || len(list.GetEndpoints()) != 1 {
		return fmt.Errorf("endpoint lookup: %v", err)
	}
	if fixture != nil {
		if os.Getenv("EVALS_SCENARIO") == "nexus_external_tls" {
			for _, role := range []string{"wrong", "foreign"} {
				if err := rejectedNexusTLS(ctx, env, role); err != nil {
					return fmt.Errorf("%s certificate: %w", role, err)
				}
			}
		}
		if err := fixture.controls(ctx, env); err != nil {
			return err
		}
	}
	var renamed string
	if target != env {
		entry := list.Endpoints[0]
		if entry.GetSpec().GetTarget().GetWorker().GetNamespace() != target.Namespace || entry.Spec.Target.GetWorker().TaskQueue != queue {
			return fmt.Errorf("unexpected worker target for %s", queue)
		}
		renamed = "renamed-" + id
		entry.Spec.Name = renamed
		operator := env.Client.OperatorService()
		update := &operatorservice.UpdateNexusEndpointRequest{Id: entry.Id, Version: entry.Version, Spec: entry.Spec}
		updated, err := operator.UpdateNexusEndpoint(ctx, update)
		if err != nil || updated.GetEndpoint().GetId() != entry.Id || updated.GetEndpoint().GetVersion() != entry.Version+1 || !proto.Equal(updated.Endpoint.Spec, entry.Spec) {
			return fmt.Errorf("rename endpoint: %v", err)
		}
		if _, err := operator.UpdateNexusEndpoint(ctx, update); serviceerror.ToStatus(err).Code() != codes.FailedPrecondition {
			return fmt.Errorf("stale endpoint update: %v", err)
		}
	}
	key := nexusSyncKey{ns: ns, id: id, run: run}
	started, err := key.read(ctx)
	if err != nil {
		return err
	}
	first, err := historyConn(ctx, grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer first.Close()
	request := &op.RequestCancelNexusOperationRequest{NamespaceId: ns, FrontendRequest: &wf.RequestCancelNexusOperationExecutionRequest{
		Namespace: env.Namespace, OperationId: id, RunId: run, RequestId: "cancel-control", Reason: cancelReason,
	}}
	if _, err := op.NewNexusOperationServiceClient(first).RequestCancelNexusOperation(ctx, request); err != nil {
		return err
	}
	if fixture == nil {
		err = answerCancelEndpoint(ctx, target, id, 1, false, renamed)
	} else {
		err = fixture.waitCancel(ctx)
	}
	if err != nil {
		return err
	}
	if err := persistedCancellation(ctx, ns, id, run, list.Endpoints[0].Id); err != nil {
		return err
	}
	accepted, err := key.read(ctx)
	if err != nil {
		return err
	}
	if accepted.Version != started.Version+2 || accepted.transition.TransitionCount != started.transition.TransitionCount+2 {
		return fmt.Errorf("cancel acceptance versions %d->%d transitions %d->%d", started.Version, accepted.Version, started.transition.TransitionCount, accepted.transition.TransitionCount)
	}
	initial, err := describeSwap(ctx, op.NewNexusOperationServiceClient(first), env.Namespace, key, nil, accepted, nil)
	if err != nil {
		return fmt.Errorf("initial describe: %w", err)
	}
	old := env.Cluster.PIDs()["history"]
	if err := env.Cluster.SwapHistory(ctx, to); err != nil {
		return err
	}
	next := env.Cluster.PIDs()["history"]
	if next <= 0 || next == old {
		return fmt.Errorf("missing replacement History")
	}
	fresh, err := historyConn(ctx, grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer fresh.Close()
	client := op.NewNexusOperationServiceClient(fresh)
	if err := describeFuture(ctx, client, env.Namespace, key, initial.LongPollToken); err != nil {
		return err
	}
	afterFuture, err := key.read(ctx)
	if err != nil || afterFuture.raw != accepted.raw {
		return fmt.Errorf("future token probes changed persisted state: %v", err)
	}
	wakeReplay, err := pendingDescribe(ctx, env.Namespace, key, initial.LongPollToken)
	if err != nil {
		return err
	}
	if _, err := client.RequestCancelNexusOperation(ctx, request); err != nil {
		return fmt.Errorf("replay: %w", err)
	}
	replayed, err := key.read(ctx)
	if err != nil {
		return err
	}
	if err := checkCancelReplay(accepted, replayed); err != nil {
		return err
	}
	advanced, err := describeSwap(ctx, client, env.Namespace, key, initial.LongPollToken, replayed, nil)
	if err != nil {
		return fmt.Errorf("replay describe: %w", err)
	}
	if err := wakeReplay(advanced); err != nil {
		return err
	}
	if !proto.Equal(initial.Info.CancellationInfo, advanced.Info.CancellationInfo) {
		return fmt.Errorf("cancellation changed across replacement")
	}
	if err := describeGuards(ctx, client, env.Namespace, key, advanced.LongPollToken); err != nil {
		return err
	}
	frontend, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer frontend.Close()
	poll, stop := context.WithTimeout(ctx, 30*time.Second)
	window := time.AfterFunc(3*time.Second, stop)
	defer window.Stop()
	defer stop()
	task, err := wf.NewWorkflowServiceClient(frontend).PollNexusTaskQueue(poll, &wf.PollNexusTaskQueueRequest{
		Namespace: target.Namespace, Identity: "cancel-replay-probe", TaskQueue: &tq.TaskQueue{Name: queue},
	})
	if ctx.Err() != nil || status.Code(err) != codes.Canceled || poll.Err() != context.Canceled || task.GetRequest() != nil {
		return fmt.Errorf("expected idle cancellation queue, task=%t err=%T %v poll=%v parent=%v", task.GetRequest() != nil, err, err, poll.Err(), ctx.Err())
	}
	history := h.NewHistoryServiceClient(fresh)
	wakeClose, err := pendingDescribe(ctx, env.Namespace, key, advanced.LongPollToken)
	if err != nil {
		return err
	}
	if _, err := history.CompleteNexusOperationChasm(ctx, completion); err != nil {
		return err
	}
	// Compare live state before duplicate completion can invalidate the cache.
	live, err := key.read(ctx)
	if err != nil {
		return err
	}
	closed, err := describeSwap(ctx, client, env.Namespace, key, nil, live, completion)
	if err != nil {
		return err
	}
	if err := wakeClose(closed); err != nil {
		return err
	}
	if _, err := history.CompleteNexusOperationChasm(ctx, completion); status.Code(err) != codes.FailedPrecondition {
		return fmt.Errorf("duplicate completion: %v", err)
	}
	end, err := key.read(ctx)
	if err != nil {
		return err
	}
	if end.raw != live.raw {
		return fmt.Errorf("duplicate completion changed persisted state")
	}
	if end.Version != replayed.Version+1 || end.transition.TransitionCount != replayed.transition.TransitionCount+1 {
		return fmt.Errorf("completion versions %d->%d transitions %d->%d", replayed.Version, end.Version, replayed.transition.TransitionCount, end.transition.TransitionCount)
	}
	if started.Version != 3 || started.transition.TransitionCount != 2 {
		return fmt.Errorf("unexpected initial version=%d transition=%d", started.Version, started.transition.TransitionCount)
	}
	for _, rid := range []string{run, ""} {
		response, err := client.PollNexusOperation(ctx, &op.PollNexusOperationRequest{NamespaceId: ns, FrontendRequest: &wf.PollNexusOperationExecutionRequest{
			Namespace: env.Namespace, OperationId: id, RunId: rid, WaitStage: enums.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
		}})
		result := response.GetFrontendResponse()
		if err != nil || result.GetRunId() != run || result.GetWaitStage() != enums.NEXUS_OPERATION_WAIT_STAGE_CLOSED || !proto.Equal(result.GetFailure(), completion.GetFailure()) {
			return fmt.Errorf("owner completion explicit=%t stage=%v: %v", rid != "", result.GetWaitStage(), err)
		}
	}
	terminal, err := describeSwap(ctx, client, env.Namespace, key, advanced.LongPollToken, end, completion)
	if err != nil {
		return fmt.Errorf("terminal describe: %w", err)
	}
	if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	reload, err := historyConn(ctx, grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer reload.Close()
	client = op.NewNexusOperationServiceClient(reload)
	control, err := describeSwap(ctx, client, env.Namespace, key, nil, end, completion)
	if err != nil {
		return fmt.Errorf("Go control describe: %w", err)
	}
	if !proto.Equal(terminal, control) {
		return fmt.Errorf("terminal describe differs from Go after reload: %s", describeDifferences(terminal, control))
	}
	for _, rid := range []string{run, ""} {
		response, err := client.DescribeNexusOperation(ctx, &op.DescribeNexusOperationRequest{NamespaceId: ns, FrontendRequest: &wf.DescribeNexusOperationExecutionRequest{
			Namespace: env.Namespace, OperationId: id, RunId: rid, IncludeOutcome: true,
		}})
		desc := response.GetFrontendResponse()
		info := desc.GetInfo().GetCancellationInfo()
		if err != nil || desc.GetRunId() != run || desc.GetInfo().GetStatus() != canceled || !proto.Equal(desc.GetFailure(), completion.GetFailure()) || info.GetAttempt() != 1 || info.GetState() != enums.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED || info.GetReason() != cancelReason {
			return fmt.Errorf("terminal readback explicit=%t status=%v attempt=%d: %v", rid != "", desc.GetInfo().GetStatus(), info.GetAttempt(), err)
		}
	}
	final, err := key.read(ctx)
	if err != nil || final.raw != end.raw {
		return fmt.Errorf("terminal row changed after Go reload: %v", err)
	}
	if target != env {
		after, err := controlKey.read(ctx)
		if err != nil || after.raw != before.raw {
			return fmt.Errorf("unrelated same-namespace operation changed: %v", err)
		}
		count, err := executionRows(ctx, controlKey.ns, id, run, "SELECT count(*) FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid';")
		if err != nil || count != "0" {
			return fmt.Errorf("unexpected target execution count %q: %v", count, err)
		}
		fmt.Printf("Nexus cross %s->%s start=target cancel=target name=updated completion=source target_rows=0 control=unchanged\n", from, to)
	}
	if fixture != nil {
		if err := fixture.check(from, to); err != nil {
			return err
		}
	}
	fmt.Printf("Nexus cancel swap %s->%s pid=%d->%d db=%d->%d->%d->%d transitions=%d->%d->%d->%d attempts=1 canceled\n", from, to, old, next, started.Version, accepted.Version, replayed.Version, end.Version, started.transition.TransitionCount, accepted.transition.TransitionCount, replayed.transition.TransitionCount, end.transition.TransitionCount)
	return nil
}
