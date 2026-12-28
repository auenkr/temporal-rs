package scenarios

import (
	"context"
	"fmt"
	"os"
	"time"

	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	op "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	commonnexus "go.temporal.io/server/common/nexus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func NexusOperationClose(owner string) Scenario {
	return Scenario{Name: "nexus_operation_close", Once: true, Run: func(ctx context.Context, env *Env) error {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "temporal_baseline" && os.Getenv("DBNAME") != "temporal_rust_history" {
			return fmt.Errorf("requires disposable History databases")
		}
		pairs := [][2]string{{owner, cluster.Go}}
		if owner == cluster.Rust {
			pairs = append(pairs, [2]string{owner, owner}, [2]string{cluster.Go, owner})
		}
		for _, pair := range pairs {
			if err := closeNexusRound(ctx, env, pair[0], pair[1]); err != nil {
				return fmt.Errorf("Nexus close %s->%s: %w", pair[0], pair[1], err)
			}
		}
		return nil
	}}
}

func closeNexusRound(ctx context.Context, env *Env, from, to string) error {
	if err := env.Cluster.SwapHistory(ctx, from); err != nil {
		return err
	}
	var keys [2]nexusSyncKey
	for index := range keys {
		request, err := standaloneRequest(ctx, env, enums.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED, nil, nil, true)
		if err != nil {
			return err
		}
		ns, id, run, err := commonnexus.CompletionTarget(request.Completion)
		if err != nil {
			return err
		}
		keys[index] = nexusSyncKey{ns: ns, id: id, run: run}
		if _, err := keys[index].read(ctx); err != nil {
			return err
		}
	}
	previous := env.Cluster.PIDs()["history"]
	if err := env.Cluster.SwapHistory(ctx, to); err != nil {
		return err
	}
	if current := env.Cluster.PIDs()["history"]; current <= 0 || current == previous {
		return fmt.Errorf("History was not replaced")
	}
	conn, err := historyConn(ctx, grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	client := op.NewNexusOperationServiceClient(conn)
	key := keys[0]
	before, err := key.read(ctx)
	if err != nil {
		return err
	}
	input := &wf.TerminateNexusOperationExecutionRequest{
		Namespace: env.Namespace, OperationId: key.id, RequestId: "terminate-control", Identity: "operator", Reason: "stop test",
	}
	terminate := &op.TerminateNexusOperationRequest{NamespaceId: key.ns, FrontendRequest: input}
	if response, err := client.TerminateNexusOperation(ctx, terminate); err != nil || !proto.Equal(response, &op.TerminateNexusOperationResponse{}) {
		return fmt.Errorf("terminate current: %v", err)
	}
	closed, err := key.read(ctx)
	if err != nil || closed.Version != before.Version+1 || closed.transition.TransitionCount != before.transition.TransitionCount+1 {
		return fmt.Errorf("terminate SQL version %d->%d: %v", before.Version, closed.Version, err)
	}
	input.RunId = key.run
	if _, err := client.TerminateNexusOperation(ctx, terminate); err != nil {
		return fmt.Errorf("terminate replay: %w", err)
	}
	replayed, err := key.read(ctx)
	if err != nil {
		return err
	}
	input.RequestId = "conflict"
	if _, err := client.TerminateNexusOperation(ctx, terminate); status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "already terminated with request ID terminate-control" {
		return fmt.Errorf("terminate conflict: %v", err)
	}
	if after, err := key.read(ctx); err != nil || after.raw != replayed.raw {
		return fmt.Errorf("conflict changed SQL: %v", err)
	}
	for _, run := range []string{"", key.run} {
		response, err := client.DescribeNexusOperation(ctx, &op.DescribeNexusOperationRequest{NamespaceId: key.ns, FrontendRequest: &wf.DescribeNexusOperationExecutionRequest{
			Namespace: env.Namespace, OperationId: key.id, RunId: run, IncludeOutcome: true,
		}})
		desc := response.GetFrontendResponse()
		if err != nil || desc.GetRunId() != key.run || desc.GetInfo().GetStatus() != enums.NEXUS_OPERATION_EXECUTION_STATUS_TERMINATED || desc.GetInfo().GetCloseTime() == nil ||
			desc.GetFailure().GetMessage() != input.Reason || desc.GetFailure().GetTerminatedFailureInfo().GetIdentity() != input.Identity {
			return fmt.Errorf("terminate outcome status=%v: %v", desc.GetInfo().GetStatus(), err)
		}
	}
	fmt.Printf("Nexus terminate %s->%s replayDB=%d replayTransition=%d conflict=FailedPrecondition outcome=terminated\n", from, to, replayed.Version-closed.Version, replayed.transition.TransitionCount-closed.transition.TransitionCount)
	for index, target := range keys {
		run := target.run
		if index == 1 {
			run = ""
		}
		request := &op.DeleteNexusOperationRequest{NamespaceId: target.ns, FrontendRequest: &wf.DeleteNexusOperationExecutionRequest{
			Namespace: env.Namespace, OperationId: target.id, RunId: run,
		}}
		if response, err := client.DeleteNexusOperation(ctx, request); err != nil || !proto.Equal(response, &op.DeleteNexusOperationResponse{}) {
			return fmt.Errorf("delete %d: %v", index, err)
		}
		if err := eventually(ctx, 45*time.Second, func() error {
			rows, err := executionRows(ctx, target.ns, target.id, target.run, `SELECT
 (SELECT count(*) FROM current_chasm_executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND business_id=:'wid'),
 (SELECT count(*) FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid'),
 (SELECT count(*) FROM chasm_node_maps WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid');`)
			if err != nil || rows != "0 0 0" {
				return fmt.Errorf("delete %d residual rows %q: %v", index, rows, err)
			}
			return nil
		}); err != nil {
			return err
		}
		if _, err := client.DeleteNexusOperation(ctx, request); status.Code(err) != codes.NotFound {
			return fmt.Errorf("repeat delete %d: %v", index, err)
		}
	}
	fmt.Printf("Nexus delete %s->%s closed=removed running=removed repeat=NotFound\n", from, to)
	return nil
}
