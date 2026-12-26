package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func FrontendNexus() Scenario {
	return Scenario{Name: "frontend_nexus", Run: func(ctx context.Context, env *Env) error {
		conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		operator := operatorservice.NewOperatorServiceClient(conn)
		name := "front-" + uuid.NewString()
		spec := &nexuspb.EndpointSpec{Name: name, Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{
			Worker: &nexuspb.EndpointTarget_Worker{Namespace: env.Namespace, TaskQueue: name},
		}}}
		create := &operatorservice.CreateNexusEndpointRequest{Spec: spec}
		created, err := operator.CreateNexusEndpoint(ctx, create)
		if err != nil || created.GetEndpoint().GetVersion() != 1 || !proto.Equal(created.Endpoint.Spec, spec) || created.Endpoint.UrlPrefix != "/nexus/endpoints/"+created.Endpoint.Id+"/services" {
			return fmt.Errorf("create endpoint: %v %v", created, err)
		}
		if _, err := operator.CreateNexusEndpoint(ctx, create); status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("duplicate endpoint: %v", err)
		}
		id := created.Endpoint.Id
		spec.Target.GetWorker().TaskQueue += "-updated"
		update := &operatorservice.UpdateNexusEndpointRequest{Id: id, Version: 1, Spec: spec}
		updated, err := operator.UpdateNexusEndpoint(ctx, update)
		if err != nil || updated.GetEndpoint().GetVersion() != 2 || !proto.Equal(updated.Endpoint.Spec, spec) {
			return fmt.Errorf("update endpoint: %v %v", updated, err)
		}
		if _, err := operator.UpdateNexusEndpoint(ctx, update); status.Code(err) != codes.FailedPrecondition {
			return fmt.Errorf("stale endpoint: %v", err)
		}
		get := &operatorservice.GetNexusEndpointRequest{Id: id}
		read, err := operator.GetNexusEndpoint(ctx, get)
		if err != nil || !proto.Equal(read.GetEndpoint(), updated.Endpoint) {
			return fmt.Errorf("read endpoint: %v %v", read, err)
		}
		list := &operatorservice.ListNexusEndpointsRequest{Name: name}
		page, err := operator.ListNexusEndpoints(ctx, list)
		if err != nil || len(page.Endpoints) != 1 || !proto.Equal(page.Endpoints[0], updated.Endpoint) {
			return fmt.Errorf("list endpoint: %v %v", page, err)
		}
		if err := frontendOperation(ctx, env, name, workflowservice.NewWorkflowServiceClient(conn)); err != nil {
			return err
		}
		if _, err := operator.DeleteNexusEndpoint(ctx, &operatorservice.DeleteNexusEndpointRequest{Id: id, Version: 2}); err != nil {
			return err
		}
		if _, err := operator.GetNexusEndpoint(ctx, get); status.Code(err) != codes.NotFound {
			return fmt.Errorf("deleted endpoint: %v", err)
		}
		page, err = operator.ListNexusEndpoints(ctx, list)
		if err != nil || len(page.Endpoints) != 0 {
			return fmt.Errorf("deleted endpoint list: %v %v", page, err)
		}
		return nil
	}}
}

func frontendOperation(ctx context.Context, env *Env, endpoint string, service workflowservice.WorkflowServiceClient) error {
	id := uuid.NewString()
	input, err := converter.GetDefaultDataConverter().ToPayload("standalone input")
	if err != nil {
		return err
	}
	start := &workflowservice.StartNexusOperationExecutionRequest{
		Namespace: env.Namespace, OperationId: id, RequestId: uuid.NewString(), Endpoint: endpoint,
		Service: "eval", Operation: "pending", Input: input, ScheduleToCloseTimeout: durationpb.New(2 * time.Minute),
	}
	started, err := service.StartNexusOperationExecution(ctx, start)
	if err != nil || !started.GetStarted() || started.GetRunId() == "" {
		return fmt.Errorf("start operation: %v %v", started, err)
	}
	run := started.RunId
	again, err := service.StartNexusOperationExecution(ctx, start)
	if err != nil || again.GetRunId() != run {
		return fmt.Errorf("repeated start: %v %v", again, err)
	}
	_, err = service.RequestCancelNexusOperationExecution(ctx, &workflowservice.RequestCancelNexusOperationExecutionRequest{Namespace: env.Namespace, OperationId: id, RunId: run, RequestId: uuid.NewString(), Reason: "cancel"})
	if err != nil {
		return err
	}
	describe := &workflowservice.DescribeNexusOperationExecutionRequest{Namespace: env.Namespace, OperationId: id, RunId: run, IncludeInput: true, IncludeOutcome: true}
	pending, err := service.DescribeNexusOperationExecution(ctx, describe)
	if err != nil || pending.GetInfo().GetStatus() != enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING || pending.GetInfo().GetCancellationInfo() == nil || !proto.Equal(pending.Input, input) {
		return fmt.Errorf("pending cancellation: %v %v", pending, err)
	}
	_, err = service.TerminateNexusOperationExecution(ctx, &workflowservice.TerminateNexusOperationExecutionRequest{Namespace: env.Namespace, OperationId: id, RunId: run, RequestId: uuid.NewString(), Identity: "probe", Reason: "terminate"})
	if err != nil {
		return err
	}
	closed, err := service.PollNexusOperationExecution(ctx, &workflowservice.PollNexusOperationExecutionRequest{Namespace: env.Namespace, OperationId: id, RunId: run})
	if err != nil || closed.GetWaitStage() != enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED || closed.GetFailure().GetMessage() != "terminate" || closed.GetFailure().GetTerminatedFailureInfo().GetIdentity() != "probe" {
		return fmt.Errorf("closed poll: %v %v", closed, err)
	}
	terminal, err := service.DescribeNexusOperationExecution(ctx, describe)
	if err != nil || terminal.GetInfo().GetStatus() != enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TERMINATED || !proto.Equal(terminal.GetFailure(), closed.GetFailure()) {
		return fmt.Errorf("terminal operation: %v %v", terminal, err)
	}
	query := "OperationId = '" + id + "'"
	if err := eventually(ctx, 30*time.Second, func() error {
		list, err := service.ListNexusOperationExecutions(ctx, &workflowservice.ListNexusOperationExecutionsRequest{Namespace: env.Namespace, Query: query})
		if err != nil || len(list.Operations) != 1 || list.Operations[0].RunId != run || list.Operations[0].Status != terminal.Info.Status || list.Operations[0].Endpoint != endpoint {
			return fmt.Errorf("visibility: %v %v", list, err)
		}
		count, err := service.CountNexusOperationExecutions(ctx, &workflowservice.CountNexusOperationExecutionsRequest{Namespace: env.Namespace, Query: query})
		if err != nil || count.GetCount() != 1 {
			return fmt.Errorf("count: %v %v", count, err)
		}
		return nil
	}); err != nil {
		return err
	}
	_, err = service.DeleteNexusOperationExecution(ctx, &workflowservice.DeleteNexusOperationExecutionRequest{Namespace: env.Namespace, OperationId: id, RunId: run})
	if err != nil {
		return err
	}
	return eventually(ctx, 45*time.Second, func() error {
		if _, err := service.DescribeNexusOperationExecution(ctx, describe); status.Code(err) != codes.NotFound {
			return fmt.Errorf("deleted operation: %v", err)
		}
		return nil
	})
}
