package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	querypb "go.temporal.io/api/query/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

func FrontendUpdates(impl string) Scenario {
	return Scenario{Name: "frontend_updates", Run: func(ctx context.Context, env *Env) error {
		conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		if err := frontendUpdateErrors(ctx, conn, env.Namespace, impl); err != nil {
			return err
		}
		for _, check := range []func(context.Context, *Env) error{updateWithStart, update, query, cancellation} {
			if err := check(ctx, env); err != nil {
				return err
			}
		}
		return nil
	}}
}

func frontendPair(namespace, id string) *wf.ExecuteMultiOperationRequest {
	start := &wf.StartWorkflowExecutionRequest{
		Namespace:  namespace,
		WorkflowId: id, RequestId: uuid.NewString(), WorkflowType: &common.WorkflowType{Name: "updateWorkflow"},
		TaskQueue: &tq.TaskQueue{Name: taskQueue}, WorkflowIdConflictPolicy: enums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
	}
	request := &wf.UpdateWorkflowExecutionRequest{
		WorkflowExecution: &common.WorkflowExecution{WorkflowId: id},
		Request:           &updatepb.Request{Meta: &updatepb.Meta{UpdateId: "addition"}, Input: &updatepb.Input{Name: addUpdate}},
	}
	return &wf.ExecuteMultiOperationRequest{Namespace: namespace, Operations: []*wf.ExecuteMultiOperationRequest_Operation{
		{Operation: &wf.ExecuteMultiOperationRequest_Operation_StartWorkflow{StartWorkflow: start}},
		{Operation: &wf.ExecuteMultiOperationRequest_Operation_UpdateWorkflow{UpdateWorkflow: request}},
	}}
}

func frontendUpdateErrors(ctx context.Context, conn *grpc.ClientConn, namespace, impl string) error {
	var failures []error
	check := func(name, method string, request proto.Message, code codes.Code) {
		err := conn.Invoke(ctx, "/temporal.api.workflowservice.v1.WorkflowService/"+method, request, &emptypb.Empty{})
		got := status.Convert(err)
		if got.Code() != code {
			failures = append(failures, fmt.Errorf("%s: want %s, got %v", name, code, err))
			return
		}
		wire := got.Proto()
		fmt.Printf("frontend_updates %s %s %v\n", impl, name, wire)
		path := filepath.Join(os.Getenv("RESULTS"), "frontend-updates-"+name+".pb")
		if impl == "go" {
			data, err := proto.Marshal(wire)
			if err == nil {
				err = os.WriteFile(path, data, 0600)
			}
			if err != nil {
				failures = append(failures, err)
			}
			return
		}
		want := got.Proto()
		data, err := os.ReadFile(path)
		if err == nil {
			err = proto.Unmarshal(data, want)
		}
		if err != nil || !proto.Equal(want, wire) {
			failures = append(failures, fmt.Errorf("%s: Go %v Rust %v read %v", name, want, wire, err))
		}
	}
	execution := &common.WorkflowExecution{WorkflowId: "validation"}
	invalid := &common.WorkflowExecution{WorkflowId: "validation", RunId: "bad"}
	check("cancel-run", "RequestCancelWorkflowExecution", &wf.RequestCancelWorkflowExecutionRequest{Namespace: namespace, WorkflowExecution: invalid}, codes.InvalidArgument)
	check("cancel-link", "RequestCancelWorkflowExecution", &wf.RequestCancelWorkflowExecutionRequest{Namespace: namespace, WorkflowExecution: execution, Links: []*common.Link{{}}}, codes.InvalidArgument)
	check("query-run", "QueryWorkflow", &wf.QueryWorkflowRequest{Namespace: namespace, Execution: invalid}, codes.InvalidArgument)
	check("query-missing", "QueryWorkflow", &wf.QueryWorkflowRequest{Namespace: namespace, Execution: execution}, codes.InvalidArgument)
	check("query-type", "QueryWorkflow", &wf.QueryWorkflowRequest{Namespace: namespace, Execution: execution, Query: &querypb.WorkflowQuery{}}, codes.InvalidArgument)
	check("poll-ref", "PollWorkflowExecutionUpdate", &wf.PollWorkflowExecutionUpdateRequest{Namespace: namespace}, codes.InvalidArgument)
	request := &wf.UpdateWorkflowExecutionRequest{Namespace: namespace, WorkflowExecution: execution}
	check("update-meta", "UpdateWorkflowExecution", request, codes.InvalidArgument)
	request.Request = &updatepb.Request{Meta: &updatepb.Meta{UpdateId: strings.Repeat("é", 501)}}
	check("update-id", "UpdateWorkflowExecution", request, codes.InvalidArgument)
	request.Request.Meta.UpdateId = ""
	check("update-input", "UpdateWorkflowExecution", request, codes.InvalidArgument)
	request.Request.Input = &updatepb.Input{}
	check("update-name", "UpdateWorkflowExecution", request, codes.InvalidArgument)
	request.Request.Input.Name = addUpdate
	request.WaitPolicy = &updatepb.WaitPolicy{LifecycleStage: enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED}
	check("update-admitted", "UpdateWorkflowExecution", request, codes.PermissionDenied)
	check("pair-empty", "ExecuteMultiOperation", &wf.ExecuteMultiOperationRequest{Namespace: namespace}, codes.InvalidArgument)
	pair := frontendPair(namespace, "validation")
	pair.Operations[0].GetStartWorkflow().Namespace = ""
	check("pair-no-namespace", "ExecuteMultiOperation", pair, codes.InvalidArgument)
	pair.Operations[0].GetStartWorkflow().Namespace = namespace
	pair.Operations[1].GetUpdateWorkflow().WorkflowExecution.WorkflowId = "different"
	check("pair-id", "ExecuteMultiOperation", pair, codes.InvalidArgument)
	pair.Operations[0].GetStartWorkflow().RequestEagerExecution = true
	check("pair-eager", "ExecuteMultiOperation", pair, codes.InvalidArgument)
	pair.Operations[1].GetUpdateWorkflow().Namespace = "other"
	check("pair-both", "ExecuteMultiOperation", pair, codes.InvalidArgument)
	return errors.Join(failures...)
}

func updateWithStart(ctx context.Context, env *Env) error {
	id := uuid.NewString()
	pair := frontendPair(env.Namespace, id)
	codec := converter.GetDefaultDataConverter()
	args, err := codec.ToPayloads(7)
	if err != nil {
		return err
	}
	pair.Operations[1].GetUpdateWorkflow().Request.Input.Args = args
	var runID string
	for attempt := 0; attempt < 2; attempt++ {
		response, err := env.Client.WorkflowService().ExecuteMultiOperation(ctx, pair)
		if err != nil {
			return fmt.Errorf("update with start: %w", err)
		}
		if len(response.Responses) != 2 {
			return fmt.Errorf("unexpected operation response: %v", response)
		}
		started := response.Responses[0].GetStartWorkflow().GetRunId()
		updated := response.Responses[1].GetUpdateWorkflow()
		if started == "" || runID != "" && started != runID || updated.GetUpdateRef().GetWorkflowExecution().GetRunId() != started || updated.GetStage() != enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED {
			return fmt.Errorf("unexpected update-with-start result: %v", response)
		}
		runID = started
		var total int
		if err := codec.FromPayloads(updated.GetOutcome().GetSuccess(), &total); err != nil || total != 7 {
			return fmt.Errorf("update result %d: %v", total, err)
		}
	}
	if err := env.Client.SignalWorkflow(ctx, id, runID, finishSignal, nil); err != nil {
		return err
	}
	run := env.Client.GetWorkflow(ctx, id, runID)
	if err := wantResult(ctx, run, 7); err != nil {
		return err
	}
	return env.wantEvents(ctx, run, enums.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED, 1)
}
