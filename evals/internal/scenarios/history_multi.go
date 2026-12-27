package scenarios

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	details "go.temporal.io/api/errordetails/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/sdk/converter"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func historyMultiOperation(ctx context.Context, env *Env, client history.HistoryServiceClient, ns string) error {
	id := uuid.NewString()
	pair := frontendPair(env.Namespace, id)
	start := pair.Operations[0].GetStartWorkflow()
	start.WorkflowIdReusePolicy = enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
	update := pair.Operations[1].GetUpdateWorkflow()
	update.Namespace = env.Namespace
	update.WaitPolicy = &updatepb.WaitPolicy{LifecycleStage: enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED}
	codec := converter.GetDefaultDataConverter()
	args, err := codec.ToPayloads(7)
	if err != nil {
		return err
	}
	update.Request.Input.Args = args
	req := &history.ExecuteMultiOperationRequest{NamespaceId: ns, WorkflowId: id, Operations: []*history.ExecuteMultiOperationRequest_Operation{
		{Operation: &history.ExecuteMultiOperationRequest_Operation_StartWorkflow{StartWorkflow: &history.StartWorkflowExecutionRequest{NamespaceId: ns, StartRequest: start}}},
		{Operation: &history.ExecuteMultiOperationRequest_Operation_UpdateWorkflow{UpdateWorkflow: &history.UpdateWorkflowExecutionRequest{NamespaceId: ns, Request: update}}},
	}}
	for _, index := range []int{0, 1} {
		bad := proto.Clone(req).(*history.ExecuteMultiOperationRequest)
		if index == 0 {
			bad.Operations[0].GetStartWorkflow().StartRequest.RequestId = ""
		} else {
			bad.Operations[1].GetUpdateWorkflow().Request.Request.Input.Name = ""
		}
		_, err := client.ExecuteMultiOperation(ctx, bad)
		st := status.Convert(err)
		if st.Code() != codes.InvalidArgument || len(st.Details()) != 1 {
			return fmt.Errorf("invalid operation %d: %v", index, err)
		}
		failure, ok := st.Details()[0].(*details.MultiOperationExecutionFailure)
		if !ok || len(failure.Statuses) != 2 || failure.Statuses[index].Code != int32(codes.InvalidArgument) || failure.Statuses[1-index].Code != int32(codes.Aborted) || len(failure.Statuses[1-index].Details) != 1 {
			return fmt.Errorf("operation %d statuses: %v", index, st.Proto())
		}
		cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "wid="+id)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(`SELECT (SELECT count(*) FROM executions WHERE workflow_id=:'wid'), (SELECT count(*) FROM current_executions WHERE workflow_id=:'wid');`)
		out, err := cmd.CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != "0|0" {
			return fmt.Errorf("operation %d left rows %q: %v", index, out, err)
		}
		fmt.Printf("multi invalid=%d execution/current=0/0 statuses=%v\n", index, failure.Statuses)
	}
	var runID string
	check := func(started bool, want int) error {
		response, err := client.ExecuteMultiOperation(ctx, req)
		if err != nil || len(response.GetResponses()) != 2 {
			return fmt.Errorf("execute: %v, %v", response, err)
		}
		first := response.Responses[0].GetStartWorkflow()
		second := response.Responses[1].GetUpdateWorkflow().GetResponse()
		if first.GetClock() == nil || first.Started != started || first.RunId == "" || runID != "" && runID != first.RunId || second.GetUpdateRef().GetWorkflowExecution().GetRunId() != first.RunId || second.GetUpdateRef().GetUpdateId() != update.Request.Meta.UpdateId || second.GetStage() != enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED {
			return fmt.Errorf("unexpected multi response: %v", response)
		}
		runID = first.RunId
		var total int
		if err := codec.FromPayloads(second.GetOutcome().GetSuccess(), &total); err != nil || total != want {
			return fmt.Errorf("multi total %d want %d: %v", total, want, err)
		}
		fmt.Printf("multi run=%s started=%t update=%s total=%d\n", runID, started, update.Request.Meta.UpdateId, total)
		return nil
	}
	if err := check(true, 7); err != nil {
		return err
	}
	start.RequestId = uuid.NewString()
	update.Request.Meta.UpdateId = "second"
	if err := check(false, 14); err != nil {
		return err
	}
	update.Request.Meta.UpdateId = "addition"
	start.WorkflowIdConflictPolicy = enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL
	if err := check(false, 7); err != nil {
		return err
	}
	if err := env.Client.SignalWorkflow(ctx, id, runID, finishSignal, nil); err != nil {
		return err
	}
	run := env.Client.GetWorkflow(ctx, id, runID)
	if err := wantResult(ctx, run, 14); err != nil {
		return err
	}
	if err := check(false, 7); err != nil {
		return err
	}
	desc, err := client.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: ns, Execution: &common.WorkflowExecution{WorkflowId: id, RunId: runID}})
	updates := desc.GetDatabaseMutableState().GetExecutionInfo().GetUpdateInfos()
	if err != nil || len(updates) != 2 || updates["addition"].GetCompletion() == nil || updates["second"].GetCompletion() == nil {
		return fmt.Errorf("persisted updates: %v, %v", updates, err)
	}
	if err := env.wantEvents(ctx, run, enums.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED, 2); err != nil {
		return err
	}
	if err := env.wantEvents(ctx, run, enums.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED, 2); err != nil {
		return err
	}
	if os.Getenv("EVALS_SCENARIO") == "history_handoff" {
		return multiContention(ctx, env, client, ns, req)
	}
	return nil
}
