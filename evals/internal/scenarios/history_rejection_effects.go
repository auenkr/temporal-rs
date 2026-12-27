package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var HistoryRejectionEffects = Scenario{Name: "history_rejection_effects", Once: true, Run: historyRejectionEffects}

func historyRejectionEffects(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	namespace, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := namespace.GetNamespaceInfo().GetId()
	id := uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id}, "rejection-control")
	if err != nil {
		return err
	}
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history := historyservice.NewHistoryServiceClient(conn)
	describe := &historyservice.DescribeMutableStateRequest{NamespaceId: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()}}
	before, err := history.DescribeMutableState(ctx, describe)
	if err != nil || before.GetDatabaseMutableState() == nil {
		return fmt.Errorf("missing control state: %v", err)
	}
	const snapshot = `WITH roots AS (SELECT xmin::text AS version, * FROM executions WHERE namespace_id=decode(replace(:'wid','-',''),'hex'))
SELECT jsonb_build_array(
 (SELECT jsonb_agg(to_jsonb(root) ORDER BY workflow_id,run_id) FROM roots root),
 (SELECT jsonb_agg(jsonb_build_array(cur.xmin::text,cur) ORDER BY workflow_id) FROM current_executions cur WHERE namespace_id=decode(replace(:'wid','-',''),'hex')),
 (SELECT jsonb_agg(jsonb_build_array(node.xmin::text,node) ORDER BY workflow_id,run_id,chasm_path) FROM chasm_node_maps node WHERE namespace_id=decode(replace(:'wid','-',''),'hex')),
 (SELECT jsonb_agg(jsonb_build_array(hist.xmin::text,hist) ORDER BY tree_id,branch_id,node_id,txn_id) FROM history_node hist WHERE tree_id IN (SELECT run_id FROM roots))
) WHERE EXISTS (SELECT FROM roots) AND EXISTS (SELECT FROM history_node WHERE tree_id IN (SELECT run_id FROM roots));`
	stored, err := chainSQL(ctx, ns, snapshot)
	if err != nil || stored == "" {
		return fmt.Errorf("missing namespace snapshot: %v", err)
	}
	check := func(label, want string, nilReply bool, callErr error) error {
		if !nilReply || callErr == nil || !proto.Equal(status.Convert(callErr).Proto(), status.New(codes.Unknown, want).Proto()) {
			return fmt.Errorf("%s nilReply=%t status=%v details=%d", label, nilReply, callErr, len(status.Convert(callErr).Proto().GetDetails()))
		}
		after, err := history.DescribeMutableState(ctx, describe)
		if err != nil || !proto.Equal(before.GetDatabaseMutableState(), after.GetDatabaseMutableState()) {
			return fmt.Errorf("%s changed persisted mutable state: %v", label, err)
		}
		if current, err := chainSQL(ctx, ns, snapshot); err != nil || current != stored {
			return fmt.Errorf("%s changed namespace snapshot: %v", label, err)
		}
		fmt.Printf("rejection %s Unknown details=0 nilReply=true mutable=unchanged sql=unchanged\n", label)
		return nil
	}
	const service = "temporal.api.workflowservice.v1.WorkflowService"
	const operation = "SignalWithStartWorkflowExecution"
	for _, target := range []struct{ label, service, operation, want string }{
		{"missing-service", "MissingService", operation, `handler error (NOT_FOUND): service "MissingService" not found`},
		{"missing-operation", service, "MissingOperation", `handler error (NOT_FOUND): operation "MissingOperation" not found`},
		{"sync-cancel", service, operation, "handler error (NOT_IMPLEMENTED): not implemented"},
	} {
		result, err := history.CancelNexusOperation(ctx, &historyservice.CancelNexusOperationRequest{
			NamespaceId: ns, ShardId: common.WorkflowIDToHistoryShard(ns, id, 4),
			Request: &nexuspb.CancelOperationRequest{Service: target.service, Operation: target.operation, OperationToken: "synthetic"},
		})
		if err := check(target.label, target.want, result == nil, err); err != nil {
			return err
		}
	}
	ref := &persistencepb.StateMachineRef{Path: []*persistencepb.StateMachineKey{{Type: "nexusoperations.Operation", Id: "1"}}}
	for _, request := range []*historyservice.InvokeStateMachineMethodRequest{
		{NamespaceId: ns, WorkflowId: id, RunId: run.GetRunID(), MethodName: "Complete", Ref: ref, Input: []byte{0xff}},
		{NamespaceId: ns, WorkflowId: id, RunId: run.GetRunID()},
		{NamespaceId: ns, WorkflowId: id + "-missing", MethodName: "missing.method"},
	} {
		result, err := history.InvokeStateMachineMethod(ctx, request)
		if err := check("method-"+request.MethodName, "executor for remote method "+request.MethodName+": not registered", result == nil, err); err != nil {
			return err
		}
	}
	return nil
}
