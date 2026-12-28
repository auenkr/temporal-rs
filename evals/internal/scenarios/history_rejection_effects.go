package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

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

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

var HistoryRejectionEffects = Scenario{Name: "history_rejection_effects", Once: true, Run: historyRejectionEffects}
var HistoryRejectionSwap = Scenario{Name: "history_rejection_swap", Once: true, Run: historyRejectionEffects}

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
	observe, err := rejectionObservers(ctx, ns, id)
	if err != nil {
		return err
	}
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id}, "rejection-control")
	if err != nil {
		return err
	}
	initial := os.Getenv("HISTORY_IMPL")
	var baseline string
	settle := func() error {
		current, err := observe()
		if err != nil {
			return err
		}
		if current == "" || current != baseline {
			baseline = current
			return fmt.Errorf("waiting for seed queue and visibility writes: %q", current)
		}
		return nil
	}
	if err := eventually(ctx, 30*time.Second, settle); err != nil {
		return err
	}
	if os.Getenv("EVALS_SCENARIO") == "history_rejection_swap" {
		if err := rejectionRestartControl(ctx, env, initial, ns, run); err != nil {
			return err
		}
		baseline = ""
		if err := eventually(ctx, 30*time.Second, settle); err != nil {
			return err
		}
	}
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	describe := &historyservice.DescribeMutableStateRequest{NamespaceId: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()}}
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
	verify := func() error {
		if current, err := chainSQL(ctx, ns, snapshot); err != nil || current != stored {
			return fmt.Errorf("changed namespace snapshot: %v", err)
		}
		if current, err := observe(); err != nil || current != baseline {
			return fmt.Errorf("queue/visibility baseline=%q current=%q: %v", baseline, current, err)
		}
		return nil
	}
	owners := []string{initial}
	if os.Getenv("EVALS_SCENARIO") == "history_rejection_swap" {
		owners = append(owners, cluster.Go, initial)
	}
	for phase, owner := range owners {
		if phase > 0 {
			previous := env.Cluster.PIDs()
			if err := env.Cluster.SwapHistory(ctx, owner); err != nil {
				return err
			}
			current := env.Cluster.PIDs()
			for _, peer := range []string{"frontend", "matching", "worker"} {
				if previous[peer] <= 0 || previous[peer] != current[peer] {
					return fmt.Errorf("changed peer %s", peer)
				}
			}
			if previous["history"] == current["history"] {
				return fmt.Errorf("History PID unchanged")
			}
		}
		if len(owners) > 1 {
			actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", env.Cluster.PIDs()["history"]))
			if err != nil {
				return err
			}
			expected, err := os.Stat(os.Getenv(strings.ToUpper(owner) + "_SERVER"))
			if err != nil || !os.SameFile(actual, expected) {
				return fmt.Errorf("wrong History executable for %s: %v", owner, err)
			}
		}
		if err := rejectionPhase(ctx, describe, verify); err != nil {
			return fmt.Errorf("phase %d owner %s: %w", phase, owner, err)
		}
		fmt.Printf("rejection phase=%d owner=%s cases=6\n", phase, owner)
	}
	return nil
}

func rejectionPhase(ctx context.Context, describe *historyservice.DescribeMutableStateRequest, verify func() error) error {
	ns, id := describe.NamespaceId, describe.Execution.WorkflowId
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history := historyservice.NewHistoryServiceClient(conn)
	before, err := history.DescribeMutableState(ctx, describe)
	if err != nil || before.GetDatabaseMutableState() == nil || before.GetDatabaseMutableState().GetExecutionState().GetRunId() != describe.Execution.RunId {
		return fmt.Errorf("missing control run: %v", err)
	}
	if err := verify(); err != nil {
		return fmt.Errorf("before rejection: %w", err)
	}
	check := func(label, want string, nilReply bool, callErr error) error {
		if !nilReply || callErr == nil || !proto.Equal(status.Convert(callErr).Proto(), status.New(codes.Unknown, want).Proto()) {
			return fmt.Errorf("%s nilReply=%t status=%v details=%d", label, nilReply, callErr, len(status.Convert(callErr).Proto().GetDetails()))
		}
		after, err := history.DescribeMutableState(ctx, describe)
		if err != nil || !proto.Equal(before.GetDatabaseMutableState(), after.GetDatabaseMutableState()) {
			return fmt.Errorf("%s changed persisted mutable state: %v", label, err)
		}
		if err := verify(); err != nil {
			return fmt.Errorf("%s: %w", label, err)
		}
		fmt.Printf("rejection effects %s queues=unchanged visibility=unchanged\n", label)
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
		{NamespaceId: ns, WorkflowId: id, RunId: describe.Execution.RunId, MethodName: "Complete", Ref: ref, Input: []byte{0xff}},
		{NamespaceId: ns, WorkflowId: id, RunId: describe.Execution.RunId},
		{NamespaceId: ns, WorkflowId: id + "-missing", MethodName: "missing.method"},
	} {
		result, err := history.InvokeStateMachineMethod(ctx, request)
		if err := check("method-"+request.MethodName, "executor for remote method "+request.MethodName+": not registered", result == nil, err); err != nil {
			return err
		}
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2 * time.Second):
	}
	if err := verify(); err != nil {
		return fmt.Errorf("delayed check: %w", err)
	}
	fmt.Println("rejection effects seed=observed delayed=unchanged")
	return nil
}

func rejectionRestartControl(ctx context.Context, env *Env, owner, ns string, run client.WorkflowRun) error {
	const deliveries = `SELECT source, operation, encode(payload,'hex') FROM eval_queue_writes ORDER BY seq;`
	before, err := chainSQL(ctx, run.GetID(), deliveries)
	if err != nil {
		return err
	}
	previous := env.Cluster.PIDs()
	if err := env.Cluster.SwapHistory(ctx, owner); err != nil {
		return err
	}
	current := env.Cluster.PIDs()
	if previous["history"] == current["history"] || previous["matching"] != current["matching"] || previous["worker"] != current["worker"] || previous["frontend"] != current["frontend"] {
		return fmt.Errorf("unexpected process change in restart control")
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(3 * time.Second):
	}
	after, err := chainSQL(ctx, run.GetID(), deliveries)
	if err != nil || !strings.HasPrefix(after+"\n", before+"\n") {
		return fmt.Errorf("restart control lost seed observations: %v", err)
	}
	seed := len(strings.Split(before, "\n"))
	rows := strings.Split(after, "\n")
	for index, row := range rows {
		fields := strings.Split(row, "|")
		if len(fields) != 3 {
			return fmt.Errorf("invalid restart observation")
		}
		if fields[0] != "tasks" && fields[0] != "tasks_v2" {
			if index >= seed {
				return fmt.Errorf("unexpected restart write %s %s", fields[0], fields[1])
			}
			continue
		}
		data, err := hex.DecodeString(fields[2])
		var delivery persistencepb.AllocatedTaskInfo
		if err != nil || proto.Unmarshal(data, &delivery) != nil || delivery.GetData().GetNamespaceId() != ns || delivery.GetData().GetWorkflowId() != run.GetID() || delivery.GetData().GetRunId() != run.GetRunID() || delivery.GetData().GetScheduledEventId() != 2 {
			return fmt.Errorf("restart delivery does not match seed workflow task")
		}
		fmt.Printf("restart control owner=%s additional=%t source=%s operation=%s scheduled=2 task=%d\n", owner, index >= seed, fields[0], fields[1], delivery.GetTaskId())
	}
	task, err := env.pollWorkflow(ctx, run.GetID())
	if err != nil {
		return err
	}
	if err := env.isFirstDelivery(run, task.WorkflowExecution, task.Attempt); err != nil {
		return err
	}
	if _, err := env.Client.WorkflowService().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace, Identity: "transfer-eval", TaskToken: task.TaskToken,
	}); err != nil {
		return err
	}
	fmt.Printf("restart control owner=%s rejections=0 extraMatching=%d seedCompleted=true\n", owner, len(rows)-seed)
	return nil
}

func rejectionObservers(ctx context.Context, ns, id string) (func() (string, error), error) {
	db, visibility := os.Getenv("DBNAME"), os.Getenv("VISIBILITY_DBNAME")
	if os.Getenv("SQL_PORT") != "5432" || !(db == "temporal_baseline" && visibility == "temporal_visibility_baseline" || db == "temporal_rust_history" && visibility == "temporal_visibility_rust_history") {
		return nil, fmt.Errorf("requires paired disposable databases")
	}
	connect := "\n\\connect " + visibility + "\n"
	setup := `CREATE TABLE eval_queue_writes (seq bigserial PRIMARY KEY, source text NOT NULL, operation text NOT NULL, payload bytea NOT NULL);
CREATE FUNCTION eval_queue_write() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF position(convert_to(TG_ARGV[0], 'UTF8') IN NEW.data) > 0 OR
     position(convert_to(TG_ARGV[1], 'UTF8') IN NEW.data) > 0 THEN
    INSERT INTO eval_queue_writes(source,operation,payload) VALUES (TG_TABLE_NAME,TG_OP,NEW.data);
  END IF;
  RETURN NEW;
END; $$;
`
	if _, err := uuid.Parse(ns); err != nil {
		return nil, err
	}
	for _, table := range []string{"transfer_tasks", "timer_tasks", "visibility_tasks", "replication_tasks", "history_immediate_tasks", "history_scheduled_tasks", "tasks", "tasks_v2"} {
		setup += fmt.Sprintf("CREATE TRIGGER eval_capture AFTER INSERT OR UPDATE ON %s FOR EACH ROW EXECUTE FUNCTION eval_queue_write(:'wid', '%s');\n", table, ns)
	}
	if _, err := chainSQL(ctx, id, setup); err != nil {
		return nil, err
	}
	if _, err := chainSQL(ctx, ns, connect+`CREATE TABLE eval_visibility_writes (operation text NOT NULL);
CREATE FUNCTION eval_visibility_write() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.namespace_id = TG_ARGV[0] OR NEW.namespace_id = TG_ARGV[0] THEN
    INSERT INTO eval_visibility_writes VALUES (TG_OP);
  END IF;
  RETURN NULL;
END; $$;
CREATE TRIGGER eval_capture AFTER INSERT OR UPDATE OR DELETE ON executions_visibility FOR EACH ROW EXECUTE FUNCTION eval_visibility_write(:'wid');`); err != nil {
		return nil, err
	}
	return func() (string, error) {
		return chainSQL(ctx, id, `SELECT count(*) AS writes,
 coalesce(bool_or(source='transfer_tasks') AND bool_or(source='visibility_tasks') AND bool_or(source IN ('tasks','tasks_v2')),false) AS seeded
 FROM eval_queue_writes \gset
`+connect+`SELECT :writes, count(*) FROM eval_visibility_writes
 WHERE :'seeded'::boolean AND EXISTS (SELECT FROM executions_visibility WHERE workflow_id=:'wid')
 HAVING count(*) > 0;`)
	}, nil
}
