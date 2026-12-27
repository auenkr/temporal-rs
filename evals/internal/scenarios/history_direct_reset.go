package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	h "go.temporal.io/server/api/historyservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var HistoryDirectReset = Scenario{Name: "history_direct_reset", Once: true, Run: historyDirectReset}

func historyDirectReset(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := desc.GetNamespaceInfo().GetId()
	id := uuid.NewString()
	base, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowRunTimeout: 10 * time.Minute}, "reset")
	if err != nil {
		return err
	}
	probe := resetWorkflow{env: env, namespaceID: ns, id: id, queue: id}
	if err := probe.completeTask(ctx, base.GetRunID(), false); err != nil {
		return err
	}
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history := h.NewHistoryServiceClient(conn)
	reset := func(request string, finish int64) (string, error) {
		response, err := history.ResetWorkflowExecution(ctx, &h.ResetWorkflowExecutionRequest{NamespaceId: ns, ResetRequest: &ws.ResetWorkflowExecutionRequest{
			Namespace: env.Namespace, WorkflowExecution: probe.execution(base.GetRunID()), WorkflowTaskFinishEventId: finish, RequestId: request, Reason: "direct retry",
		}})
		return response.GetRunId(), err
	}
	snapshot := func() (string, error) {
		return repairRows(ctx, ns, base, `SELECT
			(SELECT jsonb_agg(to_jsonb(e) ORDER BY run_id) FROM executions e WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid'),
			(SELECT jsonb_agg(to_jsonb(c)) FROM current_executions c WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid'),
			(SELECT jsonb_agg(to_jsonb(t) ORDER BY branch_id) FROM history_tree t WHERE tree_id=uuid_send(:'rid'::uuid)),
			(SELECT jsonb_agg(to_jsonb(n) ORDER BY branch_id,node_id,txn_id) FROM history_node n WHERE tree_id=uuid_send(:'rid'::uuid));`)
	}
	retry := func(request, expected string) error {
		before, err := snapshot()
		if err != nil {
			return err
		}
		for _, finish := range []int64{1, 999, 4} {
			got, err := reset(request, finish)
			if finish != 4 {
				if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "Workflow task finish ID must be > 1 && <= workflow last event ID." {
					return fmt.Errorf("invalid boundary %d: %v", finish, err)
				}
			} else if err != nil || got != expected {
				return fmt.Errorf("retry %s returned %s want %s: %v", request, got, expected, err)
			}
		}
		after, err := snapshot()
		if err != nil || before == "" || before != after {
			return fmt.Errorf("retry or rejected boundary mutated persisted branches: %v", err)
		}
		return nil
	}
	first, second := uuid.NewString(), uuid.NewString()
	previous := base.GetRunID()
	branches := make(map[string]bool)
	for index, request := range []string{first, second, first} {
		winner, err := reset(request, 4)
		if err != nil || winner == "" || winner == previous || winner == base.GetRunID() {
			return fmt.Errorf("reset %d winner %s: %v", index, winner, err)
		}
		if err := probe.wantTerminated(ctx, previous); err != nil {
			return err
		}
		if err := retry(request, winner); err != nil {
			return err
		}
		branch, err := readResetBranch(ctx, probe, base, winner, request, index+2)
		if err != nil || branches[branch] {
			return fmt.Errorf("reset %d reused or invalid branch %s: %v", index, branch, err)
		}
		branches[branch] = true
		previous = winner
	}
	current := env.Client.GetWorkflow(ctx, id, previous)
	owner, err := inspectRun(ctx, ns, current)
	if err != nil {
		return err
	}
	before, err := snapshot()
	if err != nil {
		return err
	}
	peers := env.Cluster.PIDs()
	if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	for service, pid := range env.Cluster.PIDs() {
		if (peers[service] != pid) != (service == "history") {
			return fmt.Errorf("unexpected replacement of %s", service)
		}
	}
	fresh, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer fresh.Close()
	history = h.NewHistoryServiceClient(fresh)
	if err := retry(first, previous); err != nil {
		return err
	}
	branch, err := readResetBranch(ctx, probe, base, previous, first, 4)
	if err != nil || !branches[branch] {
		return fmt.Errorf("Go readback branch %s: %v", branch, err)
	}
	after, err := snapshot()
	if err != nil || before != after {
		return fmt.Errorf("takeover changed SQL rows: %v", err)
	}
	newOwner, err := inspectRun(ctx, ns, current)
	if err != nil || newOwner.shard != owner.shard || newOwner.epoch <= owner.epoch {
		return fmt.Errorf("shard range %d -> %d: %v", owner.epoch, newOwner.epoch, err)
	}
	if err := probe.completeTask(ctx, previous, true); err != nil {
		return err
	}
	events, err := probe.history(ctx, previous)
	if err != nil || len(events) != 8 || events[7].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 7 {
		return fmt.Errorf("Go completion on reset branch: events=%d: %v", len(events), err)
	}
	return retry(first, previous)
}

func readResetBranch(ctx context.Context, probe resetWorkflow, base client.WorkflowRun, winner, request string, count int) (string, error) {
	run := probe.env.Client.GetWorkflow(ctx, probe.id, winner)
	branch := func(run client.WorkflowRun) (*p.HistoryBranch, error) {
		row, err := readRepair(ctx, probe.namespaceID, run)
		if err != nil {
			return nil, err
		}
		versions := row.info.VersionHistories
		index := int(versions.GetCurrentVersionHistoryIndex())
		if index < 0 || index >= len(versions.GetHistories()) {
			return nil, fmt.Errorf("missing version history")
		}
		var token p.HistoryBranch
		if err := proto.Unmarshal(versions.Histories[index].BranchToken, &token); err != nil || token.TreeId != base.GetRunID() || token.BranchId == "" {
			return nil, fmt.Errorf("invalid branch %v: %v", &token, err)
		}
		return &token, nil
	}
	root, err := branch(base)
	if err != nil {
		return "", err
	}
	fork, err := branch(run)
	if err != nil {
		return "", err
	}
	if len(fork.Ancestors) != 1 || fork.Ancestors[0].BranchId != root.BranchId || fork.Ancestors[0].BeginNodeId != 1 || fork.Ancestors[0].EndNodeId != 4 || fork.BranchId == root.BranchId {
		return "", fmt.Errorf("incorrect ancestry %v", fork)
	}
	forkID, err := uuid.Parse(fork.BranchId)
	if err != nil {
		return "", err
	}
	text, err := repairRows(ctx, probe.namespaceID, run, fmt.Sprintf(`SELECT encode(e.state,'hex'),encode(n.data,'hex'),
		(SELECT count(*) FROM history_tree WHERE tree_id=t.tree_id),
		(SELECT count(*) FROM executions WHERE namespace_id=e.namespace_id AND workflow_id=e.workflow_id)
		FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
		JOIN history_tree t ON t.shard_id=e.shard_id AND t.tree_id=uuid_send('%s'::uuid) AND t.branch_id=uuid_send('%s'::uuid)
		JOIN history_node n ON n.shard_id=t.shard_id AND n.tree_id=t.tree_id AND n.branch_id=t.branch_id AND n.node_id=4
		WHERE e.namespace_id=uuid_send(:'ns'::uuid) AND e.workflow_id=:'wid' AND e.run_id=uuid_send(:'rid'::uuid);`, uuid.MustParse(base.GetRunID()), forkID))
	if err != nil {
		return "", err
	}
	var stateHex, nodeHex string
	var trees, runs int
	if _, err := fmt.Sscan(text, &stateHex, &nodeHex, &trees, &runs); err != nil || trees != count || runs != count {
		return "", fmt.Errorf("want %d branches and executions, got %d/%d: %v", count, trees, runs, err)
	}
	var state p.WorkflowExecutionState
	var batch historypb.History
	decode := func(raw string, target proto.Message) error {
		data, err := hex.DecodeString(raw)
		if err != nil {
			return err
		}
		return proto.Unmarshal(data, target)
	}
	if err := decode(stateHex, &state); err != nil {
		return "", err
	}
	if err := decode(nodeHex, &batch); err != nil {
		return "", err
	}
	if state.RunId != winner || state.CreateRequestId != request || len(batch.Events) == 0 || batch.Events[0].EventId != 4 {
		return "", fmt.Errorf("invalid persisted reset state or fork batch")
	}
	failed := batch.Events[0].GetWorkflowTaskFailedEventAttributes()
	if failed.GetCause() != enumspb.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW || failed.GetBaseRunId() != base.GetRunID() || failed.GetNewRunId() != winner {
		return "", fmt.Errorf("invalid reset linkage %v", failed)
	}
	fmt.Printf("reset request=%s current=%s tree=%s branch=%s ancestor=%s fork=4 runs=%d\n", request, winner, fork.TreeId, fork.BranchId, root.BranchId, runs)
	return fork.BranchId, probe.wantState(ctx, base.GetRunID(), winner)
}
