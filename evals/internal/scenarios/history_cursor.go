package scenarios

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/adminservice/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/protobuf/proto"
)

type cursorFork struct {
	histories *historyspb.VersionHistories
	nodes     map[int64][]byte
	fork      []byte
	switchTo  func(int32) error
	replace   func(*historyspb.VersionHistories) error
	dropTail  func(int32) (func() error, error)
}

func seedCursorFork(ctx context.Context, ns string, run client.WorkflowRun) (*cursorFork, error) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || (os.Getenv("DBNAME") != "temporal_baseline" && os.Getenv("DBNAME") != "temporal_rust_history") {
		return nil, fmt.Errorf("cursor fork requires disposable Actions PostgreSQL")
	}
	query := func(sql string, args ...string) (string, error) {
		cmd := exec.CommandContext(ctx, "psql", append([]string{"-XAtq", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns=" + ns, "-v", "rid=" + run.GetRunID(), "-v", "wid=" + run.GetID()}, args...)...)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(sql)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return "", fmt.Errorf("cursor fixture: %w: %s", err, out)
		}
		return strings.TrimSpace(string(out)), nil
	}
	const key = ` WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid) AND next_event_id=6`
	old, err := query(`SELECT encode(data,'hex') FROM executions` + key)
	if err != nil {
		return nil, err
	}
	raw, err := hex.DecodeString(old)
	if err != nil {
		return nil, err
	}
	info := &persistencepb.WorkflowExecutionInfo{}
	if err := proto.Unmarshal(raw, info); err != nil || len(info.GetVersionHistories().GetHistories()) != 1 {
		return nil, fmt.Errorf("expected one execution branch: %v", err)
	}
	base := info.VersionHistories.Histories[0]
	parent := &persistencepb.HistoryBranch{}
	if err := proto.Unmarshal(base.BranchToken, parent); err != nil || len(base.Items) != 1 || base.Items[0].Version != 0 || parent.TreeId != run.GetRunID() {
		return nil, fmt.Errorf("unexpected parent branch: %v, %v", base, err)
	}
	fixture := &cursorFork{histories: info.VersionHistories, nodes: make(map[int64][]byte)}
	const parentKey = ` WHERE tree_id=uuid_send(:'rid'::uuid) AND branch_id=uuid_send(:'parent'::uuid)`
	for _, node := range []int64{1, 3, 4} {
		data, err := query(`SELECT encode(data,'hex') FROM history_node`+parentKey+` AND node_id=:node`, "-v", "parent="+parent.BranchId, "-v", fmt.Sprintf("node=%d", node))
		if err != nil {
			return nil, err
		}
		fixture.nodes[node], err = hex.DecodeString(data)
		if err != nil || len(fixture.nodes[node]) == 0 {
			return nil, fmt.Errorf("unexpected node %d: %v", node, err)
		}
	}
	batch := &historypb.History{}
	if err := proto.Unmarshal(fixture.nodes[4], batch); err != nil || len(batch.Events) != 2 {
		return nil, fmt.Errorf("unexpected terminal batch: %v", err)
	}
	for _, event := range batch.Events {
		event.Version = 10
	}
	fixture.fork, err = proto.Marshal(batch)
	if err != nil {
		return nil, err
	}
	branch := &persistencepb.HistoryBranch{TreeId: parent.TreeId, BranchId: uuid.NewString(), Ancestors: []*persistencepb.HistoryBranchRange{{BranchId: parent.BranchId, BeginNodeId: 1, EndNodeId: 4}}}
	token, err := proto.Marshal(branch)
	if err != nil {
		return nil, err
	}
	tree, err := proto.Marshal(&persistencepb.HistoryTreeInfo{BranchInfo: branch, BranchToken: token})
	if err != nil {
		return nil, err
	}
	info.VersionHistories.Histories = append(info.VersionHistories.Histories, &historyspb.VersionHistory{BranchToken: token, Items: []*historyspb.VersionHistoryItem{{EventId: 3}, {EventId: 5, Version: 10}}})
	updated, err := proto.Marshal(info)
	if err != nil {
		return nil, err
	}
	rows, err := query(`BEGIN;
INSERT INTO history_tree (shard_id,tree_id,branch_id,data,data_encoding)
SELECT shard_id,tree_id,uuid_send(:'fork'::uuid),decode(:'tree','hex'),data_encoding FROM history_tree`+parentKey+` RETURNING 1;
INSERT INTO history_node (shard_id,tree_id,branch_id,node_id,txn_id,prev_txn_id,data,data_encoding)
SELECT shard_id,tree_id,uuid_send(:'fork'::uuid),node_id,txn_id,prev_txn_id,decode(:'batch','hex'),data_encoding FROM history_node`+parentKey+` AND node_id=4 RETURNING 1;
UPDATE executions SET data=decode(:'updated','hex')`+key+` AND data=decode(:'old','hex') RETURNING 1;
COMMIT;`, "-v", "parent="+parent.BranchId, "-v", "fork="+branch.BranchId, "-v", "tree="+hex.EncodeToString(tree), "-v", "batch="+hex.EncodeToString(fixture.fork), "-v", "old="+old, "-v", "updated="+hex.EncodeToString(updated))
	if err != nil || rows != "1\n1\n1" {
		return nil, fmt.Errorf("seed fork: %q %v", rows, err)
	}
	fixture.dropTail = func(index int32) (func() error, error) {
		id, batch := parent.BranchId, fixture.nodes[4]
		if index == 1 {
			id, batch = branch.BranchId, fixture.fork
		}
		// Keep nodes 1 and 3 shared. Save the complete row, including txn IDs.
		row, err := query(`DELETE FROM history_node`+parentKey+` AND node_id=4 AND data=decode(:'batch','hex') RETURNING row_to_json(history_node)`, "-v", "parent="+id, "-v", "batch="+hex.EncodeToString(batch))
		if err != nil || !json.Valid([]byte(row)) {
			return nil, fmt.Errorf("delete branch %d node 4: expected one row, %v", index, err)
		}
		return func() error {
			rows, err := query(`INSERT INTO history_node SELECT * FROM json_populate_record(NULL::history_node, :'row'::json) RETURNING 1`, "-v", "row="+row)
			if err != nil || rows != "1" {
				return fmt.Errorf("restore branch %d node 4: %q %v", index, rows, err)
			}
			return nil
		}, nil
	}
	fixture.switchTo = func(index int32) error {
		if index == fixture.histories.CurrentVersionHistoryIndex {
			return fmt.Errorf("branch %d already current", index)
		}
		next := proto.Clone(fixture.histories).(*historyspb.VersionHistories)
		next.CurrentVersionHistoryIndex = index
		return fixture.replace(next)
	}
	fixture.replace = func(next *historyspb.VersionHistories) error {
		previous, err := query(`SELECT encode(data,'hex') FROM executions` + key)
		if err != nil {
			return err
		}
		data, err := hex.DecodeString(previous)
		if err != nil {
			return err
		}
		current := &persistencepb.WorkflowExecutionInfo{}
		if err := proto.Unmarshal(data, current); err != nil || !proto.Equal(current.VersionHistories, fixture.histories) {
			return fmt.Errorf("unexpected pre-switch histories: %v, %v", current.VersionHistories, err)
		}
		current.VersionHistories = next
		data, err = proto.Marshal(current)
		if err != nil {
			return err
		}
		rows, err := query(`UPDATE executions SET data=decode(:'updated','hex')`+key+` AND data=decode(:'old','hex') RETURNING 1`, "-v", "updated="+hex.EncodeToString(data), "-v", "old="+previous)
		if err != nil || rows != "1" {
			return fmt.Errorf("replace version histories: %q %v", rows, err)
		}
		fixture.histories = current.VersionHistories
		return nil
	}
	return fixture, nil
}

func rawCursorHandoff(ctx context.Context, env *Env, original, ns string, run client.WorkflowRun) error {
	fixture, err := seedCursorFork(ctx, ns, run)
	if err != nil {
		return err
	}
	trace, err := os.Create(filepath.Join(os.Getenv("RESULTS"), "history-baseline", original, "cursors.jsonl"))
	if err != nil {
		return err
	}
	defer trace.Close()
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(trace))
	if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	for _, pair := range [][2]string{{cluster.Go, original}, {original, cluster.Go}} {
		execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
		requests := []*adminservice.GetWorkflowExecutionRawHistoryRequest{
			{NamespaceId: ns, Execution: execution, MaximumPageSize: 1, StartEventId: 4, StartEventVersion: 10},
			{NamespaceId: ns, Execution: execution, MaximumPageSize: 1, EndEventId: 5, EndEventVersion: 10},
		}
		nodes := [][]int64{{3, 4}, {1, 3, 4}}
		for phase, side := range pair {
			if phase == 1 {
				if err := env.Cluster.SwapHistory(ctx, side); err != nil {
					return err
				}
			}
			conn, err := historyConn(ctx)
			if err != nil {
				return err
			}
			defer conn.Close()
			host := historyservice.NewHistoryServiceClient(conn)
			for index, request := range requests {
				for page := 0; ; page++ {
					if page >= 8 {
						return fmt.Errorf("cursor did not terminate")
					}
					reply, err := host.GetWorkflowExecutionRawHistory(ctx, &historyservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Request: request})
					if err != nil {
						return fmt.Errorf("cursor %s branch %d page %d: %w", side, index, page, err)
					}
					response := reply.GetResponse()
					if !proto.Equal(response.GetVersionHistory(), fixture.histories.Histories[index]) || len(response.HistoryBatches) != len(response.HistoryNodeIds) || len(response.HistoryBatches) > 1 {
						return fmt.Errorf("%s wrong selected branch %d: %v", side, index, response)
					}
					for offset, node := range response.HistoryNodeIds {
						want := fixture.nodes[node]
						if index == 1 && node == 4 {
							want = fixture.fork
						}
						if len(nodes[index]) == 0 || nodes[index][0] != node || !bytes.Equal(response.HistoryBatches[offset].Data, want) {
							return fmt.Errorf("%s wrong branch %d node %d, remaining %v", side, index, node, nodes[index])
						}
						nodes[index] = nodes[index][1:]
					}
					request.NextPageToken = response.NextPageToken
					if phase == 0 {
						token := &tokenspb.RawHistoryContinuation{}
						if len(response.HistoryBatches) != 1 || proto.Unmarshal(request.NextPageToken, token) != nil || !proto.Equal(token.VersionHistories, fixture.histories) || token.StartEventId != []int64{3, 1}[index] || len(token.PersistenceToken) == 0 {
							return fmt.Errorf("%s missing normalized branch %d cursor", side, index)
						}
						break
					}
					if len(request.NextPageToken) == 0 {
						if len(nodes[index]) != 0 {
							return fmt.Errorf("%s missing branch nodes %v", side, nodes[index])
						}
						break
					}
				}
			}
		}
		fmt.Printf("V1 cursor %s -> %s verified LCA node 3 and fork version 10 with persisted bytes\n", pair[0], pair[1])
	}
	return nil
}
