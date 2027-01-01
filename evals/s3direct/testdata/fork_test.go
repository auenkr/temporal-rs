package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"testing"

	"github.com/google/uuid"
	historypb "go.temporal.io/api/history/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	pg "go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/resolver"
	"google.golang.org/protobuf/proto"
)

// Only the disposable fixture writes. Both readers run with active History
// stopped, and the original execution is restored before ownership changes.
func compareForks(ctx context.Context, t *testing.T, sql func(string) string, run string, live, sibling *historypb.History, preflight func(string, string), selectArchive func(bool)) {
	t.Helper()
	if os.Getenv("DBNAME") != "archive_restart_rust_go_inventory" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("GITHUB_ACTIONS") != "true" {
		t.Fatal("requires isolated inventory fixture")
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	encode := func(m proto.Message) []byte {
		data, err := proto.Marshal(m)
		check(err)
		return data
	}
	uid := func(id string) string { return fmt.Sprintf("uuid_send('%s'::uuid)", uuid.MustParse(id)) }
	where := " WHERE run_id=" + uid(run)
	raw, err := hex.DecodeString(sql("SELECT encode(data,'hex') FROM executions" + where))
	check(err)
	info := &pb.WorkflowExecutionInfo{}
	check(proto.Unmarshal(raw, info))
	current := info.VersionHistories.Histories[info.VersionHistories.CurrentVersionHistoryIndex]
	original := &pb.HistoryBranch{}
	check(proto.Unmarshal(current.BranchToken, original))
	tree := uuid.NewString()
	root := &pb.HistoryBranch{TreeId: tree, BranchId: uuid.NewString()}
	fork := func(parent *pb.HistoryBranch, begin, end int64) *pb.HistoryBranch {
		child := proto.Clone(parent).(*pb.HistoryBranch)
		child.BranchId = uuid.NewString()
		child.Ancestors = append(child.Ancestors, &pb.HistoryBranchRange{BranchId: parent.BranchId, BeginNodeId: begin, EndNodeId: end})
		return child
	}
	middle := fork(root, 1, 5)
	a, b := fork(middle, 5, 7), fork(middle, 5, 7)
	var shard int32
	_, err = fmt.Sscan(sql("SELECT shard_id FROM executions"+where), &shard)
	check(err)
	for i, branch := range []*pb.HistoryBranch{root, middle, a, b} {
		meta := &pb.HistoryTreeInfo{BranchInfo: branch, BranchToken: encode(branch)}
		sql(fmt.Sprintf("INSERT INTO history_tree VALUES (%d,%s,%s,decode('%x','hex'),'Proto3')", shard, uid(tree), uid(branch.BranchId), encode(meta)))
		// Leave unused parent tails in place to detect reads beyond a fork.
		sql(fmt.Sprintf(`INSERT INTO history_node (shard_id,tree_id,branch_id,node_id,txn_id,prev_txn_id,data,data_encoding)
SELECT shard_id,%s,%s,node_id,txn_id,prev_txn_id,data,data_encoding FROM history_node
WHERE shard_id=%d AND tree_id=%s AND branch_id=%s AND node_id >= %d`,
			uid(tree), uid(branch.BranchId), shard, uid(original.TreeId), uid(original.BranchId), []int{1, 5, 7, 7}[i]))
	}
	scope := func(branch *pb.HistoryBranch) string {
		return " WHERE tree_id=" + uid(tree) + " AND branch_id=" + uid(branch.BranchId)
	}
	tail := &historypb.History{Events: sibling.Events[6:]}
	sql(fmt.Sprintf("UPDATE history_node SET data=decode('%x','hex')", encode(tail)) + scope(b))
	selectBranch := func(branch *pb.HistoryBranch) {
		current.BranchToken = encode(branch)
		sql(fmt.Sprintf("UPDATE executions SET data=decode('%x','hex')", encode(info)) + where)
	}

	goRead := func(want *historypb.History, plugin, addr string) {
		logger, serializer := log.NewNoopLogger(), serialization.NewSerializer()
		factory := pg.NewFactory(config.SQL{
			PluginName: plugin, DatabaseName: os.Getenv("DBNAME"), ConnectAddr: addr,
			User: "temporal", Password: os.Getenv("SQL_PASSWORD"), ConnectProtocol: "tcp", MaxConns: 3, MaxIdleConns: 1,
		}, resolver.NewNoopResolver(), "active", logger, metrics.NoopMetricsHandler, serializer)
		defer factory.Close()
		store, err := factory.NewExecutionStore()
		check(err)
		manager := persistence.NewExecutionManager(store, serializer, nil, logger, func() int { return 4 << 20 }, func() bool { return false })
		defer manager.Close()
		req := &persistence.ReadHistoryBranchRequest{ShardID: shard, BranchToken: current.BranchToken, MinEventID: 1, MaxEventID: 8, PageSize: 1}
		got := &historypb.History{}
		for page := 1; page <= 20; page++ {
			resp, err := manager.ReadHistoryBranch(ctx, req)
			check(err)
			got.Events = append(got.Events, resp.HistoryEvents...)
			if len(resp.NextPageToken) == 0 {
				if page < 3 || !proto.Equal(got, want) {
					t.Fatal("pinned Go returned wrong branch history")
				}
				t.Logf("pinned Go %s verified seven events over %d pages, reason %s", plugin, page, got.Events[6].GetWorkflowExecutionTerminatedEventAttributes().Reason)
				return
			}
			req.NextPageToken = resp.NextPageToken
		}
		t.Fatal("Go branch pagination did not terminate")
	}

	selectBranch(a)
	preflight("fork-a", "")
	goRead(live, "postgres12", "127.0.0.1:5432")
	goRead(live, "mysql8", "127.0.0.1:33306")
	selectBranch(b)
	preflight("wrong-sibling", "event mismatch")
	goRead(sibling, "postgres12", "127.0.0.1:5432")
	goRead(sibling, "mysql8", "127.0.0.1:33306")
	selectArchive(true)
	preflight("fork-b", "")
	selectArchive(false)
	selectBranch(a)
	sql("CREATE TABLE saved_ancestor AS SELECT * FROM history_tree" + scope(middle) + "; DELETE FROM history_tree" + scope(middle))
	preflight("missing-ancestor", "missing branch metadata")
	sql("INSERT INTO history_tree SELECT * FROM saved_ancestor; DROP TABLE saved_ancestor")
	bad := proto.Clone(a).(*pb.HistoryBranch)
	bad.Ancestors[1].BranchId = root.BranchId
	selectBranch(bad)
	preflight("repeated-ancestor", "ambiguous ancestry")
	bad = proto.Clone(a).(*pb.HistoryBranch)
	bad.Ancestors[1].BeginNodeId++
	selectBranch(bad)
	preflight("range-gap", "invalid ancestor range")
	bad = proto.Clone(a).(*pb.HistoryBranch)
	bad.Ancestors[0].EndNodeId--
	bad.Ancestors[1].BeginNodeId--
	selectBranch(bad)
	preflight("disputed-ancestry", "inconsistent branch metadata")
	selectBranch(a)
	sql("CREATE TABLE saved_node AS SELECT * FROM history_node" + scope(middle) + " AND node_id=5; DELETE FROM history_node" + scope(middle) + " AND node_id=5")
	preflight("missing-ancestor-node", "missing or ambiguous history node")
	sql("INSERT INTO history_node SELECT * FROM saved_node; DROP TABLE saved_node")
	current.Items[0].Version++
	selectBranch(a)
	preflight("stale-ancestor-version", "history version mismatch")
	current.Items[0].Version--
	selectBranch(a)
	preflight("fork-restored", "")
	sql(fmt.Sprintf("UPDATE executions SET data=decode('%x','hex')", raw) + where)
	sql("DELETE FROM history_node WHERE tree_id=" + uid(tree) + "; DELETE FROM history_tree WHERE tree_id=" + uid(tree))
}
