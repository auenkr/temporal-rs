package main

import (
	"context"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	hist "go.temporal.io/api/history/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	store "go.temporal.io/server/common/persistence/sql"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/resolver"
	"google.golang.org/protobuf/proto"
	"os"
	"testing"
	"time"
)

const scannerTreeSchema = `
CREATE TABLE removed(kind text, tree bytea, branch bytea, node bigint, xid bigint);
CREATE FUNCTION audit_remove() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 INSERT INTO removed VALUES(TG_TABLE_NAME,OLD.tree_id,OLD.branch_id,(to_jsonb(OLD)->>'node_id')::bigint,txid_current());
 RETURN OLD;
END $$;
CREATE TRIGGER tree_remove AFTER DELETE ON history_tree FOR EACH ROW EXECUTE FUNCTION audit_remove();
CREATE TRIGGER node_remove AFTER DELETE ON history_node FOR EACH ROW EXECUTE FUNCTION audit_remove();
CREATE TABLE expected_tree AS TABLE history_tree WITH NO DATA;
CREATE TABLE expected_node AS TABLE history_node WITH NO DATA;
`

// A retired root supplies events 1..4. The live sibling needs 1..3.
// A child committed before deletion additionally needs root event 4 and target events 5..6.
func treeFixture(t *testing.T, ctx context.Context, db *pgx.Conn, fork, late bool) ([]byte, func(), func(string)) {
	t.Helper()
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	exec := func(q string, args ...any) { _, e := db.Exec(ctx, q, args...); require.NoError(t, e) }
	exec("TRUNCATE history_tree,history_node,expected_node,expected_tree,removed")
	serializer := serialization.NewSerializer()
	factory := store.NewFactory(config.SQL{PluginName: "postgres12", DatabaseName: "temporal_scanner_orphans", User: "temporal", Password: "temporal", ConnectAddr: "127.0.0.1:5432", ConnectProtocol: "tcp", MaxConns: 4, MaxIdleConns: 4}, resolver.NewNoopResolver(), "active", log.NewNoopLogger(), metrics.NoopMetricsHandler, serializer)
	t.Cleanup(factory.Close)
	sql, e := factory.NewExecutionStore()
	require.NoError(t, e)
	manager := persistence.NewExecutionManager(sql, serializer, nil, log.NewNoopLogger(), dynamicconfig.GetIntPropertyFn(4<<20), dynamicconfig.GetBoolPropertyFn(false))
	t.Cleanup(manager.Close)
	shard := common.WorkflowIDToHistoryShard("ns", "row-100", 4)
	tree, root, target, sibling, outside := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	nodes := func(tr, b uuid.UUID, first, last, version int64) {
		for i := first; i <= last; i++ {
			blob, e := serializer.SerializeEvents([]*hist.HistoryEvent{{EventId: i, Version: version, TaskId: version*100 + i}})
			require.NoError(t, e)
			exec("INSERT INTO history_node(shard_id,tree_id,branch_id,node_id,txn_id,prev_txn_id,data,data_encoding) VALUES($1,$2,$3,$4,$5,$6,$7,'Proto3')", shard, tr[:], b[:], i, -i, i-1, blob.Data)
		}
	}
	branch := func(tr, b uuid.UUID, begin int64) []byte {
		info := &p.HistoryBranch{TreeId: tr.String(), BranchId: b.String()}
		if begin > 1 {
			info.Ancestors = []*p.HistoryBranchRange{{BranchId: root.String(), BeginNodeId: 1, EndNodeId: begin}}
		}
		raw, e := proto.Marshal(info)
		require.NoError(t, e)
		meta, e := proto.Marshal(&p.HistoryTreeInfo{BranchInfo: info, BranchToken: raw, Info: "ns:fixture:run"})
		require.NoError(t, e)
		exec("INSERT INTO history_tree VALUES($1,$2,$3,$4,'Proto3')", shard, tr[:], b[:], meta)
		return raw
	}
	token := branch(tree, target, 5)
	live := branch(tree, sibling, 4)
	sentinel := branch(outside, target, 1)
	nodes(tree, root, 1, 4, 1)
	nodes(tree, target, 5, 8, 2)
	nodes(tree, sibling, 4, 8, 3)
	nodes(outside, target, 1, 8, 4)
	var child []byte
	var read func(*testing.T, []byte, []int64)
	childVersions := []int64{1, 1, 1, 1, 2, 2, 5, 5}
	blocked := func() bool {
		var waiting bool
		err := db.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory'
 AND classid=0 AND objid=731982 AND objsubid=1 AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&waiting)
		return err == nil && waiting
	}
	if late {
		exec(`CREATE OR REPLACE FUNCTION hold_cleanup() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN PERFORM pg_advisory_xact_lock(731982); RETURN OLD; END $$;
 CREATE TRIGGER hold_cleanup BEFORE DELETE ON history_tree FOR EACH ROW EXECUTE FUNCTION hold_cleanup();`)
		exec("SELECT pg_advisory_lock(731982)")
		t.Cleanup(func() {
			exec("SELECT pg_advisory_unlock_all()")
			exec("DROP TRIGGER hold_cleanup ON history_tree")
		})
	}
	prepare := func() {
		if late {
			require.Eventually(t, blocked, 4*time.Second, 10*time.Millisecond)
		}
		if fork {
			resp, e := manager.ForkHistoryBranch(ctx, &persistence.ForkHistoryBranchRequest{ShardID: shard, ForkBranchToken: token, ForkNodeID: 7, NewRunID: uuid.NewString(), Info: "ns:child:run"})
			require.NoError(t, e)
			child = resp.NewBranchToken
			info, e := manager.GetHistoryBranchUtil().ParseHistoryBranchInfo(child)
			require.NoError(t, e)
			require.Len(t, info.Ancestors, 2)
			nodes(tree, uuid.MustParse(info.BranchId), 7, 8, 5)
			read(t, child, childVersions)
		}
		exec("INSERT INTO expected_tree SELECT * FROM history_tree WHERE NOT (tree_id=$1 AND branch_id=$2)", tree[:], target[:])
		exec("INSERT INTO expected_node SELECT * FROM history_node WHERE NOT (tree_id=$1 AND ((branch_id=$2 AND node_id >= $3) OR (branch_id=$4 AND node_id >= $5)))", tree[:], target[:], map[bool]int64{false: 5, true: 7}[fork], root[:], map[bool]int64{false: 4, true: 5}[fork])
		if late {
			require.True(t, blocked())
			t.Log("metadata DELETE blocked through child commit and complete read")
			var released bool
			require.NoError(t, db.QueryRow(ctx, "SELECT pg_advisory_unlock(731982)").Scan(&released))
			require.True(t, released)
		}
	}
	read = func(t *testing.T, tok []byte, versions []int64) {
		req := &persistence.ReadHistoryBranchRequest{ShardID: shard, BranchToken: tok, MinEventID: 1, MaxEventID: 9, PageSize: 100}
		var got []int64
		for page := 0; page < 8; page++ {
			resp, e := manager.ReadHistoryBranch(ctx, req)
			require.NoError(t, e)
			for _, event := range resp.HistoryEvents {
				require.EqualValues(t, len(got)+1, event.EventId)
				require.Equal(t, event.Version*100+event.EventId, event.TaskId)
				got = append(got, event.Version)
			}
			req.NextPageToken = resp.NextPageToken
			if len(req.NextPageToken) == 0 {
				break
			}
		}
		require.Empty(t, req.NextPageToken)
		require.Equal(t, versions, got)
	}
	check := func(stage string) {
		var delta, transactions, trees, deleted int
		e := db.QueryRow(ctx, `SELECT
 (SELECT count(*) FROM ((TABLE history_tree EXCEPT TABLE expected_tree) UNION ALL (TABLE expected_tree EXCEPT TABLE history_tree)) t)+
 (SELECT count(*) FROM ((TABLE history_node EXCEPT TABLE expected_node) UNION ALL (TABLE expected_node EXCEPT TABLE history_node)) n),
 count(distinct xid),count(*) FILTER(WHERE kind='history_tree'),count(*) FILTER(WHERE kind='history_node') FROM removed`).Scan(&delta, &transactions, &trees, &deleted)
		require.NoError(t, e)
		if late {
			var missing []int64
			require.NoError(t, db.QueryRow(ctx, `SELECT ARRAY(SELECT node_id FROM
 (TABLE expected_node EXCEPT TABLE history_node) d WHERE tree_id=$1 AND
 ((branch_id=$2 AND node_id=4) OR (branch_id=$3 AND node_id IN (5,6))) ORDER BY node_id)`, tree[:], root[:], target[:]).Scan(&missing))
			t.Logf("stage=%s inherited_missing=%v", stage, missing)
			require.Equal(t, delta, len(missing))
		}
		assert.Zero(t, delta)
		require.Equal(t, 1, transactions)
		require.Equal(t, 1, trees)
		assert.Equal(t, map[bool]int{true: 2, false: 5}[fork], deleted)
		read(t, live, []int64{1, 1, 1, 3, 3, 3, 3, 3})
		read(t, sentinel, []int64{4, 4, 4, 4, 4, 4, 4, 4})
		if fork {
			t.Run(stage+"-child", func(t *testing.T) { read(t, child, childVersions) })
		}
		t.Logf("tree stage=%s fork=%t deleted_nodes=%d deleted_branches=%d transactions=%d delta=%d", stage, fork, deleted, trees, transactions, delta)
	}
	return token, prepare, check
}
