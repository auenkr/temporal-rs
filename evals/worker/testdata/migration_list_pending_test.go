package main

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/dgryski/go-farm"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	server "go.temporal.io/server/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

func checkPendingVisibility(t *testing.T, ctx context.Context, c *cluster.Cluster, api ws.WorkflowServiceClient, ns, frontend, source string, wait func(int64)) {
	t.Helper()
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.True(t, strings.HasPrefix(ns, "evals-migration-"))
	require.Contains(t, []string{cluster.Go, cluster.Rust}, frontend)
	connect := func(db string) *pgx.Conn {
		cfg, err := pgx.ParseConfig("host=127.0.0.1 port=5432 user=temporal sslmode=disable")
		require.NoError(t, err)
		cfg.Database, cfg.Password = db, os.Getenv("SQL_PASSWORD")
		conn, err := pgx.ConnectConfig(ctx, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close(context.Background()) })
		return conn
	}
	store := connect("temporal_list_" + frontend)
	vis := connect("temporal_visibility_list_" + frontend)
	desc, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	require.Equal(t, enums.NAMESPACE_STATE_REGISTERED, desc.NamespaceInfo.State)
	nsID := desc.NamespaceInfo.Id
	require.NotEmpty(t, nsID)
	target := cluster.Rust
	if source == cluster.Rust {
		target = cluster.Go
	}
	before := c.PIDs()
	_, err = verifiedExecutable(before["history"], source)
	require.NoError(t, err)

	// A rejected statement cannot publish. Sequences survive rollback, so
	// the first counter proves the source really reached the write boundary.
	_, err = vis.Exec(ctx, `CREATE SEQUENCE eval_blocked;
CREATE SEQUENCE eval_writes;
CREATE FUNCTION eval_visibility_gate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM nextval('eval_blocked');
  RAISE EXCEPTION 'disposable pre-publication barrier' USING ERRCODE = '55P03';
END $$;
CREATE FUNCTION eval_visibility_write() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM nextval('eval_writes');
  RETURN NEW;
END $$;
CREATE TRIGGER eval_gate BEFORE INSERT OR UPDATE ON executions_visibility
FOR EACH ROW EXECUTE FUNCTION eval_visibility_gate();
CREATE TRIGGER eval_write AFTER INSERT OR UPDATE ON executions_visibility
FOR EACH ROW EXECUTE FUNCTION eval_visibility_write();`)
	require.NoError(t, err)
	seeds := seedListChasm(t, ctx, api, ns, "activity")
	require.Len(t, seeds, 3)
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		var blocked bool
		require.NoError(check, vis.QueryRow(ctx, "SELECT is_called FROM eval_blocked").Scan(&blocked))
		require.True(check, blocked)
	}, 45*time.Second, 250*time.Millisecond)

	pending := func() map[string]int64 {
		t.Helper()
		var count int
		require.NoError(t, vis.QueryRow(ctx, "SELECT count(*) FROM executions_visibility").Scan(&count))
		require.Zero(t, count)
		rows, err := store.Query(ctx, "SELECT task_id, data FROM visibility_tasks")
		require.NoError(t, err)
		defer rows.Close()
		found := map[string]int64{}
		for rows.Next() {
			var key int64
			var data []byte
			require.NoError(t, rows.Scan(&key, &data))
			var task persistence.VisibilityTaskInfo
			require.NoError(t, proto.Unmarshal(data, &task))
			if task.NamespaceId != nsID {
				continue
			}
			require.Contains(t, seeds, task.WorkflowId)
			require.Equal(t, seeds[task.WorkflowId], task.RunId)
			require.Positive(t, key)
			require.Equal(t, key, task.TaskId)
			require.Equal(t, server.TASK_TYPE_CHASM, task.TaskType)
			info := task.GetChasmTaskInfo()
			require.Equal(t, farm.Fingerprint32([]byte("activity.activity")), info.GetArchetypeId())
			require.Equal(t, farm.Fingerprint32([]byte("core.visTask")), info.GetTypeId())
			require.Equal(t, []string{"Visibility"}, info.GetPath())
			var payload persistence.ChasmVisibilityTaskData
			require.NoError(t, proto.Unmarshal(info.GetData().GetData(), &payload))
			require.Positive(t, payload.TransitionCount)
			require.NotContains(t, found, task.RunId)
			found[task.RunId] = key
		}
		require.NoError(t, rows.Err())
		require.Len(t, found, 3)
		t.Logf("durable visibility tasks=%v published=0", found)
		return found
	}
	tasks := pending()
	wait(0)
	require.NoError(t, c.CrashService("history"))
	require.Equal(t, tasks, pending())
	_, err = vis.Exec(ctx, "DROP TRIGGER eval_gate ON executions_visibility")
	require.NoError(t, err)
	require.NoError(t, c.StartStoppedHistory(ctx, target))
	after := c.PIDs()
	require.NotEqual(t, before["history"], after["history"])
	require.Equal(t, before["frontend"], after["frontend"])
	require.Equal(t, before["matching"], after["matching"])
	wait(3)
	check := func() {
		t.Helper()
		res, err := api.ListActivityExecutions(ctx, &ws.ListActivityExecutionsRequest{
			Namespace: ns, Query: "ActivityType = 'UnpolledListSeed'", PageSize: 10,
		})
		require.NoError(t, err)
		require.Empty(t, res.NextPageToken)
		require.Len(t, res.Executions, 3)
		seen := map[string]string{}
		for _, a := range res.Executions {
			require.Equal(t, enums.ACTIVITY_EXECUTION_STATUS_RUNNING, a.Status)
			require.Nil(t, a.CloseTime)
			seen[a.ActivityId] = a.RunId
			var version int64
			require.NoError(t, vis.QueryRow(ctx, "SELECT _version FROM executions_visibility WHERE namespace_id=$1 AND workflow_id=$2 AND run_id=$3", nsID, a.ActivityId, a.RunId).Scan(&version))
			require.Equal(t, tasks[a.RunId], version)
		}
		require.Equal(t, seeds, seen)
		var writes int64
		require.NoError(t, vis.QueryRow(ctx, "SELECT last_value FROM eval_writes").Scan(&writes))
		require.Equal(t, int64(3), writes)
	}
	check()
	time.Sleep(5 * time.Second)
	check()
	t.Logf("verified pending visibility frontend=%s from=%s to=%s writes=3", frontend, source, target)
}
