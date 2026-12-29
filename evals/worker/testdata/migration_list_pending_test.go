package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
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
	terminal := os.Getenv("LIST_PENDING_TERMINAL") == "1"
	preack := os.Getenv("LIST_VISIBILITY_PREACK") == "1"
	seeds := map[string]string{}
	initial := map[string]int64{}
	stamps := map[string][2]time.Time{}
	want := map[string]enums.ActivityExecutionStatus{}
	expectedWrites := 3
	version := func(id, run string) int64 {
		t.Helper()
		var v int64
		require.NoError(t, vis.QueryRow(ctx, "SELECT _version FROM executions_visibility WHERE namespace_id=$1 AND workflow_id=$2 AND run_id=$3", nsID, id, run).Scan(&v))
		return v
	}
	list := func() *ws.ListActivityExecutionsResponse {
		t.Helper()
		res, err := api.ListActivityExecutions(ctx, &ws.ListActivityExecutionsRequest{
			Namespace: ns, Query: "ActivityType = 'UnpolledListSeed'", PageSize: 10,
		})
		require.NoError(t, err)
		require.Empty(t, res.NextPageToken)
		require.Len(t, res.Executions, 3)
		return res
	}
	if terminal {
		expectedWrites = 2
		seeds = seedListChasm(t, ctx, api, ns, "activity")
		wait(3)
		for _, a := range list().Executions {
			require.Equal(t, seeds[a.ActivityId], a.RunId)
			require.Nil(t, a.CloseTime)
			require.Equal(t, enums.ACTIVITY_EXECUTION_STATUS_RUNNING, a.Status)
			require.NotNil(t, a.ScheduleTime)
			require.NotNil(t, a.ExecutionTime)
			require.False(t, a.ExecutionTime.AsTime().Before(a.ScheduleTime.AsTime()))
			stamps[a.RunId] = [2]time.Time{a.ScheduleTime.AsTime(), a.ExecutionTime.AsTime()}
			initial[a.RunId] = version(a.ActivityId, a.RunId)
			require.Positive(t, initial[a.RunId])
		}
		require.Len(t, initial, 3)
		t.Logf("published running versions=%v", initial)
	}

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
	if preack {
		// Only count row mutations. The source executor holds after a successful commit.
		_, err = vis.Exec(ctx, "DROP TRIGGER eval_gate ON executions_visibility")
		require.NoError(t, err)
	}
	if terminal {
		for id, run := range seeds {
			switch len(want) {
			case 0:
				_, err = api.RequestCancelActivityExecution(ctx, &ws.RequestCancelActivityExecutionRequest{
					Namespace: ns, ActivityId: id, RunId: run, RequestId: uuid.NewString(), Reason: "pending visibility",
				})
				require.NoError(t, err)
				want[run] = enums.ACTIVITY_EXECUTION_STATUS_CANCELED
			case 1:
				_, err = api.TerminateActivityExecution(ctx, &ws.TerminateActivityExecutionRequest{
					Namespace: ns, ActivityId: id, RunId: run, RequestId: uuid.NewString(), Reason: "pending visibility",
				})
				require.NoError(t, err)
				want[run] = enums.ACTIVITY_EXECUTION_STATUS_TERMINATED
			default:
				want[run] = enums.ACTIVITY_EXECUTION_STATUS_RUNNING
			}
			d, err := api.DescribeActivityExecution(ctx, &ws.DescribeActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run})
			require.NoError(t, err)
			require.Equal(t, want[run], d.GetInfo().GetStatus())
			t.Logf("source History run=%s status=%s", run, want[run])
		}
	} else {
		seeds = seedListChasm(t, ctx, api, ns, "activity")
		for _, run := range seeds {
			want[run] = enums.ACTIVITY_EXECUTION_STATUS_RUNNING
		}
	}
	require.Len(t, seeds, 3)
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		if preack {
			var closed int
			require.NoError(check, vis.QueryRow(ctx, "SELECT count(*) FROM executions_visibility WHERE close_time IS NOT NULL").Scan(&closed))
			require.Equal(check, 2, closed)
			return
		}
		var blocked bool
		require.NoError(check, vis.QueryRow(ctx, "SELECT is_called FROM eval_blocked").Scan(&blocked))
		require.True(check, blocked)
	}, 45*time.Second, 250*time.Millisecond)

	pending := func() map[string]int64 {
		t.Helper()
		var count int
		require.NoError(t, vis.QueryRow(ctx, "SELECT count(*) FROM executions_visibility WHERE close_time IS NOT NULL").Scan(&count))
		closed := 0
		if preack {
			closed = 2
		}
		require.Equal(t, closed, count)
		require.NoError(t, vis.QueryRow(ctx, "SELECT count(*) FROM executions_visibility").Scan(&count))
		require.Equal(t, len(initial), count)
		if terminal && !preack {
			for id, run := range seeds {
				require.Equal(t, initial[run], version(id, run))
			}
		}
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
			// Already published tasks may await queue cleanup.
			if terminal && key <= initial[task.RunId] {
				continue
			}
			require.Equal(t, server.TASK_TYPE_CHASM, task.TaskType)
			info := task.GetChasmTaskInfo()
			require.Equal(t, farm.Fingerprint32([]byte("activity.activity")), info.GetArchetypeId())
			require.Equal(t, farm.Fingerprint32([]byte("core.visTask")), info.GetTypeId())
			require.Equal(t, []string{"Visibility"}, info.GetPath())
			var payload persistence.ChasmVisibilityTaskData
			require.NoError(t, proto.Unmarshal(info.GetData().GetData(), &payload))
			require.Positive(t, payload.TransitionCount)
			if terminal {
				require.NotEqual(t, enums.ACTIVITY_EXECUTION_STATUS_RUNNING, want[task.RunId])
				require.Greater(t, payload.TransitionCount, int64(1))
			}
			require.NotContains(t, found, task.RunId)
			found[task.RunId] = key
		}
		require.NoError(t, rows.Err())
		require.Len(t, found, expectedWrites)
		t.Logf("durable visibility tasks=%v published=%d closed=%d", found, count, closed)
		return found
	}
	tasks := pending()
	markers := func(pid int) {
		t.Helper()
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			for run, key := range tasks {
				path := filepath.Join(os.Getenv("EVAL_VISIBILITY_ACK_DIR"), fmt.Sprintf("%d-%s-%d", pid, run, key))
				data, err := os.ReadFile(path)
				require.NoError(check, err)
				require.Equal(check, "committed", string(data))
			}
		}, 45*time.Second, 250*time.Millisecond)
		t.Logf("visibility manager returned success pid=%d tasks=%v", pid, tasks)
	}
	snapshot := func() string {
		t.Helper()
		var records string
		require.NoError(t, vis.QueryRow(ctx, "SELECT jsonb_agg(v ORDER BY run_id)::text FROM executions_visibility v").Scan(&records))
		var writes int64
		require.NoError(t, vis.QueryRow(ctx, "SELECT last_value FROM eval_writes").Scan(&writes))
		require.Equal(t, int64(2), writes)
		return records
	}
	var committed string
	wait(int64(len(initial)))
	if preack {
		markers(before["history"])
		for _, a := range list().Executions {
			require.Equal(t, want[a.RunId], a.Status)
			if a.CloseTime != nil {
				require.Equal(t, tasks[a.RunId], version(a.ActivityId, a.RunId))
			}
		}
		committed = snapshot()
		t.Log("two terminal updates committed while source executors held before acknowledgement")
	} else if terminal {
		for _, a := range list().Executions {
			require.Equal(t, enums.ACTIVITY_EXECUTION_STATUS_RUNNING, a.Status)
		}
	}
	require.NoError(t, c.CrashService("history"))
	require.Equal(t, tasks, pending())
	if preack {
		require.Equal(t, committed, snapshot())
	} else {
		_, err = vis.Exec(ctx, "DROP TRIGGER eval_gate ON executions_visibility")
		require.NoError(t, err)
	}
	require.NoError(t, c.StartStoppedHistory(ctx, target))
	after := c.PIDs()
	require.NotEqual(t, before["history"], after["history"])
	require.Equal(t, before["frontend"], after["frontend"])
	require.Equal(t, before["matching"], after["matching"])
	if preack {
		markers(after["history"])
		require.Equal(t, committed, snapshot())
	}
	wait(3)
	if terminal {
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			var closed int
			require.NoError(check, vis.QueryRow(ctx, "SELECT count(*) FROM executions_visibility WHERE close_time IS NOT NULL").Scan(&closed))
			require.Equal(check, 2, closed)
		}, 45*time.Second, 250*time.Millisecond)
	}
	check := func() {
		t.Helper()
		seen := map[string]string{}
		for _, a := range list().Executions {
			require.Equal(t, want[a.RunId], a.Status)
			require.Equal(t, a.Status == enums.ACTIVITY_EXECUTION_STATUS_RUNNING, a.CloseTime == nil)
			seen[a.ActivityId] = a.RunId
			expected := tasks[a.RunId]
			if terminal {
				require.Equal(t, stamps[a.RunId], [2]time.Time{a.ScheduleTime.AsTime(), a.ExecutionTime.AsTime()})
				if a.CloseTime == nil {
					expected = initial[a.RunId]
				} else {
					require.False(t, a.CloseTime.AsTime().Before(a.ExecutionTime.AsTime()))
				}
			}
			require.Equal(t, expected, version(a.ActivityId, a.RunId))
		}
		require.Equal(t, seeds, seen)
		var writes int64
		require.NoError(t, vis.QueryRow(ctx, "SELECT last_value FROM eval_writes").Scan(&writes))
		require.Equal(t, int64(expectedWrites), writes)
	}
	check()
	time.Sleep(5 * time.Second)
	check()
	if preack {
		require.Equal(t, committed, snapshot())
		t.Logf("verified preack replay frontend=%s from=%s to=%s replayed=2 writes=2", frontend, source, target)
	}
	t.Logf("verified pending visibility frontend=%s from=%s to=%s writes=%d terminal=%t", frontend, source, target, expectedWrites, terminal)
}
