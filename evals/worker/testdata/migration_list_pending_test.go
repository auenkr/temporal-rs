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
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/service/history/queues"
	historytasks "go.temporal.io/server/service/history/tasks"
	"google.golang.org/protobuf/proto"
)

func checkPendingVisibility(t *testing.T, ctx context.Context, c *cluster.Cluster, api ws.WorkflowServiceClient, ns, frontend, source string, wait func(int64)) {
	t.Helper()
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.True(t, strings.HasPrefix(ns, "evals-migration-"))
	require.Contains(t, []string{cluster.Go, cluster.Rust}, frontend)
	checkpoint := os.Getenv("LIST_CHECKPOINT_TARGET")
	connect := func(db string) *pgx.Conn {
		cfg, err := pgx.ParseConfig("host=127.0.0.1 port=5432 user=temporal sslmode=disable")
		require.NoError(t, err)
		cfg.Database, cfg.Password = db, os.Getenv("SQL_PASSWORD")
		if checkpoint != "" {
			cfg.RuntimeParams["default_transaction_read_only"] = "on"
		}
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
	if checkpoint != "" {
		require.True(t, terminal && preack)
		require.Contains(t, []string{cluster.Go, cluster.Rust}, checkpoint)
		target = checkpoint
	}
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
	if checkpoint == "" {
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

	tracked := map[string]visibilityCheckpointTask{}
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
		rows, err := store.Query(ctx, "SELECT shard_id, task_id, data FROM visibility_tasks")
		require.NoError(t, err)
		defer rows.Close()
		found := map[string]int64{}
		for rows.Next() {
			var shard int32
			var key int64
			var data []byte
			require.NoError(t, rows.Scan(&shard, &key, &data))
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
			if previous, ok := tracked[task.RunId]; ok {
				require.Equal(t, previous.shard, shard)
				require.True(t, proto.Equal(previous.task, &task))
			} else {
				tracked[task.RunId] = visibilityCheckpointTask{shard, &task}
			}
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
		if checkpoint != "" {
			require.NoError(t, vis.QueryRow(ctx, "SELECT jsonb_agg(jsonb_build_array(v, v.xmin::text, v.ctid::text) ORDER BY run_id)::text FROM executions_visibility v").Scan(&records))
			return records
		}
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
	if checkpoint != "" {
		for _, task := range tracked {
			acked, present, high := task.observe(t, ctx, store)
			require.False(t, acked)
			require.True(t, present)
			t.Logf("before takeover shard=%d task=%d high=%d acked=false present=true", task.shard, task.task.TaskId, high)
		}
		require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("EVAL_VISIBILITY_ACK_DIR"), "successor"), nil, 0600))
	}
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
		if checkpoint != "" {
			return
		}
		var writes int64
		require.NoError(t, vis.QueryRow(ctx, "SELECT last_value FROM eval_writes").Scan(&writes))
		require.Equal(t, int64(expectedWrites), writes)
	}
	check()
	time.Sleep(5 * time.Second)
	check()
	if preack {
		require.Equal(t, committed, snapshot())
		if checkpoint != "" {
			restart := os.Getenv("LIST_RESTART_AFTER_CLEANUP") == "1"
			if restart {
				gap := waitVisibilityCleanupGap(t, ctx, store, tracked, 2)
				require.NoError(t, c.CrashService("history"))
				for run, task := range tracked {
					acked, present, high := task.observe(t, ctx, store)
					require.False(t, present)
					if gap[run] {
						require.False(t, acked, "missed pre-ack gap for %s", run)
					}
					t.Logf("second crash run=%s shard=%d task=%d high=%d acked=%t present=false", run, task.shard, task.task.TaskId, high, acked)
				}
				require.Equal(t, committed, snapshot())
				require.NoError(t, c.StartStoppedHistory(ctx, target))
				recovered := c.PIDs()
				require.NotEqual(t, before["history"], recovered["history"])
				require.NotEqual(t, after["history"], recovered["history"])
				require.Equal(t, before["frontend"], recovered["frontend"])
				require.Equal(t, before["matching"], recovered["matching"])
				after = recovered
				for id, run := range seeds {
					d, err := api.DescribeActivityExecution(ctx, &ws.DescribeActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run})
					require.NoError(t, err)
					require.Equal(t, want[run], d.GetInfo().GetStatus())
					require.Equal(t, run, listChasmRoot(t, ctx, nsID, id))
				}
				check()
				require.Equal(t, committed, snapshot())
			}
			// The default shard update minimum is five minutes. Keep the
			// original RPC deadlines and observe natural persistence separately.
			observe, cancel := context.WithTimeout(t.Context(), 7*time.Minute)
			defer cancel()
			waitVisibilityCheckpoint(t, observe, store, tracked, 2)
			require.Equal(t, after["history"], c.PIDs()["history"])
			var final string
			require.NoError(t, vis.QueryRow(observe, "SELECT jsonb_agg(jsonb_build_array(v, v.xmin::text, v.ctid::text) ORDER BY run_id)::text FROM executions_visibility v").Scan(&final))
			require.Equal(t, committed, final)
			if restart {
				_, err := verifiedExecutable(after["history"], target)
				require.NoError(t, err)
				for run, key := range tasks {
					path := filepath.Join(os.Getenv("EVAL_VISIBILITY_ACK_DIR"), fmt.Sprintf("%d-%s-%d", after["history"], run, key))
					_, err := os.Stat(path)
					require.ErrorIs(t, err, os.ErrNotExist, "unexpected second replay %s", path)
				}
				t.Logf("verified second restart frontend=%s from=%s to=%s acked=2 removed=2", frontend, source, target)
			}
			t.Logf("verified checkpoint frontend=%s from=%s to=%s acked=2 removed=2", frontend, source, target)
			return
		}
		t.Logf("verified preack replay frontend=%s from=%s to=%s replayed=2 writes=2", frontend, source, target)
	}
	t.Logf("verified pending visibility frontend=%s from=%s to=%s writes=%d terminal=%t", frontend, source, target, expectedWrites, terminal)
}

type visibilityCheckpointTask struct {
	shard int32
	task  *persistence.VisibilityTaskInfo
}

// Read both facts in one PostgreSQL statement. Queue cleanup and persistence
// of a shard's reader scopes need not occur at the same time.
func (v visibilityCheckpointTask) observe(t *testing.T, ctx context.Context, db *pgx.Conn) (bool, bool, int64) {
	t.Helper()
	var blob []byte
	var present bool
	err := db.QueryRow(ctx, `SELECT s.data, EXISTS (
  SELECT 1 FROM visibility_tasks q WHERE q.shard_id=s.shard_id AND q.task_id=$2
) FROM shards s WHERE s.shard_id=$1`, v.shard, v.task.TaskId).Scan(&blob, &present)
	require.NoError(t, err)
	var shard persistence.ShardInfo
	require.NoError(t, proto.Unmarshal(blob, &shard))
	queue := shard.GetQueueStates()[int32(historytasks.CategoryVisibility.ID())]
	if queue.GetExclusiveReaderHighWatermark() == nil {
		return false, present, 0
	}
	task := &historytasks.ChasmTask{
		WorkflowKey: definition.NewWorkflowKey(v.task.NamespaceId, v.task.WorkflowId, v.task.RunId),
		TaskID:      v.task.TaskId,
		Category:    historytasks.CategoryVisibility,
		Info:        v.task.GetChasmTaskInfo(),
	}
	return queues.IsTaskAcked(task, queue), present, queue.GetExclusiveReaderHighWatermark().GetTaskId()
}

// Do not use an elapsed-time guess. The first checkpoint can also flush a
// shard, so only claim the gap for runs still unacknowledged after cleanup.
func waitVisibilityCleanupGap(t *testing.T, ctx context.Context, db *pgx.Conn, tracked map[string]visibilityCheckpointTask, expected int) map[string]bool {
	t.Helper()
	require.Len(t, tracked, expected)
	start := time.Now()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		gap := map[string]bool{}
		removed := 0
		for run, task := range tracked {
			acked, present, _ := task.observe(t, ctx, db)
			if !present {
				removed++
				if !acked {
					gap[run] = true
				}
			}
		}
		if removed == len(tracked) {
			require.NotEmpty(t, gap, "cleanup and durable checkpoint already coincided")
			t.Logf("natural cleanup elapsed=%s removed=%d unacknowledged=%v", time.Since(start), removed, gap)
			return gap
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for natural task removal: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}

func waitVisibilityCheckpoint(t *testing.T, ctx context.Context, db *pgx.Conn, tracked map[string]visibilityCheckpointTask, expected int) {
	t.Helper()
	require.Len(t, tracked, expected)
	start := time.Now()
	last := map[string]string{}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		complete := true
		for run, task := range tracked {
			acked, present, high := task.observe(t, ctx, db)
			state := fmt.Sprintf("shard=%d task=%d high=%d acked=%t present=%t", task.shard, task.task.TaskId, high, acked, present)
			if state != last[run] {
				t.Logf("checkpoint elapsed=%s run=%s %s", time.Since(start).Round(time.Second), run, state)
				last[run] = state
			}
			complete = complete && acked && !present
		}
		if complete {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("checkpoint observation ended: %v, last states %v", ctx.Err(), last)
		case <-ticker.C:
		}
	}
}
