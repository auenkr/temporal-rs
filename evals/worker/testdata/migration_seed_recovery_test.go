package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	clockpb "go.temporal.io/server/api/clock/v1"
	enumspb "go.temporal.io/server/api/enums/v1"
	persist "go.temporal.io/server/api/persistence/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/service/worker/migration"
	"google.golang.org/protobuf/proto"
)

func seedRecoveryDriver(ctx workflow.Context, ns string) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:           primitives.MigrationShardedActivityTQ,
		StartToCloseTimeout: 30 * time.Second, HeartbeatTimeout: 4 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Second, MaximumAttempts: 2},
	})
	return workflow.ExecuteActivity(ctx, seedMethod, migration.TaskQueueUserDataReplicationParamsWithNamespace{
		Namespace: ns, TaskQueueUserDataReplicationParams: migration.TaskQueueUserDataReplicationParams{PageSize: 2, RPS: 1},
	}).Get(ctx, nil)
}

func seedSequence(t *testing.T, ctx context.Context, db *pgx.Conn, base int64, id, label string) string {
	t.Helper()
	rows, err := db.Query(ctx, "SELECT message_id, message_payload FROM queue WHERE queue_type=1 AND message_id>$1 ORDER BY message_id", base)
	require.NoError(t, err)
	defer rows.Close()
	var sequence string
	for rows.Next() {
		var messageID int64
		var raw []byte
		require.NoError(t, rows.Scan(&messageID, &raw))
		require.Equal(t, base+int64(len(sequence))+1, messageID)
		var task replication.ReplicationTask
		require.NoError(t, proto.Unmarshal(raw, &task))
		require.Equal(t, enumspb.REPLICATION_TASK_TYPE_TASK_QUEUE_USER_DATA, task.TaskType)
		require.NotNil(t, task.VisibilityTime)
		a := task.GetTaskQueueUserDataAttributes()
		require.NotNil(t, a)
		require.Equal(t, id, a.NamespaceId)
		suffix := strings.TrimPrefix(a.TaskQueueName, "migration-seed-")
		require.Len(t, suffix, 1)
		require.Contains(t, "abcde", suffix)
		i := int64(suffix[0] - 'a')
		want := &persist.TaskQueueUserData{Clock: &clockpb.HybridLogicalClock{WallClock: 100 + i, Version: int32(i + 1), ClusterId: 1}}
		require.True(t, proto.Equal(want, a.UserData))
		sequence += suffix
		require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("%s-%d.pb", label, messageID)), raw, 0600))
	}
	require.NoError(t, rows.Err())
	return sequence
}

func recoverMigrationSeed(t *testing.T, ctx context.Context, db *pgx.Conn, c *cluster.Cluster, impl map[string]string, serviceEnv map[string][]string, cli client.Client, ns, id, driverQueue, owner string, read func(client.WorkflowRun) []*history.HistoryEvent) {
	t.Helper()
	require.Equal(t, "temporal_glive_rust", os.Getenv("DBNAME"))
	require.Equal(t, "evals-migration-"+uuid.MustParse(strings.TrimPrefix(ns, "evals-migration-")).String(), ns)
	nsID := uuid.MustParse(id)
	for i := 3; i < 5; i++ {
		data := &persist.TaskQueueUserData{Clock: &clockpb.HybridLogicalClock{WallClock: 100 + int64(i), Version: int32(i + 1), ClusterId: 1}}
		raw, err := proto.Marshal(data)
		require.NoError(t, err)
		_, err = db.Exec(ctx, "INSERT INTO task_queue_user_data(namespace_id,task_queue_name,data,data_encoding,version) VALUES ($1,$2,$3,'Proto3',1)", nsID[:], fmt.Sprintf("migration-seed-%c", 'a'+i), raw)
		require.NoError(t, err)
	}
	peers := c.PIDs()
	start := func(kind, port string) int {
		t.Helper()
		impl["worker"] = kind
		serviceEnv["worker"] = []string{"DB_PORT=" + port, "EVALS_SEED_WORKER_NAMESPACE=" + ns}
		require.NoError(t, c.StartService(ctx, "worker"))
		pids := c.PIDs()
		for _, peer := range []string{"frontend", "history", "matching"} {
			require.Equal(t, peers[peer], pids[peer])
		}
		path, err := verifiedExecutable(pids["worker"], kind)
		require.NoError(t, err)
		t.Logf("seed recovery pid=%d exe=%s", pids["worker"], path)
		return pids["worker"]
	}
	var traces []string
	for _, fault := range []string{"partial", "lost-ack"} {
		var control string
		for _, pair := range [][2]string{{cluster.Go, cluster.Go}, {cluster.Go, cluster.Rust}, {cluster.Rust, cluster.Go}} {
			label := fault + "-" + pair[0] + "-" + pair[1]
			t.Logf("starting %s", label)
			var base int64
			require.NoError(t, db.QueryRow(ctx, "SELECT max(message_id) FROM queue WHERE queue_type=1").Scan(&base))
			_, err := db.Exec(ctx, fmt.Sprintf(`CREATE OR REPLACE FUNCTION mark_seed_insert() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN IF NEW.queue_type=1 AND NEW.message_id=%d THEN RAISE WARNING 'evals-seed-fourth-insert'; END IF; RETURN NEW; END; $$;
			CREATE TRIGGER seed_insert AFTER INSERT ON queue FOR EACH ROW EXECUTE FUNCTION mark_seed_insert()`, base+4))
			require.NoError(t, err)
			port, hit, stop := seedFault(t, ctx, fault == "lost-ack")
			first := start(pair[0], port)
			run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: driverQueue, WorkflowExecutionTimeout: 90 * time.Second}, seedRecoveryDriver, ns)
			require.NoError(t, err)
			select {
			case tag := <-hit:
				t.Logf("%s withheld %s", label, tag)
			case <-time.After(25 * time.Second):
				d, _ := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
				t.Fatalf("%s did not reach insert barrier: %v", label, d.GetPendingActivities())
			}
			var heartbeat []byte
			require.Eventually(t, func() bool {
				d, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
				if err != nil || len(d.PendingActivities) != 1 {
					return false
				}
				a := d.PendingActivities[0]
				if a.Attempt != 1 || a.LastWorkerIdentity != owner || len(a.HeartbeatDetails.GetPayloads()) != 1 {
					return false
				}
				heartbeat = a.HeartbeatDetails.Payloads[0].Data
				var p struct {
					NextPageToken []byte
					IndexInPage   int
				}
				return json.Unmarshal(heartbeat, &p) == nil && p.IndexInPage == 1 && string(p.NextPageToken) == `{"LastTaskQueueName":"migration-seed-b"}`
			}, 6*time.Second, 80*time.Millisecond, "%s checkpoint", label)
			require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), label+"-heartbeat.json"), heartbeat, 0600))
			killed, err := c.CrashCanaryService("worker")
			require.NoError(t, err)
			require.Equal(t, first, killed)
			stop()
			before := seedSequence(t, ctx, db, base, id, label+"-before")
			wantBefore, wantAfter := "abc", "abcde"
			if fault == "lost-ack" {
				wantBefore, wantAfter = "abcd", "abcdde"
			}
			require.Equal(t, wantBefore, before)
			_, err = db.Exec(ctx, "DROP TRIGGER seed_insert ON queue")
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				d, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
				if err != nil || len(d.PendingActivities) != 1 {
					return false
				}
				a := d.PendingActivities[0]
				return a.Attempt == 2 && a.State == enums.PENDING_ACTIVITY_STATE_SCHEDULED && a.LastFailure.GetTimeoutFailureInfo().GetTimeoutType() == enums.TIMEOUT_TYPE_HEARTBEAT
			}, 20*time.Second, 150*time.Millisecond, "%s heartbeat retry", label)
			second := start(pair[1], "5432")
			require.NotEqual(t, first, second)
			require.NoError(t, run.Get(ctx, nil))
			var scheduled, started, completed int64
			for _, e := range read(run) {
				require.Nil(t, e.GetActivityTaskFailedEventAttributes())
				require.Nil(t, e.GetActivityTaskTimedOutEventAttributes())
				if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
					require.Zero(t, scheduled)
					require.Equal(t, seedMethod, a.ActivityType.Name)
					require.Equal(t, primitives.MigrationShardedActivityTQ, a.TaskQueue.Name)
					scheduled = e.EventId
				}
				if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
					require.Zero(t, started)
					require.Equal(t, scheduled, a.ScheduledEventId)
					require.EqualValues(t, 2, a.Attempt)
					require.Equal(t, owner, a.Identity)
					started = e.EventId
				}
				if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
					require.Zero(t, completed)
					require.Equal(t, scheduled, a.ScheduledEventId)
					require.Equal(t, started, a.StartedEventId)
					require.Equal(t, owner, a.Identity)
					completed = e.EventId
				}
			}
			require.Positive(t, scheduled)
			require.Greater(t, started, scheduled)
			require.Greater(t, completed, started)
			require.NoError(t, c.StopService("worker"))
			after := seedSequence(t, ctx, db, base, id, label+"-after")
			require.Equal(t, wantAfter, after)
			trace := before + "->" + after
			if control == "" {
				control = trace
			}
			require.Equal(t, control, trace)
			traces = append(traces, label+" "+trace)
			t.Logf("verified %s run=%s pids=%d,%d %s", label, run.GetRunID(), first, second, trace)
		}
	}
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "recovery.trace"), []byte(strings.Join(traces, "\n")+"\n"), 0600))
}
