package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

// The caller has verified disposable loopback databases and A's two poll kinds.
func interruptParent(t *testing.T, ctx context.Context, c *cluster.Cluster, cli client.Client, ns, dir, queue, a, b string) func() {
	t.Helper()
	const processor = "temporal-sys-parent-close-policy-workflow"
	db, err := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/"+os.Getenv("DBNAME")+"?sslmode=disable")
	require.NoError(t, err)
	t.Cleanup(func() { db.Close(context.Background()) })
	info, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	// Legacy requests without a parent allow standalone targets. No application worker polls them.
	var targets []client.WorkflowRun
	var details []map[string]any
	for range 3 {
		target, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: "unpolled"}, "target")
		require.NoError(t, err)
		targets = append(targets, target)
		details = append(details, map[string]any{"Namespace": ns, "NamespaceID": info.NamespaceInfo.Id, "WorkflowID": target.GetID(), "RunID": target.GetRunID(), "Policy": 1})
	}
	tx, err := db.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	var id string
	require.NoError(t, tx.QueryRow(ctx, "SELECT workflow_id FROM executions WHERE run_id=uuid_send($1::text::uuid) FOR UPDATE", targets[1].GetRunID()).Scan(&id))
	require.Equal(t, targets[1].GetID(), id)
	run, err := cli.SignalWithStartWorkflow(ctx, uuid.NewString(), "ParentClosePolicyProcessorChannelName", map[string]any{"Executions": details}, client.StartWorkflowOptions{TaskQueue: queue}, processor)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var blocked bool
		err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE datname=current_database() AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))").Scan(&blocked)
		return err == nil && blocked
	}, 30*time.Second, 20*time.Millisecond)
	d, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
	require.NoError(t, err)
	require.Len(t, d.PendingActivities, 1)
	p := d.PendingActivities[0]
	require.Equal(t, enums.PENDING_ACTIVITY_STATE_STARTED, p.State)
	require.Equal(t, a, p.LastWorkerIdentity)
	require.EqualValues(t, 1, p.Attempt)
	var raw []byte
	var schedule int64
	require.NoError(t, tx.QueryRow(ctx, "SELECT schedule_id,data FROM activity_info_maps WHERE run_id=uuid_send($1::text::uuid)", run.GetRunID()).Scan(&schedule, &raw))
	var activity persistence.ActivityInfo
	require.NoError(t, proto.Unmarshal(raw, &activity))
	require.EqualValues(t, 6, schedule)
	require.EqualValues(t, 1, activity.Attempt)
	require.Equal(t, a, activity.StartedIdentity)
	require.NotNil(t, activity.StartedTime)
	require.Equal(t, p.ActivityId, activity.ActivityId)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "attempt-one.pb"), raw, 0600))
	next := func(i int) int64 {
		var n int64
		require.NoError(t, tx.QueryRow(ctx, "SELECT next_event_id FROM executions WHERE run_id=uuid_send($1::text::uuid)", targets[i].GetRunID()).Scan(&n))
		return n
	}
	require.EqualValues(t, 4, next(0))
	require.EqualValues(t, 3, next(1))
	require.EqualValues(t, 3, next(2))
	require.NoError(t, c.CrashService("worker"))
	require.NoError(t, tx.Rollback(ctx))
	t.Logf("run=%s phase=killed owner=%s attempt=1 scheduled=%d committed=1 blocked=1 untouched=1", run.GetRunID(), a, schedule)
	return func() {
		require.NoError(t, run.Get(ctx, nil))
		read := func(r client.WorkflowRun) []*history.HistoryEvent {
			it := cli.GetWorkflowHistory(ctx, r.GetID(), r.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			h := &history.History{}
			for it.HasNext() {
				e, err := it.Next()
				require.NoError(t, err)
				require.EqualValues(t, len(h.Events)+1, e.EventId)
				h.Events = append(h.Events, e)
			}
			data, err := proto.Marshal(h)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, r.GetRunID()+".pb"), data, 0600))
			var n, pending int64
			require.NoError(t, db.QueryRow(ctx, "SELECT next_event_id,(SELECT count(*) FROM activity_info_maps WHERE run_id=e.run_id) FROM executions e WHERE run_id=uuid_send($1::text::uuid)", r.GetRunID()).Scan(&n, &pending))
			require.EqualValues(t, len(h.Events)+1, n)
			require.Zero(t, pending)
			return h.Events
		}
		h := read(run)
		require.Len(t, h, 12)
		require.Equal(t, a, h[3].GetWorkflowTaskStartedEventAttributes().GetIdentity())
		require.Equal(t, a, h[4].GetWorkflowTaskCompletedEventAttributes().GetIdentity())
		require.Equal(t, p.ActivityId, h[5].GetActivityTaskScheduledEventAttributes().GetActivityId())
		start := h[6].GetActivityTaskStartedEventAttributes()
		require.Equal(t, schedule, start.GetScheduledEventId())
		require.Equal(t, b, start.Identity)
		require.EqualValues(t, 2, start.Attempt)
		require.Equal(t, enums.TIMEOUT_TYPE_START_TO_CLOSE, start.LastFailure.GetTimeoutFailureInfo().GetTimeoutType())
		done := h[7].GetActivityTaskCompletedEventAttributes()
		require.Equal(t, schedule, done.GetScheduledEventId())
		require.Equal(t, b, done.GetIdentity())
		require.Equal(t, h[6].EventId, done.StartedEventId)
		require.Equal(t, b, h[9].GetWorkflowTaskStartedEventAttributes().GetIdentity())
		require.Equal(t, b, h[10].GetWorkflowTaskCompletedEventAttributes().GetIdentity())
		require.Equal(t, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, h[11].EventType)
		for i, target := range targets {
			events := read(target)
			require.Len(t, events, 3)
			end := events[2].GetWorkflowExecutionTerminatedEventAttributes()
			require.Equal(t, processor, end.GetIdentity())
			require.Equal(t, "by parent close policy", end.Reason)
			if i == 2 {
				require.False(t, events[2].EventTime.AsTime().Before(h[6].EventTime.AsTime()))
			}
			t.Logf("target=%d run=%s termination=%s", i, target.GetRunID(), events[2].EventTime.AsTime())
		}
		t.Logf("run=%s phase=recovered owner=%s attempt=2 scheduled=%d cause=StartToClose terminated=3 events=12", run.GetRunID(), b, schedule)
	}
}
