package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
)

func TestScannerInFlight(t *testing.T) {
	checkScannerInterruption(t, false)
}

func TestScannerPartial(t *testing.T) {
	if os.Getenv("SCANNER_HOSTS") == "" {
		t.Skip("mixed scanner partial commit")
	}
	require.Contains(t, []string{"rust-go", "go-rust"}, os.Getenv("SCANNER_HOSTS"))
	checkScannerInterruption(t, true)
}

func checkScannerInterruption(t *testing.T, partial bool) {
	exerciseScannerHosts(t, func(ctx context.Context, cli client.Client, owner string) (func(), func(string)) {
		seed, state := scannerInventory(ctx, scannerTasks(t))
		id := uuid.NewString()
		expired := scannerQueueFixture{name: "inflight-expired", idle: 49, expiries: hours(-1, 48), firstID: lockedTasks}
		committed := 0
		final := scannerQueueState{}
		if partial {
			committed = 16
			// Both scanners retain the whole batch when any task is live.
			expired.expiries = append(expired.expiries, -1, 0, -1)
			final = scannerQueueState{Exists: true, RangeID: 7, Tasks: []int64{lockedTasks + 48, lockedTasks + 49, lockedTasks + 50}}
		}
		live := scannerQueueFixture{name: "inflight-live", idle: 49, expiries: []int{0}}
		seed(t, id, expired)
		seed(t, id, live)
		control := scannerQueueState{Exists: true, RangeID: 7, Tasks: []int64{1}}
		before := scannerQueueState{Exists: true, RangeID: 7}
		for i := range expired.expiries {
			before.Tasks = append(before.Tasks, lockedTasks+int64(i))
		}
		require.Equal(t, before, state(t, id, expired))
		pending := before
		pending.Tasks = before.Tasks[committed:]
		require.Equal(t, control, state(t, id, live))
		dsn := fmt.Sprintf("postgres://%s:%s@127.0.0.1:5432/temporal_scanner_eval?sslmode=disable", os.Getenv("SQL_USER"), os.Getenv("SQL_PASSWORD"))
		db, err := sql.Open("pgx", dsn)
		require.NoError(t, err)
		t.Cleanup(func() { db.Close() })
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		t.Cleanup(func() { tx.Rollback() })
		var locker int
		require.NoError(t, tx.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&locker))
		result, err := tx.ExecContext(ctx, "SELECT task_id FROM tasks WHERE task_id BETWEEN $1 AND $2 FOR UPDATE", lockedTasks+committed, lockedTasks+47)
		require.NoError(t, err)
		count, err := result.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 48-committed, count)
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "inflight-" + id, TaskQueue: scannerQueue}, scannerWorkflow)
		require.NoError(t, err)
		var observed time.Time
		blocked := func() {
			t.Helper()
			require.Eventually(t, func() bool {
				var waiting bool
				err := db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid)) AND query ILIKE 'DELETE FROM tasks %')", locker).Scan(&waiting)
				if err != nil || !waiting {
					return false
				}
				d, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
				if err != nil || len(d.PendingActivities) != 1 {
					return false
				}
				a := d.PendingActivities[0]
				return a.LastHeartbeatTime != nil && a.Attempt == 1 && a.LastWorkerIdentity == owner
			}, time.Minute, 100*time.Millisecond)
			require.Equal(t, pending, state(t, id, expired))
			require.Equal(t, control, state(t, id, live))
			observed = time.Now()
			t.Logf("blocked run=%s attempt=1 owner=%s locker=%d", run.GetRunID(), owner, locker)
		}
		blocked()
		return blocked, func(survivor string) {
			require.NotEqual(t, owner, survivor)
			require.Equal(t, pending, state(t, id, expired))
			require.Equal(t, control, state(t, id, live))
			t.Logf("after exit committed=%d remaining=%v", committed, pending.Tasks)
			require.NoError(t, tx.Rollback())
			wait, cancel := context.WithTimeout(ctx, 8*time.Minute)
			defer cancel()
			require.NoError(t, run.Get(wait, nil))
			it := cli.GetWorkflowHistory(wait, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var scheduled, started, completed, closed int
			for it.HasNext() {
				e, err := it.Next()
				require.NoError(t, err)
				if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
					require.Equal(t, 5*time.Minute, a.HeartbeatTimeout.AsDuration())
					require.Equal(t, 10*time.Second, a.RetryPolicy.GetInitialInterval().AsDuration())
					require.Equal(t, 1.7, a.RetryPolicy.GetBackoffCoefficient())
					require.Equal(t, 5*time.Minute, a.RetryPolicy.GetMaximumInterval().AsDuration())
					require.Zero(t, a.RetryPolicy.GetMaximumAttempts())
					require.Equal(t, scannerQueue, a.TaskQueue.Name)
					scheduled++
				}
				if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
					require.EqualValues(t, 2, a.Attempt)
					require.Equal(t, survivor, a.Identity)
					require.NotNil(t, a.LastFailure)
					switch os.Getenv("SCANNER_HOSTS") {
					case "go-rust":
						require.Equal(t, enums.TIMEOUT_TYPE_HEARTBEAT, a.LastFailure.GetTimeoutFailureInfo().GetTimeoutType())
					case "rust-go":
						require.NotNil(t, a.LastFailure.GetCause().GetCanceledFailureInfo())
						require.NotNil(t, a.LastFailure.GetApplicationFailureInfo())
						require.False(t, a.LastFailure.GetApplicationFailureInfo().GetNonRetryable())
					}
					t.Logf("since final lock observation start_event=%s completed_history_read=%s", e.EventTime.AsTime().Sub(observed), time.Since(observed))
					t.Logf("retry run=%s attempt=%d owner=%s previous=%v", run.GetRunID(), a.Attempt, survivor, a.LastFailure)
					started++
				}
				if e.GetActivityTaskCompletedEventAttributes() != nil {
					completed++
				}
				if e.GetWorkflowExecutionCompletedEventAttributes() != nil {
					closed++
				}
			}
			require.Equal(t, []int{1, 1, 1, 1}, []int{scheduled, started, completed, closed})
			require.Equal(t, final, state(t, id, expired))
			require.Equal(t, control, state(t, id, live))
			t.Logf("verified recovery run=%s removed=48 tail=%v control=1 range=7", run.GetRunID(), final.Tasks)
			if partial {
				// Prove the repeat performed real cleanup, even though the
				// recovered queue and independent control must be unchanged.
				marker := scannerQueueFixture{name: "repeat-expired", idle: 49, expiries: []int{-1}}
				seed(t, id, marker)
				require.Equal(t, control, state(t, id, marker))
				repeat, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "repeat-" + id, TaskQueue: scannerQueue}, scannerWorkflow)
				require.NoError(t, err)
				require.NotEqual(t, run.GetRunID(), repeat.GetRunID())
				require.NoError(t, repeat.Get(ctx, nil))
				history := cli.GetWorkflowHistory(ctx, repeat.GetID(), repeat.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				var attempts, completions int
				for history.HasNext() {
					e, err := history.Next()
					require.NoError(t, err)
					if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
						require.Equal(t, survivor, a.Identity)
						require.EqualValues(t, 1, a.Attempt)
						require.Nil(t, a.LastFailure)
						attempts++
					}
					if e.GetActivityTaskCompletedEventAttributes() != nil {
						completions++
					}
				}
				require.Equal(t, 1, attempts)
				require.Equal(t, 1, completions)
				require.Equal(t, scannerQueueState{}, state(t, id, marker))
				require.Equal(t, final, state(t, id, expired))
				require.Equal(t, control, state(t, id, live))
				t.Logf("verified repeat run=%s owner=%s tail=%v control=1 range=7", repeat.GetRunID(), survivor, final.Tasks)
			}
		}
	})
}
