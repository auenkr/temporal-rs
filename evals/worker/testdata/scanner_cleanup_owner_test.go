package main

import (
	"context"
	"encoding/base64"
	"fmt"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	scan "go.temporal.io/server/service/worker/scanner/history"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

const orphanSchema = `
CREATE TABLE inventory(scope text,id int,marker text,PRIMARY KEY(scope,id));
CREATE TABLE frozen(LIKE inventory INCLUDING ALL);
CREATE TABLE receipts(scope text,owner text,affected int,PRIMARY KEY(scope,owner));
CREATE FUNCTION scan_page(n text,second_page boolean,fresh boolean) RETURNS TABLE(id int) LANGUAGE sql AS $$
 SELECT i.id FROM inventory i WHERE fresh AND i.scope=n AND (i.id>=100)=second_page
 UNION ALL SELECT f.id FROM frozen f WHERE NOT fresh AND f.scope=n AND (f.id>=100)=second_page ORDER BY 1
$$;
CREATE FUNCTION scan_delete(n text,caller text) RETURNS int LANGUAGE plpgsql AS $$
DECLARE changed int;
BEGIN
 IF current_database()<>'temporal_scanner_orphans' OR n NOT LIKE 'evals-scanner-resume-%' OR caller NOT IN ('sender','receiver') THEN RAISE EXCEPTION 'invalid scope'; END IF;
 DELETE FROM inventory WHERE scope=n AND id=100 AND marker='orphan';
 GET DIAGNOSTICS changed=ROW_COUNT;
 INSERT INTO receipts VALUES(n,caller,changed);
 RETURN changed;
END $$;`

func exerciseCleanup(t *testing.T, ctx context.Context, cli client.Client, ns, driverQueue string) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	db, e := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/temporal_scanner_orphans?sslmode=disable")
	require.NoError(t, e)
	defer db.Close(ctx)
	_, e = db.Exec(ctx, orphanSchema)
	require.NoError(t, e)
	treeMode := os.Getenv("SCANNER_TREE") == "1"
	if treeMode {
		_, e = db.Exec(ctx, scannerTreeSchema)
		require.NoError(t, e)
	}
	modes := []string{"none"}
	if treeMode {
		modes = append(modes, "early")
		if os.Getenv("SCANNER_LATE_FORK") == "1" {
			modes = append(modes, "late")
		}
	}
	for _, mode := range modes {
		late := mode == "late"
		for _, pair := range [][2]string{{"go", "go"}, {"go", "rust"}, {"rust", "go"}, {"rust", "rust"}} {
			if !t.Run(fmt.Sprintf("%s-to-%s-fork-%s", pair[0], pair[1], mode), func(t *testing.T) {
				var token []byte
				var prepare func()
				var checkTree func(string)
				if treeMode {
					token, prepare, checkTree = treeFixture(t, ctx, db, mode != "none", late)
				}
				_, e := db.Exec(ctx, "TRUNCATE inventory,frozen,receipts")
				require.NoError(t, e)
				_, e = db.Exec(ctx, `INSERT INTO inventory SELECT $1::text,i,CASE WHEN i=100 THEN 'orphan' ELSE 'live-'||i END FROM generate_series(0,101) i UNION ALL SELECT 'other',100,'orphan' UNION ALL SELECT 'other',101,'outside'`, ns)
				require.NoError(t, e)
				_, e = db.Exec(ctx, "INSERT INTO frozen SELECT * FROM inventory")
				require.NoError(t, e)
				check := func(stage string, wantCalls int) {
					if treeMode {
						checkTree(stage)
					}
					var remaining, difference, calls, effects int
					e := db.QueryRow(ctx, `WITH expected AS (SELECT * FROM frozen WHERE scope<>$1 OR id<>100)
 SELECT (SELECT count(*) FROM inventory),(SELECT count(*) FROM ((TABLE inventory EXCEPT TABLE expected) UNION ALL (TABLE expected EXCEPT TABLE inventory)) delta),(SELECT count(*) FROM receipts),(SELECT sum(affected) FROM receipts)`, ns).Scan(&remaining, &difference, &calls, &effects)
					require.NoError(t, e)
					require.Equal(t, 103, remaining)
					require.Zero(t, difference)
					require.Equal(t, wantCalls, calls)
					require.Equal(t, 1, effects)
					t.Logf("cleanup stage=%s pair=%v remaining=%d sentinel_delta=%d calls=%d affected=%d", stage, pair, remaining, difference, calls, effects)
				}
				launch := func(kind, role string) (*exec.Cmd, string) {
					done := filepath.Join(os.Getenv("RETENTION_DIR"), uuid.NewString()+".done")
					cmd := exec.CommandContext(ctx, os.Getenv("GO_SCANNER"), "-test.v", "-test.run", "^TestScavengerTestSuite$/^TestLiveScannerOwner$")
					if kind == "rust" {
						cmd = exec.CommandContext(ctx, os.Getenv("RUST_SCANNER"), "--ignored", "--exact", "global::isolation::scanner_age::transient_handoff", "--nocapture")
					}
					cmd.Env = append(os.Environ(), "SCANNER_HANDOFF_NAMESPACE="+ns, "SCANNER_ROLE="+role, "SCANNER_PHASE=cleanup", "SCANNER_DONE="+done, "SCANNER_START=0")
					if treeMode {
						cmd.Env = append(cmd.Env, "SCANNER_BRANCH="+base64.StdEncoding.EncodeToString(token))
					}
					cmd.Stdout = os.Stdout
					cmd.Stderr = os.Stderr
					require.NoError(t, cmd.Start())
					t.Cleanup(func() {
						if cmd.ProcessState == nil {
							_ = cmd.Process.Kill()
							_ = cmd.Wait()
						}
					})
					return cmd, done
				}
				submit := func() client.WorkflowRun {
					r, e := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: driverQueue, WorkflowExecutionTimeout: 75 * time.Second}, scanOwnerDriver)
					require.NoError(t, e)
					return r
				}
				sender, gate := launch(pair[0], "sender")
				run := submit()
				checkpoint := func() bool {
					d, e := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
					if e != nil || len(d.PendingActivities) != 1 {
						return false
					}
					a := d.PendingActivities[0]
					var h scan.ScavengerHeartbeatDetails
					return a.Attempt == 1 && a.LastWorkerIdentity == "scanner-"+pair[0] && converter.GetDefaultDataConverter().FromPayloads(a.HeartbeatDetails, &h) == nil && h.CurrentPage == 1 && h.SuccessCount == 100 && h.ErrorCount == 0 && h.SkipCount == 0 && string(h.NextPageToken) == "\x01"
				}
				require.Eventually(t, checkpoint, 25*time.Second, 100*time.Millisecond, "page one checkpoint")
				require.NoError(t, os.WriteFile(gate+".release", nil, 0600))
				if treeMode {
					require.Eventually(t, func() bool { _, e := os.Stat(gate + ".deleting"); return e == nil }, 5*time.Second, 25*time.Millisecond)
					if !late {
						prepare()
					}
					require.NoError(t, os.WriteFile(gate+".prepared", nil, 0600))
					if late {
						prepare()
					}
				}
				require.Eventually(t, func() bool {
					var n int
					return db.QueryRow(ctx, "SELECT affected FROM receipts WHERE scope=$1 AND owner='sender'", ns).Scan(&n) == nil && n == 1
				}, 5*time.Second, 50*time.Millisecond)
				check("committed", 1)
				require.True(t, checkpoint())
				if treeMode {
					require.NoError(t, os.WriteFile(gate, nil, 0600))
					require.NoError(t, sender.Wait())
					t.Logf("graceful sender exit pid=%d", sender.Process.Pid)
				} else {
					require.NoError(t, sender.Process.Kill())
					require.Error(t, sender.Wait())
					require.Equal(t, -1, sender.ProcessState.ExitCode())
				}
				finish := func(role string, r client.WorkflowRun, want int, attempt int32) {
					owner, done := launch(pair[1], role)
					if r == nil {
						r = submit()
					}
					var got scan.ScavengerHeartbeatDetails
					require.NoError(t, r.Get(ctx, &got))
					require.Equal(t, scan.ScavengerHeartbeatDetails{SuccessCount: want, CurrentPage: 2}, got)
					require.NoError(t, os.WriteFile(done, nil, 0600))
					require.NoError(t, owner.Wait())
					it := cli.GetWorkflowHistory(ctx, r.GetID(), r.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
					var scheduled, started, completed int64
					for it.HasNext() {
						ev, e := it.Next()
						require.NoError(t, e)
						if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
							require.Zero(t, scheduled)
							scheduled = ev.EventId
							require.Equal(t, "temporal-sys-history-scanner-scvg-activity", a.ActivityType.Name)
						}
						if a := ev.GetActivityTaskStartedEventAttributes(); a != nil {
							require.Zero(t, started)
							started = ev.EventId
							require.Positive(t, scheduled)
							require.Equal(t, scheduled, a.ScheduledEventId)
							require.Equal(t, attempt, a.Attempt)
							require.Equal(t, "scanner-"+pair[1], a.Identity)
							if attempt == 2 && treeMode {
								f := a.GetLastFailure()
								require.NotNil(t, f)
								require.True(t, f.GetTimeoutFailureInfo().GetTimeoutType() == enums.TIMEOUT_TYPE_HEARTBEAT || f.GetApplicationFailureInfo().GetType() == "wrapError" || f.GetMessage() == "scanner owner stopping", "unexpected failure %v", f)
								t.Logf("retry cause=%q timeout=%v", f.GetMessage(), f.GetTimeoutFailureInfo().GetTimeoutType())
							} else if attempt == 2 {
								require.Equal(t, enums.TIMEOUT_TYPE_HEARTBEAT, a.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType())
							} else {
								require.Nil(t, a.LastFailure)
							}
						}
						if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil {
							require.Zero(t, completed)
							require.Positive(t, started)
							require.Equal(t, started, a.StartedEventId)
							require.Equal(t, scheduled, a.ScheduledEventId)
							completed = ev.EventId
						}
					}
					require.Positive(t, completed)
					t.Logf("scan run=%s role=%s old=%d new=%d attempt=%d successes=%d", r.GetRunID(), role, sender.Process.Pid, owner.Process.Pid, attempt, want)
					check(role, 2)
				}
				finish("receiver", run, 102, 2)
				finish("fresh", nil, 101, 1)
			}) && !late {
				t.FailNow()
			}
		}
	}
}
