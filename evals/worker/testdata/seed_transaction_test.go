package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	m "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
)

// Hold the AFTER INSERT trigger until the Matching process has been reaped.
// The writer must roll back on disconnect without any forced database error.
func crashSeedWriter(t *testing.T, ctx context.Context, c *cluster.Cluster, db *pgx.Conn, matching m.MatchingServiceClient, req *m.ApplyTaskQueueUserDataReplicationEventRequest, env []string, owner string, interrupt func()) string {
	t.Helper()
	key := uuid.MustParse(req.NamespaceId)
	require.Equal(t, "migration-seed-d", req.TaskQueue)
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "temporal_glive_"+os.Getenv("GLOBAL_KIND"), db.Config().Database)
	_, err := db.Exec(ctx, fmt.Sprintf(`CREATE FUNCTION seed_pause_d() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   PERFORM pg_advisory_xact_lock(8273, 4417);
   RETURN NEW;
 END $$;
 CREATE TRIGGER seed_pause_d AFTER INSERT ON task_queue_user_data FOR EACH ROW
 WHEN (NEW.namespace_id = decode('%x','hex') AND NEW.task_queue_name='migration-seed-d')
 EXECUTE FUNCTION seed_pause_d();`, key[:]))
	require.NoError(t, err)
	_, err = db.Exec(ctx, "SELECT pg_advisory_lock(8273,4417)")
	require.NoError(t, err)
	result := make(chan error, 1)
	go func() { _, err := matching.ApplyTaskQueueUserDataReplicationEvent(ctx, req); result <- err }()
	var xid string
	var pid int32
	require.Eventually(t, func() bool {
		err := db.QueryRow(ctx, `SELECT a.pid,a.backend_xid::text FROM pg_stat_activity a JOIN pg_locks l ON a.pid=l.pid
 WHERE a.datname=current_database() AND a.xact_start IS NOT NULL AND a.backend_xid IS NOT NULL
 AND l.locktype='advisory' AND l.classid=8273 AND l.objid=4417 AND l.objsubid=2 AND NOT l.granted
 AND pg_backend_pid()=ANY(pg_blocking_pids(a.pid))`).Scan(&pid, &xid)
		return err == nil
	}, 15*time.Second, 25*time.Millisecond)
	check := func(want string) {
		var status string
		var rows int
		var prefix int
		require.NoError(t, db.QueryRow(ctx, `SELECT pg_xact_status($1::text::xid8),count(*),count(*) FILTER (WHERE version=1 AND task_queue_name IN ('migration-seed-a','migration-seed-b','migration-seed-c')) FROM task_queue_user_data WHERE namespace_id=$2`, xid, key[:]).Scan(&status, &rows, &prefix))
		require.Equal(t, want, status)
		require.Equal(t, 3, rows)
		require.Equal(t, 3, prefix)
		t.Logf("Matching=%s backend=%d xid=%s status=%s visible=ABC", owner, pid, xid, status)
	}
	probe := exec.CommandContext(ctx, os.Getenv("ADMIN_TEST"), "-test.v", "-test.run=^TestSeedAdminPostgres$")
	probe.Env = append(env, "FETCH=open")
	probe.Stdout = os.Stdout
	probe.Stderr = os.Stderr
	require.NoError(t, probe.Run())
	check("in progress")
	previous := c.PIDs()["matching"]
	require.NoError(t, c.CrashService("matching"))
	select {
	case err := <-result:
		require.Error(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Matching call did not fail on crash")
	}
	interrupt()
	var unlocked bool
	require.NoError(t, db.QueryRow(ctx, "SELECT pg_advisory_unlock(8273,4417)").Scan(&unlocked))
	require.True(t, unlocked)
	require.Eventually(t, func() bool {
		var aborted bool
		return db.QueryRow(ctx, "SELECT pg_xact_status($1::text::xid8)='aborted'", xid).Scan(&aborted) == nil && aborted
	}, 10*time.Second, 50*time.Millisecond)
	check("aborted")
	_, err = db.Exec(ctx, "DROP TRIGGER seed_pause_d ON task_queue_user_data; DROP FUNCTION seed_pause_d()")
	require.NoError(t, err)
	next := map[string]string{"go": "rust", "rust": "go"}[owner]
	require.NoError(t, c.StartMatchingReplacement(ctx, next, previous))
	for i, ch := range "abcd" {
		read, cancel := context.WithTimeout(ctx, 15*time.Second)
		got, err := matching.GetTaskQueueUserData(read, &m.GetTaskQueueUserDataRequest{NamespaceId: req.NamespaceId, TaskQueue: "migration-seed-" + string(ch), TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW}, grpc.WaitForReady(true))
		cancel()
		require.NoError(t, err)
		if ch == 'd' {
			require.Nil(t, got.GetUserData().GetData())
			require.Zero(t, got.GetUserData().GetVersion())
			continue
		}
		require.EqualValues(t, 1, got.GetUserData().GetVersion())
		require.EqualValues(t, 100+i, got.GetUserData().GetData().GetClock().GetWallClock())
	}
	return next
}
