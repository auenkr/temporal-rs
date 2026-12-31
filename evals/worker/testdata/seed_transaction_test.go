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
	clock "go.temporal.io/server/api/clock/v1"
	m "go.temporal.io/server/api/matchingservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// Two distinct successful writes make a reset to version one observable.
func priorSeedD(t *testing.T, ctx context.Context, matching m.MatchingServiceClient, id string) *p.TaskQueueUserData {
	t.Helper()
	var prior *p.TaskQueueUserData
	for version := int64(1); version <= 2; version++ {
		prior = &p.TaskQueueUserData{Clock: &clock.HybridLogicalClock{WallClock: 90 + version, Version: int32(6 + version), ClusterId: 2}}
		_, err := matching.ApplyTaskQueueUserDataReplicationEvent(ctx, &m.ApplyTaskQueueUserDataReplicationEventRequest{NamespaceId: id, TaskQueue: "migration-seed-d", UserData: prior})
		require.NoError(t, err)
		got, err := matching.GetTaskQueueUserData(ctx, &m.GetTaskQueueUserDataRequest{NamespaceId: id, TaskQueue: "migration-seed-d", TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW})
		require.NoError(t, err)
		require.Equal(t, version, got.GetUserData().GetVersion())
		require.True(t, proto.Equal(prior, got.GetUserData().GetData()))
	}
	return prior
}

// Hold the AFTER trigger until the Matching process has been reaped.
// The writer must roll back on disconnect without any forced database error.
func crashSeedWriter(t *testing.T, ctx context.Context, c *cluster.Cluster, db *pgx.Conn, matching m.MatchingServiceClient, req *m.ApplyTaskQueueUserDataReplicationEventRequest, env []string, owner string, prior *p.TaskQueueUserData, interrupt func()) (string, *pgx.Conn) {
	t.Helper()
	key := uuid.MustParse(req.NamespaceId)
	require.Equal(t, "migration-seed-d", req.TaskQueue)
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "temporal_glive_"+os.Getenv("GLOBAL_KIND"), db.Config().Database)
	event, condition, visible := "INSERT", "", "ABC"
	readD := func() []byte {
		var raw []byte
		var version int64
		require.NoError(t, db.QueryRow(ctx, "SELECT data,version FROM task_queue_user_data WHERE namespace_id=$1 AND task_queue_name=$2", key[:], req.TaskQueue).Scan(&raw, &version))
		require.EqualValues(t, 2, version)
		var stored p.TaskQueueUserData
		require.NoError(t, proto.Unmarshal(raw, &stored))
		require.True(t, proto.Equal(prior, &stored))
		return raw
	}
	var original []byte
	if prior != nil {
		original = readD()
		require.False(t, proto.Equal(prior, req.UserData))
		event, visible = "UPDATE", "ABCD"
		condition = fmt.Sprintf(" AND OLD.version=2 AND NEW.version=3 AND OLD.data=decode('%x','hex') AND NEW.data<>OLD.data", original)
	}
	recovery := os.Getenv("SEED_SCOPE") == "recovery"
	trigger, deferred := "TRIGGER", ""
	if recovery {
		trigger = "CONSTRAINT TRIGGER"
		deferred = "DEFERRABLE INITIALLY DEFERRED"
	}
	_, err := db.Exec(ctx, fmt.Sprintf(`CREATE FUNCTION seed_pause_d() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   PERFORM pg_advisory_xact_lock(8273, 4417);
   RETURN NEW;
 END $$;
 CREATE %s seed_pause_d AFTER %s ON task_queue_user_data %s FOR EACH ROW
 WHEN (NEW.namespace_id = decode('%x','hex') AND NEW.task_queue_name='migration-seed-d'%s)
 EXECUTE FUNCTION seed_pause_d();`, trigger, event, deferred, key[:], condition))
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
		require.Equal(t, len(visible), rows)
		if prior != nil {
			require.Equal(t, original, readD())
		}
		require.Equal(t, 3, prefix)
		t.Logf("Matching=%s backend=%d xid=%s status=%s visible=%s", owner, pid, xid, status, visible)
	}
	probe := exec.CommandContext(ctx, os.Getenv("ADMIN_TEST"), "-test.v", "-test.run=^TestSeedAdminPostgres$")
	probe.Env = append(env, "FETCH=open")
	probe.Stdout = os.Stdout
	probe.Stderr = os.Stderr
	require.NoError(t, probe.Run())
	check("in progress")
	var restart func() *pgx.Conn
	if recovery {
		restart = stopSeedPostgres(t, ctx, db, pid, xid, key[:])
	}
	previous := c.PIDs()["matching"]
	require.NoError(t, c.CrashService("matching"))
	select {
	case err := <-result:
		require.Error(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Matching call did not fail on crash")
	}
	interrupt()
	if recovery {
		db = restart()
	} else {
		var unlocked bool
		require.NoError(t, db.QueryRow(ctx, "SELECT pg_advisory_unlock(8273,4417)").Scan(&unlocked))
		require.True(t, unlocked)
	}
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
		if ch == 'd' && prior != nil {
			require.EqualValues(t, 2, got.GetUserData().GetVersion())
			require.True(t, proto.Equal(prior, got.GetUserData().GetData()))
			require.Equal(t, original, readD())
			t.Logf("replacement=%s D prior version=2 clock=92/8/2 SQL bytes unchanged", next)
			continue
		}
		if ch == 'd' {
			require.Nil(t, got.GetUserData().GetData())
			require.Zero(t, got.GetUserData().GetVersion())
			continue
		}
		require.EqualValues(t, 1, got.GetUserData().GetVersion())
		require.EqualValues(t, 100+i, got.GetUserData().GetData().GetClock().GetWallClock())
	}
	return next, db
}

// PostgreSQL completes COMMIT normally. Only its CommandComplete frame and
// subsequent replies are withheld from the original Matching connection.
func loseSeedCommit(t *testing.T, ctx context.Context, c *cluster.Cluster, db *pgx.Conn, matching m.MatchingServiceClient, req *m.ApplyTaskQueueUserDataReplicationEventRequest, env []string, owner string, prior *p.TaskQueueUserData, held <-chan string, same bool, interrupt func()) (string, *pgx.Conn) {
	t.Helper()
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "temporal_glive_"+os.Getenv("GLOBAL_KIND"), db.Config().Database)
	key := uuid.MustParse(req.NamespaceId)
	require.Equal(t, "migration-seed-d", req.TaskQueue)
	// The observer bypasses the relay in both cases.
	durable := os.Getenv("SEED_SCOPE") == "durable" || os.Getenv("SEED_SCOPE") == "conflict" || os.Getenv("SEED_SCOPE") == "concurrent" || os.Getenv("SEED_SCOPE") == "routing"
	if durable {
		require.EqualValues(t, 55432, db.Config().Port)
	} else {
		require.EqualValues(t, 5432, db.Config().Port)
	}
	read := func(version int64, want *p.TaskQueueUserData) string {
		var xid, status string
		var raw []byte
		var v int64
		require.NoError(t, db.QueryRow(ctx, `SELECT xmin::text,pg_xact_status(xmin::text::xid8),version,data FROM task_queue_user_data WHERE namespace_id=$1 AND task_queue_name=$2`, key[:], req.TaskQueue).Scan(&xid, &status, &v, &raw))
		require.Equal(t, "committed", status)
		require.Equal(t, version, v)
		var stored p.TaskQueueUserData
		require.NoError(t, proto.Unmarshal(raw, &stored))
		require.True(t, proto.Equal(want, &stored))
		return xid
	}
	previousXID := read(2, prior)
	_, err := db.Exec(ctx, fmt.Sprintf(`CREATE FUNCTION seed_mark_commit() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   RAISE WARNING 'evals-matching-d-update';
   RETURN NEW;
 END $$;
 CREATE TRIGGER seed_mark_commit AFTER UPDATE ON task_queue_user_data FOR EACH ROW
 WHEN (NEW.namespace_id=decode('%x','hex') AND NEW.task_queue_name='migration-seed-d' AND OLD.version=2 AND NEW.version=3 AND OLD.data<>NEW.data)
 EXECUTE FUNCTION seed_mark_commit();`, key[:]))
	require.NoError(t, err)
	result := make(chan error, 1)
	go func() { _, err := matching.ApplyTaskQueueUserDataReplicationEvent(ctx, req); result <- err }()
	select {
	case tag := <-held:
		require.Equal(t, "COMMIT", tag)
	case err := <-result:
		t.Fatalf("Matching returned before COMMIT capture: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("missing PostgreSQL COMMIT completion")
	}
	xid := read(3, req.UserData)
	require.NotEqual(t, previousXID, xid)
	checkAck := func(stage string) {
		probe := exec.CommandContext(ctx, os.Getenv("ADMIN_TEST"), "-test.v", "-test.run=^TestSeedAdminPostgres$")
		probe.Env = append(env, "FETCH="+stage)
		probe.Stdout = os.Stdout
		probe.Stderr = os.Stderr
		require.NoError(t, probe.Run())
	}
	checkAck("committed")
	select {
	case err := <-result:
		t.Fatalf("Matching completed while COMMIT reply held: %v", err)
	default:
	}
	t.Logf("Matching=%s prior_xid=%s xid=%s status=committed D version=3 COMMIT reply withheld", owner, previousXID, xid)
	var restart func() *pgx.Conn
	if durable {
		restart = crashSeedPostgres(t, ctx, db, func() {
			select {
			case err := <-result:
				t.Fatalf("Matching completed before database crash: %v", err)
			default:
			}
		})
	}
	previous := c.PIDs()["matching"]
	require.NoError(t, c.CrashService("matching"))
	select {
	case err := <-result:
		require.Error(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Matching call did not fail on crash")
	}
	interrupt()
	if durable {
		db = restart()
	}
	require.Equal(t, xid, read(3, req.UserData))
	if durable {
		checkAck("recovered")
		t.Logf("recovered committed xid=%s D version=3 payload unchanged before redelivery", xid)
	}
	_, err = db.Exec(ctx, "DROP TRIGGER seed_mark_commit ON task_queue_user_data; DROP FUNCTION seed_mark_commit()")
	require.NoError(t, err)
	next := map[string]string{"go": "rust", "rust": "go"}[owner]
	if same {
		next = owner
	}
	t.Logf("Matching handoff %s to %s", owner, next)
	require.NoError(t, c.StartMatchingReplacement(ctx, next, previous))
	readCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	got, err := matching.GetTaskQueueUserData(readCtx, &m.GetTaskQueueUserDataRequest{NamespaceId: req.NamespaceId, TaskQueue: req.TaskQueue, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW}, grpc.WaitForReady(true))
	require.NoError(t, err)
	require.EqualValues(t, 3, got.GetUserData().GetVersion())
	require.True(t, proto.Equal(req.UserData, got.GetUserData().GetData()))
	require.Equal(t, xid, read(3, req.UserData))
	return next, db
}

// The observer holds the lock until the entire disposable destination dies.
// A later committed write keeps the interrupted XID below nextXid after redo.
func stopSeedPostgres(t *testing.T, ctx context.Context, db *pgx.Conn, pid int32, xid string, namespace []byte) func() *pgx.Conn {
	t.Helper()
	restart := crashSeedPostgres(t, ctx, db, func() {
		var command string
		_, err := db.Exec(ctx, `CREATE TABLE seed_recovery_marker AS SELECT pg_current_xact_id()::text AS marker`)
		require.NoError(t, err)
		require.NoError(t, db.QueryRow(ctx, `SELECT query FROM pg_stat_activity WHERE pid=$1 AND backend_xid::text=$2 AND state='active' AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`, pid, xid).Scan(&command))
		require.Regexp(t, `(?i)^\s*commit\s*;?\s*$`, command)
		t.Logf("deferred COMMIT blocked backend=%d xid=%s", pid, xid)
	})
	return func() *pgx.Conn {
		fresh := restart()
		var status, marker string
		var version int64
		require.NoError(t, fresh.QueryRow(ctx, `SELECT pg_xact_status($1::text::xid8),marker FROM seed_recovery_marker`, xid).Scan(&status, &marker))
		require.NoError(t, fresh.QueryRow(ctx, `SELECT version FROM task_queue_user_data WHERE task_queue_name='migration-seed-d' AND namespace_id=$1`, namespace).Scan(&version))
		t.Logf("server recovered marker=%s xid=%s outcome=%s D version=%d", marker, xid, status, version)
		require.Equal(t, "aborted", status)
		require.EqualValues(t, 2, version)
		_, err := fresh.Exec(ctx, "DROP TABLE seed_recovery_marker")
		require.NoError(t, err)
		return fresh
	}
}

func crashSeedPostgres(t *testing.T, ctx context.Context, db *pgx.Conn, beforeKill func()) func() *pgx.Conn {
	t.Helper()
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	cfg := db.Config()
	require.Equal(t, "127.0.0.1", cfg.Host)
	require.EqualValues(t, 55432, cfg.Port)
	id := os.Getenv("SEED_PG_ID")
	require.Regexp(t, `^[a-f0-9]{64}$`, id)
	docker := func(args ...string) string {
		out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		require.NoError(t, err, string(out))
		return string(out)
	}
	require.Equal(t, "seed-recovery-"+os.Getenv("GITHUB_RUN_ID")+"\n", docker("inspect", "-f", `{{index .Config.Labels "evals"}}`, id))
	var system, started string
	require.NoError(t, db.QueryRow(ctx, `SELECT system_identifier::text,pg_postmaster_start_time()::text FROM pg_control_system()`).Scan(&system, &started))
	beforeKill()
	docker("kill", "--signal=KILL", id)
	require.Equal(t, "137\n", docker("inspect", "-f", "{{.State.ExitCode}}", id))
	db.Close(ctx)
	return func() *pgx.Conn {
		docker("start", id)
		var fresh *pgx.Conn
		require.Eventually(t, func() bool {
			conn, e := pgx.ConnectConfig(ctx, cfg)
			if e != nil {
				return false
			}
			fresh = conn
			return true
		}, 30*time.Second, 200*time.Millisecond)
		var after, boot string
		require.NoError(t, fresh.QueryRow(ctx, `SELECT system_identifier::text,pg_postmaster_start_time()::text FROM pg_control_system()`).Scan(&after, &boot))
		require.Equal(t, system, after)
		require.NotEqual(t, started, boot)
		t.Logf("PostgreSQL restarted system=%s previous=%s started=%s", system, started, boot)
		return fresh
	}
}
