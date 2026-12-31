package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	persist "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

type migrationStoredTarget struct {
	Version  int64
	Encoding string
	Raw      []byte
	Count    int32
}

// Retain the protobuf bytes and SQL version. A successful activity alone
// cannot distinguish a cache fallback from a write to the registration.
func migrationSnapshot(t *testing.T, ctx context.Context, db *pgx.Conn, phase string) map[string]migrationStoredTarget {
	t.Helper()
	rows, err := db.Query(ctx, `SELECT cluster_name, version, data_encoding, data
		FROM cluster_metadata_info WHERE metadata_partition=0 AND cluster_name LIKE 'evals-migration-%'`)
	require.NoError(t, err)
	defer rows.Close()
	got := make(map[string]migrationStoredTarget)
	for rows.Next() {
		var name string
		var r migrationStoredTarget
		require.NoError(t, rows.Scan(&name, &r.Version, &r.Encoding, &r.Raw))
		var metadata persist.ClusterMetadata
		require.NoError(t, proto.Unmarshal(r.Raw, &metadata))
		require.Equal(t, name, metadata.ClusterName)
		require.Contains(t, targetCounts, name)
		require.Equal(t, int64(1), r.Version)
		require.Equal(t, "Proto3", r.Encoding)
		r.Count = metadata.HistoryShardCount
		require.Equal(t, targetCounts[name], r.Count)
		got[name] = r
	}
	require.NoError(t, rows.Err())
	require.Len(t, got, len(targetCounts))
	raw, err := json.MarshalIndent(got, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), phase+"-metadata.json"), raw, 0600))
	return got
}

// The caller has stopped only the Worker and checked the disposable Actions
// database. Other services can still issue periodic LISTs, so require the
// new startup connection's single-cluster GET before interrupting the child.
func interruptMigrationStartup(t *testing.T, ctx context.Context, db *pgx.Conn, bin, kind string, env []string) int {
	t.Helper()
	tx, err := db.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "SET LOCAL lock_timeout = '3s'")
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "LOCK TABLE cluster_metadata_info IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	log, err := os.Create(filepath.Join(os.Getenv("RESULTS"), "interrupted-worker.log"))
	require.NoError(t, err)
	defer log.Close()
	cmd := exec.CommandContext(ctx, bin, "--allow-no-auth", "start", "--service", "worker")
	cmd.Env, cmd.Stdout, cmd.Stderr = env, log, log
	require.NoError(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	var backend int
	deadline := time.Now().Add(10 * time.Second)
	for backend == 0 {
		_, err = tx.Exec(ctx, "SELECT pg_stat_clear_snapshot()")
		require.NoError(t, err)
		err = tx.QueryRow(ctx, `SELECT coalesce(max(a.pid),0)
			FROM pg_stat_activity a JOIN pg_locks l ON l.pid=a.pid
			WHERE a.datname=current_database() AND a.backend_start >= transaction_timestamp()
			AND l.relation='cluster_metadata_info'::regclass AND l.mode='AccessShareLock'
			AND NOT l.granted AND pg_backend_pid()=ANY(pg_blocking_pids(a.pid))
			AND a.query ILIKE '%FROM cluster_metadata_info%cluster_name =%'`).Scan(&backend)
		require.NoError(t, err)
		if backend == 0 {
			require.True(t, time.Now().Before(deadline), "no blocked startup metadata GET")
			time.Sleep(25 * time.Millisecond)
		}
	}
	pid := cmd.Process.Pid
	path, err := verifiedExecutable(pid, kind)
	require.NoError(t, err)
	conn, err := net.DialTimeout("tcp", "127.0.0.1:7239", 200*time.Millisecond)
	if err == nil {
		conn.Close()
		t.Fatal("worker listener opened before startup metadata was available")
	}
	require.NoError(t, cmd.Process.Kill())
	require.Error(t, cmd.Wait())
	require.Equal(t, syscall.SIGKILL, cmd.ProcessState.Sys().(syscall.WaitStatus).Signal())
	require.NoError(t, tx.Rollback(ctx))
	t.Logf("interrupted Worker pid=%d exe=%s waiting for cluster metadata backend=%d", pid, path, backend)
	return pid
}
