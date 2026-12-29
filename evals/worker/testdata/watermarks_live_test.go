package main

import (
	"context"
	"encoding/json"
	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/stretchr/testify/require"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestWatermarksLive(t *testing.T) {
	runMigrationReads(t, false)
}

func TestWaitReplicationLive(t *testing.T) {
	runMigrationReads(t, true)
}

func runMigrationReads(t *testing.T, wait bool) {
	history := os.Getenv("HISTORY_KIND")
	disabled := os.Getenv("CHECK_DISABLED") == "1"
	suffix := history
	if disabled {
		suffix += "_disabled"
		require.Empty(t, os.Getenv("LEGACY_DLQ_CONFIG"))
	}
	require.Contains(t, []string{cluster.Go, cluster.Rust}, history)
	for k, v := range map[string]string{"GITHUB_ACTIONS": "true", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "DBNAME": "temporal_watermark_" + suffix, "VISIBILITY_DBNAME": "temporal_visibility_watermark_" + suffix} {
		require.Equal(t, v, os.Getenv(k))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	env, err := serverEnvironment()
	require.NoError(t, err)
	original := cluster.Services
	cluster.Services = []string{"matching", "history", "frontend"}
	defer func() { cluster.Services = original }()
	dir := os.Getenv("RESULTS")
	impl := map[string]string{"matching": cluster.Go, "history": history, "frontend": cluster.Go}
	c, err := cluster.Start(ctx, cluster.Config{Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}, Impl: impl, Env: env, LogDir: filepath.Join(dir, "cluster")})
	require.NoError(t, err)
	defer c.Kill()
	require.Len(t, c.PIDs(), 3)
	for svc, kind := range impl {
		path, err := verifiedExecutable(c.PIDs()[svc], kind)
		require.NoError(t, err)
		t.Logf("verified %s=%s pid=%d binary=%s", svc, kind, c.PIDs()[svc], path)
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := hs.NewHistoryServiceClient(conn)
	filter := &hs.GetReplicationStatusRequest{}
	if wait {
		filter.RemoteClusters = []string{"evals-absent"}
	}
	checkDisabled := func() {
		resp, err := client.GetReplicationStatus(ctx, filter)
		t.Logf("disabled history=%s status=%s shards=%d", history, status.Code(err), len(resp.GetShards()))
		require.EqualError(t, err, "rpc error: code = Unavailable desc = The cluster has global namespace disabled. The operation is not supported.")
	}
	if disabled && !wait {
		checkDisabled()
		return
	}
	read := func() map[int32]int64 {
		call, stop := context.WithTimeout(ctx, 4*time.Second)
		defer stop()
		resp, err := client.GetReplicationStatus(call, filter)
		if err != nil || len(resp.Shards) != 4 {
			t.Logf("waiting for complete shard snapshot: %v, shards=%d", err, len(resp.GetShards()))
			return nil
		}
		ids := map[int32]int64{}
		for _, s := range resp.Shards {
			if s.ShardId < 1 || s.ShardId > 4 || (wait && len(s.RemoteClusters) != 0) {
				return nil
			}
			ids[s.ShardId] = s.MaxReplicationTaskId
		}
		return ids
	}
	var baseline map[int32]int64
	if !disabled {
		require.Eventually(t, func() bool { baseline = read(); return len(baseline) == 4 }, 45*time.Second, time.Second)
	}
	snapshot := func(label string) {
		var result any
		if disabled {
			checkDisabled()
			result = "Unavailable"
		} else {
			ids := read()
			require.Equal(t, baseline, ids)
			result = map[string]any{"MaxReplicationTaskIds": ids}
		}
		b, err := json.Marshal(result)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, label+".json"), b, 0600))
		cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "wm_reader", "-d", os.Getenv("DBNAME"), "-c", "SHOW transaction_read_only; SELECT (SELECT count(*) FROM executions),(SELECT count(*) FROM current_executions),(SELECT count(*) FROM replication_tasks),(SELECT count(*) FROM replication_tasks_dlq);")
		cmd.Env = append(os.Environ(), "PGPASSWORD=reader", "PGOPTIONS=-c default_transaction_read_only=on")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		require.Equal(t, "on\n0|0|0|0\n", string(out))
		t.Logf("%s history=%s direct=%s executions/current/replication/dlq=0/0/0/0", label, history, b)
	}
	snapshot("before")
	goTest, rustTest := "^TestWatermarkLive$", "global::migration::watermarks::tests::live::read"
	if wait {
		goTest, rustTest = "^TestWaitLive$", "global::migration::wait_replication::tests::live::read"
	}
	for _, side := range []string{"go", "rust"} {
		cmd := exec.CommandContext(ctx, os.Getenv("GO_PROBE"), "-test.v", "-test.run", goTest)
		if side == "rust" {
			cmd = exec.CommandContext(ctx, os.Getenv("RUST_PROBE"), "--ignored", "--exact", rustTest, "--nocapture")
		}
		out, err := cmd.CombinedOutput()
		t.Log(string(out))
		require.NoError(t, err)
		snapshot("after-" + side)
		data, err := os.ReadFile(filepath.Join(dir, side+".json"))
		require.NoError(t, err)
		if wait {
			var rows [][]any
			require.NoError(t, json.Unmarshal(data, &rows))
			want := 8
			if disabled {
				want = 4
			}
			require.Len(t, rows, want)
			for i, row := range rows {
				require.Len(t, row, 6)
				kind, msg, count := "", "GetReplicationStatus response for shard 1 does not contains remote cluster evals-absent", 4
				if disabled {
					kind, msg = "Unavailable", "The cluster has global namespace disabled. The operation is not supported."
				} else if i%2 == 1 {
					count, msg = 5, "GetReplicationStatus returns 4 shards, expecting 5"
				}
				require.Equal(t, []any{float64(count), kind, false, msg}, row[2:])
			}
			continue
		}
		var rows [][]string
		require.NoError(t, json.Unmarshal(data, &rows))
		require.Len(t, rows, 4)
		want, err := os.ReadFile(filepath.Join(dir, "before.json"))
		require.NoError(t, err)
		for _, row := range rows {
			require.Len(t, row, 3)
			require.Equal(t, string(want), row[2])
		}
	}
}
