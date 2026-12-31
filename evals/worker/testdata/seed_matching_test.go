package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	clock "go.temporal.io/server/api/clock/v1"
	m "go.temporal.io/server/api/matchingservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestSeedMatchingReplay(t *testing.T) {
	kind := os.Getenv("GLOBAL_KIND")
	require.Contains(t, []string{cluster.Go, cluster.Rust}, kind)
	for k, v := range map[string]string{"GITHUB_ACTIONS": "true", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "DBNAME": "temporal_glive_" + kind, "VISIBILITY_DBNAME": "temporal_visibility_glive_" + kind} {
		require.Equal(t, v, os.Getenv(k))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	dir := os.Getenv("RESULTS")
	env, err := serverEnvironment()
	require.NoError(t, err)
	old := cluster.Services
	defer func() { cluster.Services = old }()
	cluster.Services = []string{"matching", "history", "frontend"}
	c, err := cluster.Start(ctx, cluster.Config{Impl: map[string]string{"matching": kind, "history": cluster.Go, "frontend": cluster.Go}, Env: env, LogDir: dir, Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}})
	require.NoError(t, err)
	defer c.Kill()
	path, err := verifiedExecutable(c.PIDs()["matching"], kind)
	require.NoError(t, err)
	t.Log(path)
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress})
	require.NoError(t, err)
	defer cli.Close()
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	matching := m.NewMatchingServiceClient(conn)
	db, err := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/temporal_glive_"+kind+"?sslmode=disable")
	require.NoError(t, err)
	defer db.Close(ctx)
	trace, err := os.Create(filepath.Join(dir, "trace"))
	require.NoError(t, err)
	defer trace.Close()
	for _, run := range []struct {
		order         string
		first         int
		mode, starter string
	}{{"abcde", 6, "", ""}, {"abcdde", 21, "", ""}, {"abcdabcde", 0, "mid", "go"}, {"abcdabcde", 0, "mid", "rust"}, {"abcdabcde", 0, "boundary", "go"}, {"abcdabcde", 0, "boundary", "rust"}} {
		ns := "evals-migration-" + uuid.NewString()
		_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
		require.NoError(t, err)
		desc, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
		require.NoError(t, err)
		id := desc.NamespaceInfo.Id
		key := uuid.MustParse(id)
		require.Eventually(t, func() bool {
			_, err := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: ns})
			return err == nil
		}, 45*time.Second, 200*time.Millisecond)
		versions := map[string]int64{}
		for step, ch := range run.order {
			file := fmt.Sprintf("%s-%d.pb", kind, run.first+step)
			if run.mode != "" {
				owner := run.starter
				if step >= 4 {
					owner = map[string]string{"go": "rust", "rust": "go"}[owner]
				}
				file = fmt.Sprintf("%s-%s-%d.pb", owner, run.mode, step)
			}
			raw, err := os.ReadFile(filepath.Join(filepath.Dir(dir), file))
			require.NoError(t, err)
			req := new(m.ApplyTaskQueueUserDataReplicationEventRequest)
			require.NoError(t, proto.Unmarshal(raw, req))
			require.Equal(t, "7d3b1a52-6f0e-4c0b-9d53-0a5f6f1f0a01", req.NamespaceId)
			req.NamespaceId = id
			q := "migration-seed-" + string(ch)
			require.Equal(t, q, req.TaskQueue)
			i := int64(ch - 'a')
			want := &p.TaskQueueUserData{Clock: &clock.HybridLogicalClock{WallClock: 100 + i, Version: int32(i + 1), ClusterId: 1}}
			require.True(t, proto.Equal(want, req.UserData))
			_, err = matching.ApplyTaskQueueUserDataReplicationEvent(ctx, req)
			require.NoError(t, err)
			versions[q]++
			got, err := matching.GetTaskQueueUserData(ctx, &m.GetTaskQueueUserDataRequest{NamespaceId: id, TaskQueue: q, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW})
			require.NoError(t, err)
			var version int64
			var data []byte
			require.NoError(t, db.QueryRow(ctx, "SELECT version,data FROM task_queue_user_data WHERE namespace_id=$1 AND task_queue_name=$2", key[:], q).Scan(&version, &data))
			stored := new(p.TaskQueueUserData)
			require.NoError(t, proto.Unmarshal(data, stored))
			_, err = fmt.Fprintf(trace, "%s %d %s sql=%d cache=%d clock=%d/%d/%d\n", run.mode+"-"+run.starter+"-"+run.order, step, q, version, got.GetUserData().GetVersion(), stored.GetClock().GetWallClock(), stored.GetClock().GetVersion(), stored.GetClock().GetClusterId())
			require.NoError(t, err)
			require.Equal(t, versions[q], version)
			require.Equal(t, version, got.GetUserData().GetVersion())
			require.True(t, proto.Equal(want, stored), stored.String())
			require.True(t, proto.Equal(want, got.GetUserData().GetData()))
		}
		rows, err := db.Query(ctx, "SELECT task_queue_name,version FROM task_queue_user_data WHERE namespace_id=$1", key[:])
		require.NoError(t, err)
		final := map[string]int64{}
		for rows.Next() {
			var q string
			var v int64
			require.NoError(t, rows.Scan(&q, &v))
			final[q] = v
		}
		require.NoError(t, rows.Err())
		require.Equal(t, versions, final)
	}
	var n int
	require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM queue WHERE queue_type=1").Scan(&n))
	require.Zero(t, n)
}
