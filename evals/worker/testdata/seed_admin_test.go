package frontend

import (
	"context"
	"fmt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/peer"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/adminservice/v1"
	rep "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/resolver"
	"google.golang.org/protobuf/proto"
)

// One loopback Admin server spans all three Worker processes per case.
// Separate probes reopen PostgreSQL after each process exit.
func TestSeedAdminPostgres(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	mode, starter := os.Getenv("MODE"), os.Getenv("STARTER")
	require.Contains(t, []string{"pre", "post", "open", "update", "lost", "recovery", "durable", "same", "mixed", "stale", "fresh", "stalesame", "freshsame"}, mode)
	require.Contains(t, []string{"go", "rust"}, starter)
	source := os.Getenv("SOURCE_ADMIN")
	require.Contains(t, []string{"go", "rust"}, source)
	target := os.Getenv("GLOBAL_KIND")
	require.Contains(t, []string{"go", "rust"}, target)
	db := "temporal_seed_" + mode + "_" + starter + "_" + source + "_" + target
	cfg := config.SQL{PluginName: postgresql.PluginName, DatabaseName: db, User: "temporal", Password: "temporal", ConnectAddr: "127.0.0.1:5432", ConnectProtocol: "tcp", MaxConns: 4, MaxIdleConns: 1}
	logger := log.NewNoopLogger()
	serializer := serialization.NewSerializer()
	f := sql.NewFactory(cfg, resolver.NewNoopResolver(), "active", logger, metrics.NoopMetricsHandler, serializer)
	defer f.Close()
	store, err := f.NewQueue(persistence.NamespaceReplicationQueueType)
	require.NoError(t, err)
	q, err := persistence.NewNamespaceReplicationQueue(store, serializer, "active", metrics.NoopMetricsHandler, logger)
	require.NoError(t, err)
	defer q.Close()
	ctx := t.Context()
	publish := func(id int) {
		raw, err := os.ReadFile(filepath.Join(os.Getenv("SEEDS"), fmt.Sprintf("partial-go-go-after-%d.pb", id)))
		require.NoError(t, err)
		task := new(rep.ReplicationTask)
		require.NoError(t, proto.Unmarshal(raw, task))
		task.GetTaskQueueUserDataAttributes().NamespaceId = "7d3b1a52-6f0e-4c0b-9d53-0a5f6f1f0a01"
		if os.Getenv("SEED_SCOPE") == "routing" && id == 9 {
			task.GetTaskQueueUserDataAttributes().UserData = seedRoute(false)
		}
		require.NoError(t, q.Publish(ctx, task))
	}
	ack := func() int64 {
		levels, err := q.GetAckLevels(ctx)
		require.NoError(t, err)
		require.Contains(t, levels, "standby")
		return levels["standby"]
	}
	switch os.Getenv("FETCH") {
	case "setup":
		for range 6 {
			publish(6)
		} // IDs 0..5 must be skipped by the stored cursor.
		for id := 6; id <= 10; id++ {
			publish(id)
		}

		require.NoError(t, q.UpdateAckLevel(ctx, 5, "standby"))
		require.EqualValues(t, 5, ack())
		return
	case "health":
		conn, err := grpc.NewClient("127.0.0.1:17233", grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer conn.Close()
		require.Eventually(t, func() bool {
			probe, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			result, err := health.NewHealthClient(conn).Check(probe, &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.WorkflowService"})
			return err == nil && result.Status == health.HealthCheckResponse_SERVING
		}, 45*time.Second, 250*time.Millisecond)
		return
	case "overlap", "firstcommit", "newer", "recovered", "committed", "open", "before", "redelivered", "after", "final":
		want := int64(10)
		if os.Getenv("FETCH") == "overlap" || os.Getenv("FETCH") == "firstcommit" || os.Getenv("FETCH") == "newer" || os.Getenv("FETCH") == "recovered" || os.Getenv("FETCH") == "committed" || os.Getenv("FETCH") == "open" || os.Getenv("FETCH") == "before" || os.Getenv("FETCH") == "redelivered" {
			want = 5
		}
		require.Equal(t, want, ack())
		t.Logf("%s %s durable ack=%d", db, os.Getenv("FETCH"), want)

		return
	case "serve":
	default:
		t.Fatal("unknown source operation")
	}
	type observation struct {
		req           *adminservice.GetNamespaceReplicationMessagesRequest
		resp          *adminservice.GetNamespaceReplicationMessagesResponse
		before, after int64
		remote        string
	}
	calls := make(chan observation, 4)
	inspect := func(ctx context.Context, r any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod != adminservice.AdminService_GetNamespaceReplicationMessages_FullMethodName {
			return nil, fmt.Errorf("unexpected method %s", info.FullMethod)
		}
		client, ok := peer.FromContext(ctx)
		if !ok {
			return nil, fmt.Errorf("missing gRPC peer")
		}
		before, err := q.GetAckLevels(ctx)
		if err != nil {
			return nil, err
		}
		result, err := handler(ctx, r)
		if err != nil {
			return nil, err
		}
		after, err := q.GetAckLevels(ctx)
		if err != nil {
			return nil, err
		}
		calls <- observation{r.(*adminservice.GetNamespaceReplicationMessagesRequest), result.(*adminservice.GetNamespaceReplicationMessagesResponse), before["standby"], after["standby"], client.Addr.String()}
		return result, nil
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:17439")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.UnaryInterceptor(inspect))
	defer server.Stop()
	adminservice.RegisterAdminServiceServer(server, &AdminHandler{namespaceReplicationQueue: q, logger: logger})
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	require.NoError(t, os.WriteFile(os.Getenv("ADMIN_READY"), []byte("ready"), 0600))
	for step, cursor := range []int64{-1, -1, 10, -1} {
		var call observation
		select {
		case call = <-calls:
		case err := <-done:
			t.Fatalf("Admin stopped early %v", err)
		case <-time.After(120 * time.Second):
			t.Fatalf("missing fetch %d", step)
		}
		req, resp := call.req, call.resp
		require.Equal(t, "standby", req.ClusterName)
		require.Equal(t, cursor, req.LastRetrievedMessageId)
		require.Equal(t, cursor, req.LastProcessedMessageId)
		require.Equal(t, []int64{5, 5, 5, 10}[step], call.before)
		require.Equal(t, []int64{5, 5, 10, 10}[step], call.after)
		last := int64(10)

		require.Equal(t, last, resp.Messages.LastRetrievedMessageId)
		count := 0
		if step < 2 {
			count = int(last) - 5
		}
		require.Len(t, resp.Messages.ReplicationTasks, count)
		for i, task := range resp.Messages.ReplicationTasks {
			require.EqualValues(t, 6+i, task.SourceTaskId)
		}

		t.Logf("%s grpc peer=%s fetch=%d cursor=%d ack=%d->%d tasks=%d", db, call.remote, step, cursor, call.before, call.after, count)
	}
	server.GracefulStop()
	require.NoError(t, <-done)
	require.Empty(t, calls)
}
