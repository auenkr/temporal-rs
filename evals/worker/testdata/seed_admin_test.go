package frontend

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"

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

// Each invocation reopens the source database. Only the fetch carrying the
// processed cursor can advance the initial standby acknowledgment.
func TestSeedAdminPostgres(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	mode, starter := os.Getenv("MODE"), os.Getenv("STARTER")
	require.Contains(t, []string{"mid", "boundary"}, mode)
	require.Contains(t, []string{"go", "rust"}, starter)
	db := "temporal_seed_" + mode + "_" + starter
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
		for id := 6; id <= 9; id++ {
			publish(id)
		}
		if mode == "mid" {
			publish(10)
		}
		require.NoError(t, q.UpdateAckLevel(ctx, 5, "standby"))
		require.EqualValues(t, 5, ack())
		return
	case "before", "after", "final":
		want := int64(10)
		if os.Getenv("FETCH") == "before" {
			want = 5
		}
		require.Equal(t, want, ack())
		t.Logf("%s %s durable ack=%d", db, os.Getenv("FETCH"), want)
		return
	}
	step, err := strconv.Atoi(os.Getenv("FETCH"))
	require.NoError(t, err)
	base := filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("%s-%s-%d", mode, starter, step))
	raw, err := os.ReadFile(base + "-request.pb")
	require.NoError(t, err)
	req := new(adminservice.GetNamespaceReplicationMessagesRequest)
	require.NoError(t, proto.Unmarshal(raw, req))
	cursor := []int64{-1, -1, 10, -1}[step]
	require.Equal(t, "standby", req.ClusterName)
	require.Equal(t, cursor, req.LastRetrievedMessageId)
	require.Equal(t, cursor, req.LastProcessedMessageId)
	before := ack()
	require.Equal(t, []int64{5, 5, 5, 10}[step], before)
	if mode == "boundary" && step == 1 {
		publish(10)
	}
	h := &AdminHandler{namespaceReplicationQueue: q, logger: logger}
	resp, err := h.GetNamespaceReplicationMessages(ctx, req)
	require.NoError(t, err)
	last := int64(10)
	if mode == "boundary" && step == 0 {
		last = 9
	}
	require.Equal(t, last, resp.Messages.LastRetrievedMessageId)
	count := 0
	if step < 2 {
		count = int(last) - 5
	}
	require.Len(t, resp.Messages.ReplicationTasks, count)
	for i, task := range resp.Messages.ReplicationTasks {
		require.EqualValues(t, 6+i, task.SourceTaskId)
	}
	after := ack()
	require.Equal(t, []int64{5, 5, 10, 10}[step], after)
	t.Logf("%s fetch=%d cursor=%d ack=%d->%d tasks=%d", db, step, cursor, before, after, count)
	raw, err = proto.Marshal(resp)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(base+"-response.pb", raw, 0600))
}
