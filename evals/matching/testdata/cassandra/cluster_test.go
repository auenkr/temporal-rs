package cassandra_test

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/cassandra"
	driver "go.temporal.io/server/common/persistence/nosql/nosqlplugin/cassandra/gocql"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/resolver"
)

func TestClusterHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cfg := config.Cassandra{Hosts: "127.0.0.1", Port: 9042, Keyspace: "matching_test"}
	logger := log.NewNoopLogger()
	session, err := driver.NewSession(func() (*gocql.ClusterConfig, error) {
		return driver.NewCassandraCluster(cfg, resolver.NewNoopResolver())
	}, logger, metrics.NoopMetricsHandler)
	require.NoError(t, err)
	store, err := cassandra.NewClusterMetadataStore(session, logger)
	require.NoError(t, err)
	defer store.Close()
	ser := serialization.NewSerializer()
	for _, name := range []string{"alpha", "beta", "remove"} {
		blob, err := ser.SerializeClusterMetadata(&pb.ClusterMetadata{ClusterName: name, HistoryShardCount: 16})
		require.NoError(t, err)
		ok, err := store.SaveClusterMetadata(ctx, &p.InternalSaveClusterMetadataRequest{ClusterName: name, ClusterMetadata: blob})
		require.NoError(t, err)
		require.True(t, ok)
	}
	page, err := store.ListClusterMetadata(ctx, &p.InternalListClusterMetadataRequest{PageSize: 1})
	require.NoError(t, err)
	require.NotEmpty(t, page.NextPageToken)
	path := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(path, page.NextPageToken, 0600))
	id := uuid.MustParse("11111111-1111-4111-8111-111111111111")
	start := time.Now().UTC().Truncate(time.Millisecond)
	require.NoError(t, store.UpsertClusterMembership(ctx, &p.UpsertClusterMembershipRequest{Role: p.Matching, HostID: id[:], RPCAddress: net.ParseIP("127.0.0.1"), RPCPort: 7235, SessionStart: start, RecordExpiry: 2 * time.Minute}))
	out, err := exec.CommandContext(ctx, os.Getenv("RUST_HANDOFF"), path).CombinedOutput()
	require.NoError(t, err, string(out))
	token, err := os.ReadFile(path)
	require.NoError(t, err)
	page, err = store.ListClusterMetadata(ctx, &p.InternalListClusterMetadataRequest{PageSize: 1, NextPageToken: token})
	require.NoError(t, err)
	require.Len(t, page.ClusterMetadata, 1)
	m, err := ser.DeserializeClusterMetadata(page.ClusterMetadata[0].ClusterMetadata)
	require.NoError(t, err)
	require.Equal(t, "beta", m.ClusterName)
	for name, version := range map[string]int64{"alpha": 2, "gamma": 1} {
		r, err := store.GetClusterMetadata(ctx, &p.InternalGetClusterMetadataRequest{ClusterName: name})
		require.NoError(t, err)
		require.Equal(t, version, r.Version)
		m, err := ser.DeserializeClusterMetadata(r.ClusterMetadata)
		require.NoError(t, err)
		require.Equal(t, name, m.ClusterName)
		require.Equal(t, "rust:7233", m.ClusterAddress)
		_, err = store.SaveClusterMetadata(ctx, &p.InternalSaveClusterMetadataRequest{ClusterName: name, Version: version - 1, ClusterMetadata: r.ClusterMetadata})
		require.ErrorAs(t, err, new(*serviceerror.Unavailable))
	}
	_, err = store.GetClusterMetadata(ctx, &p.InternalGetClusterMetadataRequest{ClusterName: "remove"})
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
	members, err := store.GetClusterMembers(ctx, &p.GetClusterMembersRequest{RoleEquals: p.Matching, RPCAddressEquals: net.ParseIP("::1"), LastHeartbeatWithin: time.Minute})
	require.NoError(t, err)
	require.Len(t, members.ActiveMembers, 2)
	for _, member := range members.ActiveMembers {
		require.True(t, start.Equal(member.SessionStart))
		require.WithinDuration(t, time.Now().Add(90*time.Second), member.RecordExpiry, 10*time.Second)
		if member.RPCPort == 7236 {
			require.Equal(t, id[:], member.HostID)
		} else {
			require.Equal(t, uint16(7237), member.RPCPort)
		}
	}
}
