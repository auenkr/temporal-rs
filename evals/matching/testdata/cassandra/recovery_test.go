package cassandra_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/gocql/gocql"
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

func TestRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	cfg := config.Cassandra{Hosts: os.Getenv("SEED"), Port: 9042, Keyspace: "matching_test"}
	logger := log.NewNoopLogger()
	session, err := driver.NewSession(func() (*gocql.ClusterConfig, error) {
		return driver.NewCassandraCluster(cfg, resolver.NewNoopResolver())
	}, logger, metrics.NoopMetricsHandler)
	require.NoError(t, err)
	store, err := cassandra.NewClusterMetadataStore(session, logger)
	require.NoError(t, err)
	defer store.Close()
	cmd := exec.CommandContext(ctx, os.Getenv("RUST_RECOVERY"))
	cmd.Stderr = os.Stderr
	input, err := cmd.StdinPipe()
	require.NoError(t, err)
	defer input.Close()
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	reader := bufio.NewScanner(out)
	require.NoError(t, cmd.Start())
	check := func(stage string, want ...uint16) {
		t.Helper()
		_, err := fmt.Fprintln(input, stage)
		require.NoError(t, err)
		require.True(t, reader.Scan(), stage)
		require.Equal(t, stage, reader.Text())
		members, err := store.GetClusterMembers(ctx, &p.GetClusterMembersRequest{RoleEquals: p.Matching})
		require.NoError(t, err)
		var ports []uint16
		for _, m := range members.ActiveMembers {
			ports = append(ports, m.RPCPort)
		}
		require.ElementsMatch(t, want, ports)
		t.Logf("Go and Rust stage=%s ports=%v", stage, ports)
	}
	start := time.Now().UTC()
	write := func(id byte, port uint16, ttl time.Duration) {
		t.Helper()
		require.NoError(t, store.UpsertClusterMembership(ctx, &p.UpsertClusterMembershipRequest{Role: p.Matching, HostID: bytes.Repeat([]byte{id}, 16), RPCAddress: net.ParseIP("127.0.0.1"), RPCPort: port, SessionStart: start, RecordExpiry: ttl}))
	}
	check("ready")
	write(1, 1, 10*time.Second)
	write(2, 2, 10*time.Second)
	check("initial", 1, 2, 3, 4)
	time.Sleep(4 * time.Second)
	// Renew the other implementation's row, leaving one control from each writer.
	write(3, 13, 16*time.Second)
	check("renew", 1, 12, 13, 4)
	time.Sleep(8 * time.Second)
	check("survived", 12, 13)
	time.Sleep(10 * time.Second)
	check("expired")
	ser := serialization.NewSerializer()
	for i, phase := range []string{"healthy", "loss", "recovery"} {
		if i > 0 {
			out, err := exec.CommandContext(ctx, "bash", os.Getenv("RING_SCRIPT"), phase).CombinedOutput()
			t.Log(string(out))
			require.NoError(t, err)
		}
		v := int64(2*i + 1)
		if i > 0 {
			prior, err := store.GetClusterMetadata(ctx, &p.InternalGetClusterMetadataRequest{ClusterName: "probe"})
			require.NoError(t, err)
			require.Equal(t, v-1, prior.Version)
			previous, err := ser.DeserializeClusterMetadata(prior.ClusterMetadata)
			require.NoError(t, err)
			require.Equal(t, fmt.Sprintf("rust-%d", v-1), previous.ClusterAddress)
			check("before-"+phase+"-write", 4998+uint16(v), 5998+uint16(v))
		}
		blob, err := ser.SerializeClusterMetadata(&pb.ClusterMetadata{ClusterName: "probe", ClusterAddress: fmt.Sprintf("go-%d", v), HistoryShardCount: 16})
		require.NoError(t, err)
		req := &p.InternalSaveClusterMetadataRequest{ClusterName: "probe", ClusterMetadata: blob, Version: v - 1}
		ok, err := store.SaveClusterMetadata(ctx, req)
		require.NoError(t, err)
		require.True(t, ok)
		write(5, 5000+uint16(v), 15*time.Minute)
		check(fmt.Sprint(v), 5000+uint16(v), 6000+uint16(v))
		req.Version = v
		_, err = store.SaveClusterMetadata(ctx, req)
		require.ErrorAs(t, err, new(*serviceerror.Unavailable))
		r, err := store.GetClusterMetadata(ctx, &p.InternalGetClusterMetadataRequest{ClusterName: "probe"})
		require.NoError(t, err)
		require.Equal(t, v+1, r.Version)
		m, err := ser.DeserializeClusterMetadata(r.ClusterMetadata)
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("rust-%d", v+1), m.ClusterAddress)
		t.Logf("%s version=%d both stale writes rejected", phase, r.Version)
	}
	require.NoError(t, input.Close())
	require.NoError(t, cmd.Wait())
}
