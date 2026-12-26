package cassandra_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/cassandra"
	driver "go.temporal.io/server/common/persistence/nosql/nosqlplugin/cassandra/gocql"
	"go.temporal.io/server/common/resolver"
)

func TestQuorum(t *testing.T) {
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
	cmd := exec.CommandContext(ctx, os.Getenv("RUST_QUORUM"))
	cmd.Stderr = os.Stderr
	input, err := cmd.StdinPipe()
	require.NoError(t, err)
	defer input.Close()
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	reader := bufio.NewScanner(out)
	require.NoError(t, cmd.Start())
	send := func(s string) { t.Helper(); _, err := fmt.Fprintln(input, s); require.NoError(t, err) }
	expect := func(s string) { t.Helper(); require.True(t, reader.Scan(), s); require.Equal(t, s, reader.Text()) }
	ring := func(s string) {
		t.Helper()
		out, err := exec.CommandContext(ctx, "bash", os.Getenv("RING_SCRIPT"), s).CombinedOutput()
		t.Log(string(out))
		require.NoError(t, err)
	}
	cas := func(version int64) error {
		ok, err := store.SaveClusterMetadata(ctx, &p.InternalSaveClusterMetadataRequest{ClusterName: "go", ClusterMetadata: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{16, byte(version + 1)}}, Version: version})
		if err == nil && !ok {
			return fmt.Errorf("not applied")
		}
		return err
	}
	member := func(port uint16) error {
		return store.UpsertClusterMembership(ctx, &p.UpsertClusterMembershipRequest{Role: p.Matching, HostID: bytes.Repeat([]byte{41}, 16), RPCAddress: net.ParseIP("127.0.0.1"), RPCPort: port, SessionStart: time.Now(), RecordExpiry: 15 * time.Minute})
	}
	members := func(id byte) (*p.GetClusterMembersResponse, error) {
		return store.GetClusterMembers(ctx, &p.GetClusterMembersRequest{RoleEquals: p.Matching, HostIDEquals: bytes.Repeat([]byte{id}, 16)})
	}
	metadata := func(name string) (*p.InternalGetClusterMetadataResponse, error) {
		return store.GetClusterMetadata(ctx, &p.InternalGetClusterMetadataRequest{ClusterName: name})
	}
	snapshot := func(stage string) (int64, uint16) {
		t.Helper()
		send(stage)
		var version int64
		var port uint16
		for i, name := range []string{"go", "rust"} {
			id := byte(41 + i)
			row, err := metadata(name)
			require.NoError(t, err)
			require.Contains(t, []int64{1, 2}, row.Version)
			require.Equal(t, []byte{16, byte(row.Version)}, row.ClusterMetadata.Data)
			m, err := members(id)
			require.NoError(t, err)
			require.Len(t, m.ActiveMembers, 1)
			endpoint := m.ActiveMembers[0].RPCPort
			base := uint16(id) * 100
			require.Contains(t, []uint16{base + 1, base + 2}, endpoint)
			if stage != "snapshot" {
				want := int64(1)
				if stage == "final" {
					want = 2
				}
				require.Equal(t, want, row.Version)
				require.Equal(t, base+uint16(want), endpoint)
			}
			state := fmt.Sprintf("%s %d %d", name, row.Version, endpoint)
			expect(state)
			t.Log(stage, state)
			if i == 0 {
				version, port = row.Version, endpoint
			}
		}
		expect(stage)
		return version, port
	}
	require.NoError(t, cas(0))
	require.NoError(t, member(4101))
	send("seed")
	expect("seed")
	snapshot("before")
	ring("freeze")
	send("pending")
	expect("pending")
	started := make(chan struct{}, 2)
	type outcome struct {
		op  string
		err error
	}
	pending := make(chan outcome, 2)
	go func() {
		started <- struct{}{}
		pending <- outcome{"CAS", cas(1)}
	}()
	go func() {
		started <- struct{}{}
		pending <- outcome{"membership", member(4102)}
	}()
	<-started
	<-started
	select {
	case err := <-pending:
		t.Fatalf("write finished before node loss: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	ring("quorum-loss")
	expect("interrupted")
	for range 2 {
		result := <-pending
		err := result.err
		t.Logf("Go interrupted %s %T %v", result.op, err, err)
		require.True(t, errors.As(err, new(*serviceerror.Unavailable)) || errors.As(err, new(*p.TimeoutError)))
	}
	send("down")
	_, a := metadata("go")
	_, b := members(41)
	for op, err := range map[string]error{"metadata": a, "members": b, "CAS": cas(2), "membership": member(4199)} {
		t.Logf("Go down %s %T %v", op, err, err)
		require.ErrorAs(t, err, new(*serviceerror.Unavailable))
	}
	expect("down")
	ring("restore")
	version, port := snapshot("snapshot")
	t.Logf("Go retry CAS=%t membership=%t", version == 1, port == 4101)
	send("retry")
	if version == 1 {
		require.NoError(t, cas(1))
	}
	if port == 4101 {
		require.NoError(t, member(4102))
	}
	expect("retry")
	snapshot("final")
	require.NoError(t, input.Close())
	require.NoError(t, cmd.Wait())
}
