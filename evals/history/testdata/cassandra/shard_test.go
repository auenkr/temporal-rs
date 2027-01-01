package cassandra_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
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

func TestShardHandoff(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cfg := config.Cassandra{Hosts: "127.0.0.1", Port: 9042, Keyspace: "matching_test"}
	logger := log.NewNoopLogger()
	session, err := driver.NewSession(func() (*gocql.ClusterConfig, error) {
		return driver.NewCassandraCluster(cfg, resolver.NewNoopResolver())
	}, logger, metrics.NoopMetricsHandler)
	require.NoError(t, err)
	store := cassandra.NewShardStore("alpha", session, logger)
	defer store.Close()
	ser := serialization.NewSerializer()
	create := func(id int32, version int64) {
		_, err := store.GetOrCreateShard(ctx, &p.InternalGetOrCreateShardRequest{
			ShardID: id,
			CreateShardInfo: func() (int64, *commonpb.DataBlob, error) {
				blob, err := ser.ShardInfoToBlob(&pb.ShardInfo{
					ShardId: id, RangeId: version, Owner: "go", ReplicationDlqAckLevel: map[string]int64{"remote": 88},
				})
				return version, blob, err
			},
		})
		require.NoError(t, err)
	}
	_, err = store.GetOrCreateShard(ctx, &p.InternalGetOrCreateShardRequest{ShardID: 41})
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
	create(41, 7)
	dir := t.TempDir()
	cmd := exec.CommandContext(ctx, os.Getenv("RUST_HANDOFF"), dir)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	require.NoError(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	require.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(dir, "miss"))
		return err == nil
	}, 30*time.Second, 20*time.Millisecond)
	create(43, 13)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "created"), nil, 0600))
	require.NoError(t, cmd.Wait())
	for id, version := range map[int32]int64{41: 8, 42: 11, 43: 13} {
		read := func() *pb.ShardInfo {
			row, err := store.GetOrCreateShard(ctx, &p.InternalGetOrCreateShardRequest{ShardID: id})
			require.NoError(t, err)
			info, err := ser.ShardInfoFromBlob(row.ShardInfo)
			require.NoError(t, err)
			require.Equal(t, id, info.ShardId)
			return info
		}
		info := read()
		require.Equal(t, version, info.RangeId)
		if id != 43 {
			require.Equal(t, "rust", info.Owner)
			require.NotNil(t, info.UpdateTime)
		}
		if id != 42 {
			require.EqualValues(t, 88, info.ReplicationDlqAckLevel["remote"])
		}
		assert := func(v int64) error {
			return store.AssertShardOwnership(ctx, &p.AssertShardOwnershipRequest{ShardID: id, RangeID: v})
		}
		require.NoError(t, assert(version))
		require.ErrorAs(t, assert(version-1), new(*p.ShardOwnershipLostError))
		info.Owner, info.RangeId = "go-again", version+1
		blob, err := ser.ShardInfoToBlob(info)
		require.NoError(t, err)
		req := &p.InternalUpdateShardRequest{ShardID: id, RangeID: version + 1, PreviousRangeID: version - 1, ShardInfo: blob}
		require.ErrorAs(t, store.UpdateShard(ctx, req), new(*p.ShardOwnershipLostError))
		require.Equal(t, version, read().RangeId)
		req.PreviousRangeID = version
		require.NoError(t, store.UpdateShard(ctx, req))
		require.NoError(t, assert(version+1))
		require.Equal(t, "go-again", read().Owner)
		t.Logf("verified shard %d at range %d", id, version+1)
	}
}
