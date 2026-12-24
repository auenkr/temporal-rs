// Run against the eval database using the pinned Go server's own SQL shard store.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"time"

	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/resolver"
)

func main() {
	shard, err := strconv.ParseInt(os.Args[1], 10, 32)
	if err != nil {
		panic(err)
	}
	old, err := strconv.ParseInt(os.Args[2], 10, 64)
	if err != nil {
		panic(err)
	}
	cfg := config.SQL{
		User: os.Getenv("SQL_USER"), Password: os.Getenv("SQL_PASSWORD"),
		ConnectAddr:     net.JoinHostPort(os.Getenv("SQL_HOST"), os.Getenv("SQL_PORT")),
		ConnectProtocol: "tcp", DatabaseName: os.Getenv("DBNAME"), PluginName: postgresql.PluginName,
	}
	codec := serialization.NewSerializer()
	factory := sql.NewFactory(cfg, resolver.NewNoopResolver(), "active", log.NewNoopLogger(), metrics.NoopMetricsHandler, codec)
	defer factory.Close()
	store, err := factory.NewShardStore()
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	id := int32(shard)
	row, err := store.GetOrCreateShard(ctx, &p.InternalGetOrCreateShardRequest{ShardID: id})
	if err != nil {
		panic(err)
	}
	info, err := codec.ShardInfoFromBlob(row.ShardInfo)
	if err != nil {
		panic(err)
	}
	if info.RangeId <= old {
		panic("replacement has no newer range")
	}
	var lost *p.ShardOwnershipLostError
	err = store.AssertShardOwnership(ctx, &p.AssertShardOwnershipRequest{ShardID: id, RangeID: old})
	if !errors.As(err, &lost) {
		panic(fmt.Sprintf("stale ownership check: %v", err))
	}
	err = store.UpdateShard(ctx, &p.InternalUpdateShardRequest{
		ShardID: id, RangeID: info.RangeId, Owner: info.Owner, ShardInfo: row.ShardInfo, PreviousRangeID: old,
	})
	if !errors.As(err, &lost) {
		panic(fmt.Sprintf("stale checkpoint was not fenced: %v", err))
	}
	if err := store.AssertShardOwnership(ctx, &p.AssertShardOwnershipRequest{ShardID: id, RangeID: info.RangeId}); err != nil {
		panic(err)
	}
	fmt.Printf("SQL shard %d fenced previous range %d and accepted current range %d\n", id, old, info.RangeId)
}
