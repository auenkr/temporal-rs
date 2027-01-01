package mysqlcontinue

import (
	"database/sql"
	"math"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	storeSQL "go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.temporal.io/server/common/resolver"
)

func metadataBoundaries(t *testing.T, db *sql.DB, cfg config.SQL) {
	ctx := t.Context()
	const id = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	f := storeSQL.NewFactory(cfg, resolver.NewNoopResolver(), "test", log.NewNoopLogger(), metrics.NoopMetricsHandler, serialization.NewSerializer())
	ns, err := f.NewMetadataStore()
	require.NoError(t, err)
	defer ns.Close()
	cluster, err := f.NewClusterMetadataStore()
	require.NoError(t, err)
	defer cluster.Close()
	nexus, err := f.NewNexusEndpointStore()
	require.NoError(t, err)
	defer nexus.Close()
	blob := func(b byte) *commonpb.DataBlob {
		return &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{b}}
	}
	_, err = ns.CreateNamespace(ctx, &p.InternalCreateNamespaceRequest{ID: id, Name: "boundary", Namespace: blob(1)})
	require.NoError(t, err)
	saveCluster := func(v int64, b byte) error {
		saved, err := cluster.SaveClusterMetadata(ctx, &p.InternalSaveClusterMetadataRequest{
			ClusterName: "boundary", ClusterMetadata: blob(b), Version: v,
		})
		if saved != (err == nil) {
			panic("unexpected cluster save flag")
		}
		return err
	}
	saveNexus := func(table, endpoint int64, b byte) error {
		return nexus.CreateOrUpdateNexusEndpoint(ctx, &p.InternalCreateOrUpdateNexusEndpointRequest{
			LastKnownTableVersion: table, Endpoint: p.InternalNexusEndpoint{ID: id, Version: endpoint, Data: blob(b)},
		})
	}
	require.NoError(t, saveCluster(0, 1))
	require.NoError(t, saveNexus(0, 0, 1))
	for kind, table := range []string{"namespace_metadata", "cluster_metadata_info", "nexus_endpoints_partition_status"} {
		gate := int32(250 + 10*kind)
		write := func(v int64, b byte) error {
			switch kind {
			case 0:
				return ns.UpdateNamespace(ctx, &p.InternalUpdateNamespaceRequest{
					Id: id, Name: "boundary", Namespace: blob(b), NotificationVersion: v,
				})
			case 1:
				return saveCluster(v, b)
			default:
				return saveNexus(v, v, b)
			}
		}
		check := func(v int64, b byte) {
			t.Helper()
			query := []string{
				"SELECT m.notification_version,n.notification_version,n.data FROM namespace_metadata m JOIN namespaces n ON m.partition_id=n.partition_id WHERE n.name='boundary'",
				"SELECT version,version,data FROM cluster_metadata_info WHERE cluster_name='boundary'",
				"SELECT s.version,e.version,e.data FROM nexus_endpoints_partition_status s CROSS JOIN nexus_endpoints e",
			}[kind]
			var actual, row int64
			var data []byte
			require.NoError(t, db.QueryRowContext(ctx, query).Scan(&actual, &row, &data))
			require.Equal(t, v, actual)
			if kind == 0 {
				v--
			}
			require.Equal(t, v, row)
			require.Equal(t, []byte{b}, data)
		}
		seed := func() {
			query := []string{
				"UPDATE namespace_metadata SET notification_version=9223372036854775807 WHERE partition_id=54321",
				"UPDATE cluster_metadata_info SET version=9223372036854775807 WHERE cluster_name='boundary'",
				"UPDATE nexus_endpoints_partition_status SET version=9223372036854775807 WHERE id=0",
			}[kind]
			_, err := db.ExecContext(ctx, query)
			require.NoError(t, err)
			if kind == 0 {
				_, err = db.ExecContext(ctx, "UPDATE namespaces SET notification_version=9223372036854775806 WHERE name='boundary'")
				require.NoError(t, err)
			}
			if kind == 2 {
				_, err = db.ExecContext(ctx, "UPDATE nexus_endpoints SET version=9223372036854775807")
				require.NoError(t, err)
			}
		}
		start := func(step int32) {
			require.NoError(t, os.WriteFile(marker(gate+step, "start"), nil, 0600))
			awaitFile(t, gate+step, "ready")
		}
		done := func(step int32) bool {
			awaitFile(t, gate+step, "done")
			if _, err := os.Stat(marker(gate+step, "ok")); err == nil {
				return true
			}
			_, err := os.Stat(marker(gate+step, "stale"))
			require.NoError(t, err)
			return false
		}
		seed()
		if kind == 2 {
			err = saveNexus(math.MaxInt64, math.MaxInt64-1, 9)
		} else {
			err = write(math.MaxInt64-1, 9)
		}
		require.ErrorAs(t, err, new(*serviceerror.Unavailable))
		check(math.MaxInt64, 1)
		require.NoError(t, write(math.MaxInt64, 10))
		check(math.MinInt64, 10)
		seed()
		start(0)
		require.False(t, done(0))
		check(math.MaxInt64, 10)
		start(1)
		require.True(t, done(1))
		check(math.MinInt64, 21)

		// Hold the serialization row until both store calls are waiting in SQL.
		holder, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer holder.Rollback()
		var one int
		require.NoError(t, holder.QueryRowContext(ctx, "SELECT 1 FROM "+table+" FOR UPDATE").Scan(&one))
		result := make(chan error, 1)
		go func() { result <- write(math.MinInt64, 12) }()
		waiters := "SELECT COUNT(DISTINCT REQUESTING_THREAD_ID) FROM performance_schema.data_lock_waits"
		if cfg.PluginName == sqlplugin.PluginNamePostgreSQL {
			waiters = "SELECT COUNT(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND cardinality(pg_blocking_pids(pid))>0"
		}
		waitFor := func(expected int) {
			t.Helper()
			require.Eventually(t, func() bool {
				var n int
				return db.QueryRowContext(ctx, waiters).Scan(&n) == nil && n == expected
			}, 10*time.Second, 20*time.Millisecond)
		}
		waitFor(1)
		start(2)
		waitFor(2)
		require.NoError(t, holder.Rollback())
		goErr := <-result
		rustWon := done(2)
		require.NoError(t, goErr)
		require.False(t, rustWon)
		winner := byte(12)
		check(math.MinInt64+1, winner)
		start(3)
		require.False(t, done(3))
		require.ErrorAs(t, write(math.MinInt64, 13), new(*serviceerror.Unavailable))
		check(math.MinInt64+1, winner)
		start(4)
		require.True(t, done(4))
		check(math.MinInt64+2, 24)
		require.NoError(t, write(math.MinInt64+2, 15))
		check(math.MinInt64+3, 15)
		t.Logf("verified %s wrap, two SQL waiters, stale rollback and retries rustWon=%t", table, rustWon)
	}
}
