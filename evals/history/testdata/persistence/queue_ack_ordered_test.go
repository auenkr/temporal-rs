package tests

import (
	stdsql "database/sql"
	"os"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	p "go.temporal.io/server/common/persistence"
)

// TestRustMySQLQueueAckOrdered controls lock arrival separately from the free races.
func TestRustMySQLQueueAckOrdered(t *testing.T) {
	if os.Getenv("RUST_STORE_DB") != "mysql" {
		t.Skip("requires MySQL performance_schema.data_locks")
	}
	f := newDLQFixture(t, unprotected).reset(t)
	goQueue, err := f.env.factory.goFactory.NewQueue(p.NamespaceReplicationQueueType)
	require.NoError(t, err)
	defer goQueue.Close()

	cfg := f.env.cfg
	dsn := mysql.NewConfig()
	dsn.User, dsn.Passwd = cfg.User, cfg.Password
	dsn.Net, dsn.Addr, dsn.DBName = "tcp", cfg.ConnectAddr, cfg.DatabaseName
	db, err := stdsql.Open("mysql", dsn.FormatDSN())
	require.NoError(t, err)
	defer db.Close()
	gate, err := db.BeginTx(f.ctx, nil)
	require.NoError(t, err)
	defer gate.Rollback()
	var version int64
	require.NoError(t, gate.QueryRowContext(f.ctx,
		"SELECT version FROM queue_metadata WHERE queue_type = 1 FOR UPDATE").Scan(&version))
	require.Zero(t, version)

	// Only the two store calls access this disposable database's locked row.
	// Observe each queued request before proceeding, independent of bridge latency.
	waitFor := func(want int) {
		t.Helper()
		require.Eventually(t, func() bool {
			var waiting int
			err := db.QueryRowContext(f.ctx, `SELECT COUNT(DISTINCT ENGINE_TRANSACTION_ID)
				FROM performance_schema.data_locks
				WHERE OBJECT_SCHEMA = ? AND OBJECT_NAME = 'queue_metadata'
				AND LOCK_TYPE = 'RECORD' AND LOCK_STATUS = 'WAITING'`, cfg.DatabaseName).Scan(&waiting)
			return err == nil && waiting == want
		}, 10*time.Second, 10*time.Millisecond, "expected %d waiting transactions", want)
	}
	write := func(store p.Queue, payload string) <-chan error {
		result := make(chan error, 1)
		go func() {
			result <- store.UpdateAckLevel(f.ctx, &p.InternalQueueMetadata{
				Version: version,
				Blob: &commonpb.DataBlob{
					EncodingType: enumspb.ENCODING_TYPE_PROTO3,
					Data:         []byte(payload),
				},
			})
		}()
		return result
	}
	rustResult := write(f.store, "rust")
	waitFor(1)
	goResult := write(goQueue, "go")
	waitFor(2)
	require.NoError(t, gate.Commit())
	rustErr, goErr := <-rustResult, <-goResult
	require.NoError(t, rustErr)
	require.ErrorAs(t, goErr, new(*serviceerror.Unavailable))
	require.EqualError(t, goErr, "UpdateAckLevel operation encountered concurrent write.")
	for _, reader := range []p.Queue{goQueue, f.store} {
		got, err := reader.GetAckLevels(f.ctx)
		require.NoError(t, err)
		require.Equal(t, version+1, got.Version)
		require.Equal(t, []byte("rust"), got.Blob.Data)
		require.Equal(t, enumspb.ENCODING_TYPE_PROTO3, got.Blob.EncodingType)
	}
}
