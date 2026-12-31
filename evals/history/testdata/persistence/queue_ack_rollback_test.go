package tests

import (
	stdsql "database/sql"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.temporal.io/server/common/resolver"
)

func holdQueueAck(t *testing.T, f *dlqFixture, holder implementation) func() {
	t.Helper()
	if holder == inGo {
		db, err := sql.NewSQLDB(sqlplugin.DbKindMain, f.env.cfg, resolver.NewNoopResolver(), f.env.logger, metrics.NoopMetricsHandler)
		require.NoError(t, err)
		t.Cleanup(func() { db.Close() })
		tx, err := db.BeginTx(f.ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		result, err := tx.UpdateQueueMetadata(f.ctx, &sqlplugin.QueueMetadataRow{
			QueueType: p.NamespaceReplicationQueueType, Data: []byte("discard"), DataEncoding: "Proto3",
		})
		require.NoError(t, err)
		rows, err := result.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(1), rows)
		return func() { require.NoError(t, tx.Rollback()) }
	}

	conn, err := f.store.conn()
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(30*time.Second)))
	exchange := func(command, expected string) {
		t.Helper()
		_, err := conn.Write([]byte(command + "\n"))
		require.NoError(t, err)
		reply, err := conn.reader.ReadString('\n')
		require.NoError(t, err)
		require.Equal(t, expected+"\n", reply)
	}
	exchange(`{"method":"Queue.HoldAckForRollback"}`, "held")
	return func() { exchange("rollback", "rolled back") }
}

func observeAckWait(t *testing.T, f *dlqFixture, result <-chan error) {
	t.Helper()
	cfg := f.env.cfg
	var driver, dsn, query string
	switch os.Getenv("RUST_STORE_DB") {
	case "mysql":
		c := mysql.NewConfig()
		c.User, c.Passwd = cfg.User, cfg.Password
		c.Net, c.Addr, c.DBName = "tcp", cfg.ConnectAddr, cfg.DatabaseName
		driver, dsn = "mysql", c.FormatDSN()
		query = `SELECT COUNT(*) FROM performance_schema.data_locks
			WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME = 'queue_metadata'
			AND LOCK_TYPE = 'RECORD' AND LOCK_STATUS = 'WAITING'`
	case "postgresql":
		u := url.URL{Scheme: "postgres", User: url.UserPassword(cfg.User, cfg.Password),
			Host: cfg.ConnectAddr, Path: cfg.DatabaseName, RawQuery: "sslmode=disable"}
		driver, dsn = "pgx", u.String()
		query = `SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database()
			AND wait_event_type = 'Lock' AND query ILIKE '%update queue_metadata%'
			AND cardinality(pg_blocking_pids(pid)) > 0`
	case "sqlite":
		// SQLite has no lock wait catalog. The provisional UPDATE owns the
		// file's writer lock. Require the other process to remain pending.
		select {
		case err := <-result:
			t.Fatalf("writer returned before rollback: %v", err)
		case <-time.After(250 * time.Millisecond):
		}
		return
	default:
		t.Fatal("unsupported SQL store")
	}
	db, err := stdsql.Open(driver, dsn)
	require.NoError(t, err)
	defer db.Close()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var waiting int
		require.NoError(t, db.QueryRowContext(f.ctx, query).Scan(&waiting))
		if waiting > 0 {
			return
		}
		require.True(t, time.Now().Before(deadline), "no acknowledgment lock wait observed")
		select {
		case err := <-result:
			t.Fatalf("writer returned before rollback: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestRustQueueAckRollback(t *testing.T) {
	fixture := newDLQFixture(t, unprotected)
	for _, holder := range []implementation{inGo, inRust} {
		t.Run(string(holder)+"Rollback", func(t *testing.T) {
			f := fixture.reset(t)
			goQueue, err := f.env.factory.goFactory.NewQueue(p.NamespaceReplicationQueueType)
			require.NoError(t, err)
			t.Cleanup(goQueue.Close)
			stores := map[implementation]p.Queue{inGo: goQueue, inRust: f.store}
			writer := stores[holder.other()]
			payload := []byte("committed by " + string(holder.other()))
			rollback := holdQueueAck(t, f, holder)
			result := make(chan error, 1)
			started := make(chan struct{})
			go func() {
				close(started)
				result <- writer.UpdateAckLevel(f.ctx, &p.InternalQueueMetadata{
					Version: 0,
					Blob:    &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: payload},
				})
			}()
			<-started
			observeAckWait(t, f, result)
			rollback()
			select {
			case err := <-result:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("writer remained blocked after rollback")
			}
			for _, reader := range stores {
				got, err := reader.GetAckLevels(f.ctx)
				require.NoError(t, err)
				require.Equal(t, int64(1), got.Version)
				require.Equal(t, payload, got.Blob.Data)
				require.Equal(t, enumspb.ENCODING_TYPE_PROTO3, got.Blob.EncodingType)
			}
		})
	}
}
