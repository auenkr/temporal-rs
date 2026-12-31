package fixture

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	store "go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/sqlite"
	"go.temporal.io/server/common/resolver"
)

// Only a new file in the test's private directory is ever opened.
func TestMixedWriterFloor(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "fixture.db")
	db, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	defer db.Close()
	exec := func(statement string, args ...any) {
		_, err := db.Exec(statement, args...)
		require.NoError(t, err)
	}
	exec("CREATE TABLE queue(queue_type INT NOT NULL, message_id BIGINT NOT NULL, message_payload BLOB NOT NULL, message_encoding VARCHAR(16) NOT NULL, PRIMARY KEY(queue_type,message_id))")
	open := func() (*store.Factory, persistence.Queue) {
		f := store.NewFactory(config.SQL{PluginName: sqlite.PluginName, DatabaseName: path},
			resolver.NewNoopResolver(), "fixture", log.NewNoopLogger(), metrics.NoopMetricsHandler, serialization.NewSerializer())
		q, err := f.NewQueue(persistence.NamespaceReplicationQueueType)
		require.NoError(t, err)
		return f, q
	}
	f, q := open()
	legacy := func(label string, want int64) {
		reported, err := q.EnqueueMessageToDLQ(ctx, &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte(label)})
		require.NoError(t, err)
		var actual int64
		require.NoError(t, db.QueryRow("SELECT message_id FROM queue WHERE queue_type=-1 AND message_payload=?", []byte(label)).Scan(&actual))
		require.Equal(t, want, actual)
		t.Logf("%s reported=%d stored=%d", label, reported, actual)
	}
	drain := func(end int64) {
		require.NoError(t, q.RangeDeleteMessagesFromDLQ(ctx, -1, end))
	}
	legacy("old-a", 0)
	legacy("old-b", 1)
	_, cursor, err := q.ReadMessagesFromDLQ(ctx, -1, 1, 1, nil)
	require.NoError(t, err)
	require.Len(t, cursor, 8)
	drain(1)
	// A known historical maximum survives the empty queue. A legacy insert
	// proposes 0, so enforce the floor on every insert, including rollback.
	exec("CREATE TABLE floor(id INTEGER NOT NULL)")
	exec("INSERT INTO floor VALUES (1)")
	exec(`CREATE TRIGGER allocate AFTER INSERT ON queue WHEN NEW.queue_type=-1 BEGIN
		UPDATE floor SET id=MAX(id+1,NEW.message_id);
		UPDATE queue SET message_id=(SELECT id FROM floor)
			WHERE queue_type=-1 AND message_id=NEW.message_id;
	END`)
	const insert = "INSERT INTO queue SELECT -1,id+1,?,'Proto3' FROM floor"
	tx, err := db.Begin()
	require.NoError(t, err)
	_, err = tx.Exec(insert, []byte("aborted"))
	require.NoError(t, err)
	require.NoError(t, tx.Rollback())
	exec(insert, []byte("new"))
	legacy("mixed", 3)
	rows, _, err := q.ReadMessagesFromDLQ(ctx, 1, 3, 10, nil)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, int64(2), rows[0].ID)
	require.Equal(t, "new", string(rows[0].Data))
	require.Equal(t, int64(3), rows[1].ID)
	require.Equal(t, "mixed", string(rows[1].Data))
	drain(3)
	f.Close()
	require.NoError(t, db.Close())
	db, err = sql.Open("sqlite", path)
	require.NoError(t, err)
	defer db.Close()
	f, q = open()
	defer f.Close()
	legacy("rollback-enforced", 4)
	drain(1) // an old finite bound must not remove the new generation
	rows, _, err = q.ReadMessagesFromDLQ(ctx, 3, 4, 10, nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "rollback-enforced", string(rows[0].Data))
	drain(4)
	exec("DROP TRIGGER allocate")
	legacy("rollback-bypass", 0)
	rows, _, err = q.ReadMessagesFromDLQ(ctx, -1, 4, 10, cursor)
	require.NoError(t, err)
	require.Empty(t, rows)
	drain(1)
	rows, _, err = q.ReadMessagesFromDLQ(ctx, -1, 4, 10, nil)
	require.NoError(t, err)
	require.Empty(t, rows)
	var floor int64
	require.NoError(t, db.QueryRow("SELECT id FROM floor").Scan(&floor))
	require.Equal(t, int64(4), floor)
}
