package fixture

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	store "go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/resolver"
)

func TestMixedWriterFloorPostgres(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "fixture.pg")
	const dsn = "postgres://dlq_fixture:disposable@127.0.0.1:55432/dlq_fixture?sslmode=disable"
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer db.Close()
	// Creating a fresh table must succeed before either queue writer runs.
	_, err = db.Exec(`CREATE TABLE queue(queue_type INTEGER NOT NULL, message_id BIGINT NOT NULL,
		message_payload BYTEA NOT NULL, message_encoding VARCHAR(16) NOT NULL,
		PRIMARY KEY(queue_type,message_id))`)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, nil, 0600))
	open := func() (*store.Factory, persistence.Queue) {
		f := store.NewFactory(config.SQL{
			PluginName: postgresql.PluginName, DatabaseName: "dlq_fixture",
			ConnectAddr: "127.0.0.1:55432", ConnectProtocol: "tcp", User: "dlq_fixture", Password: "disposable",
		}, resolver.NewNoopResolver(), "fixture", log.NewNoopLogger(), metrics.NoopMetricsHandler, serialization.NewSerializer())
		q, err := f.NewQueue(persistence.NamespaceReplicationQueueType)
		require.NoError(t, err)
		return f, q
	}
	f, q := open()
	put := func(label string) (int64, error) {
		return q.EnqueueMessageToDLQ(ctx, &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte(label)})
	}
	goWrite := func(label string, want int64) {
		reported, err := put(label)
		require.NoError(t, err)
		var actual int64
		require.NoError(t, db.QueryRow("SELECT message_id FROM queue WHERE queue_type=-1 AND message_payload=$1", []byte(label)).Scan(&actual))
		require.Equal(t, want, actual)
		t.Logf("pg %s reported=%d stored=%d", label, reported, actual)
	}
	rust := func(label string) {
		cmd := exec.CommandContext(ctx, os.Getenv("DLQ_WRITER"), label)
		cmd.Dir = filepath.Dir(path)
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
		t.Logf("pg rust %s %s", label, output)
	}
	drain := func(end int64) {
		require.NoError(t, q.RangeDeleteMessagesFromDLQ(ctx, -1, end))
	}
	goWrite("old-a", 0)
	goWrite("old-b", 1)
	_, token, err := q.ReadMessagesFromDLQ(ctx, -1, 1, 1, nil)
	require.NoError(t, err)
	require.Len(t, token, 8)
	drain(1)
	_, err = db.Exec(`CREATE TABLE floor(id BIGINT NOT NULL);
		INSERT INTO floor VALUES (1);
		CREATE TABLE commits(seq BIGSERIAL PRIMARY KEY, id BIGINT UNIQUE, label BYTEA UNIQUE);
		CREATE FUNCTION allocate() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			UPDATE floor SET id=GREATEST(id+1,NEW.message_id) RETURNING id INTO NEW.message_id;
			INSERT INTO commits(id,label) VALUES(NEW.message_id,NEW.message_payload);
			IF NEW.message_payload=convert_to('fail','UTF8') THEN
				RAISE EXCEPTION 'fixture failure';
			END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER allocate BEFORE INSERT ON queue FOR EACH ROW
			WHEN (NEW.queue_type=-1) EXECUTE FUNCTION allocate()`)
	require.NoError(t, err)
	rust("fail")
	_, err = put("fail")
	require.ErrorContains(t, err, "fixture failure")
	rust("first")
	goWrite("second", 3)
	page, _, err := q.ReadMessagesFromDLQ(ctx, 1, 3, 10, nil)
	require.NoError(t, err)
	require.Len(t, page, 2)
	require.Equal(t, int64(2), page[0].ID)
	require.Equal(t, "first", string(page[0].Data))
	drain(3)
	high := int64(3)
	overlaps := 0
	for trial := range 8 {
		overlaps += freeBurst(t, db, q, path, trial, high)
		high += 24
		drain(high)
	}
	require.Positive(t, overlaps)
	// Hold the allocator row on an empty queue. Confirm both inserts are
	// waiting in PostgreSQL, including indirect blockers in the lock queue.
	gate, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer gate.Rollback()
	var pid int
	require.NoError(t, gate.QueryRow("UPDATE floor SET id=id RETURNING pg_backend_pid()").Scan(&pid))
	waitFor := func(n int) {
		require.Eventually(t, func() bool {
			var blocked int
			err := db.QueryRow(`WITH RECURSIVE waiting(pid) AS (
				SELECT $1::integer UNION
				SELECT a.pid FROM pg_stat_activity a JOIN waiting w ON w.pid=ANY(pg_blocking_pids(a.pid))
				WHERE a.datname=current_database() AND a.wait_event_type='Lock'
				AND a.query ILIKE '%INSERT INTO queue%')
				SELECT count(*) FROM waiting WHERE pid<>$1`, pid).Scan(&blocked)
			return err == nil && blocked == n
		}, 10*time.Second, 20*time.Millisecond)
	}
	guard, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(guard, os.Getenv("DLQ_WRITER"), "contending-rust")
	cmd.Dir = filepath.Dir(path)
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	require.NoError(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	waitFor(1)
	done := make(chan error, 1)
	go func() {
		_, writeErr := put("contending-go")
		done <- writeErr
	}()
	waitFor(2)
	var visible int
	require.NoError(t, db.QueryRow("SELECT count(*) FROM queue WHERE queue_type=-1").Scan(&visible))
	require.Zero(t, visible)
	require.NoError(t, gate.Rollback())
	require.NoError(t, <-done)
	waitErr := cmd.Wait()
	require.NoError(t, waitErr, "%s", output.String())
	page, _, err = q.ReadMessagesFromDLQ(ctx, high, high+2, 10, nil)
	require.NoError(t, err)
	require.Len(t, page, 2)
	require.Equal(t, high+1, page[0].ID)
	require.Equal(t, high+2, page[1].ID)
	labels := []string{string(page[0].Data), string(page[1].Data)}
	require.ElementsMatch(t, []string{"contending-rust", "contending-go"}, labels)
	t.Logf("pg blocked=2 before=0 committed=%v rust=%s", labels, output.String())
	high += 2
	drain(high)
	// Both adapters deliberately propose zero. A deferred failure after
	// RETURNING must discard the transaction-private ID on both paths.
	_, err = db.Exec(`CREATE FUNCTION reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.message_payload=convert_to('deferred','UTF8') THEN
				RAISE EXCEPTION 'deferred fixture failure';
			END IF;
			RETURN NEW;
		END $$;
		CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT ON queue
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_commit()`)
	require.NoError(t, err)
	committedID := func(label string) (*int64, error) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		var candidate int64
		err = tx.QueryRowContext(ctx, `INSERT INTO queue (queue_type,message_id,message_payload,message_encoding)
			VALUES (-1,0,$1,'Proto3') RETURNING message_id`, []byte(label)).Scan(&candidate)
		require.NoError(t, err)
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return &candidate, nil
	}
	rustReturning := func(label, want string) {
		cmd := exec.CommandContext(ctx, os.Getenv("DLQ_WRITER"), "returning-"+label)
		cmd.Dir = filepath.Dir(path)
		output, runErr := cmd.CombinedOutput()
		require.NoError(t, runErr, "%s", output)
		require.Equal(t, want+"\n", string(output))
	}
	rejected, err := committedID("deferred")
	require.ErrorContains(t, err, "deferred fixture failure")
	require.Nil(t, rejected)
	rustReturning("deferred", "commit rejected")
	var unchanged bool
	require.NoError(t, db.QueryRow(`SELECT id=$1 AND NOT EXISTS (SELECT FROM queue WHERE queue_type=-1)
		AND NOT EXISTS (SELECT FROM commits WHERE id>$1) FROM floor`, high).Scan(&unchanged))
	require.True(t, unchanged)
	rustReturning("rust-adapted", fmt.Sprintf("committed=%d", high+1))
	id, err := committedID("go-adapted")
	require.NoError(t, err)
	require.Equal(t, high+2, *id)
	// Check fresh pagination independently of the writer's reported IDs.
	first, fresh, err := q.ReadMessagesFromDLQ(ctx, -1, high+2, 1, nil)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Len(t, fresh, 8)
	require.Equal(t, high+1, first[0].ID)
	require.Equal(t, "rust-adapted", string(first[0].Data))
	second, end, err := q.ReadMessagesFromDLQ(ctx, -1, high+2, 10, fresh)
	require.NoError(t, err)
	require.Empty(t, end)
	require.Len(t, second, 1)
	require.Equal(t, *id, second[0].ID)
	require.Equal(t, "go-adapted", string(second[0].Data))
	t.Logf("pg deferred failures=2 returning Rust=%d Go=%d fresh cursor exact", first[0].ID, *id)
	high += 2
	drain(high)
	f.Close()
	require.NoError(t, db.Close())
	db, err = sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer db.Close()
	f, q = open()
	defer f.Close()
	goWrite("rollback", high+1)
	drain(1)
	page, _, err = q.ReadMessagesFromDLQ(ctx, high, high+1, 10, nil)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, "rollback", string(page[0].Data))
	page, _, err = q.ReadMessagesFromDLQ(ctx, -1, high+1, 10, fresh)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, high+1, page[0].ID)
	drain(high + 1)
	_, err = db.Exec("DROP TRIGGER allocate ON queue")
	require.NoError(t, err)
	goWrite("bypass", 0)
	page, _, err = q.ReadMessagesFromDLQ(ctx, -1, high+1, 10, fresh)
	require.NoError(t, err)
	require.Empty(t, page)
	page, _, err = q.ReadMessagesFromDLQ(ctx, -1, high+1, 10, nil)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, "bypass", string(page[0].Data))
	page, _, err = q.ReadMessagesFromDLQ(ctx, -1, high+1, 10, token)
	require.NoError(t, err)
	require.Empty(t, page)
	drain(1)
	page, _, err = q.ReadMessagesFromDLQ(ctx, -1, high+1, 10, nil)
	require.NoError(t, err)
	require.Empty(t, page)
	var floor int64
	require.NoError(t, db.QueryRow("SELECT id FROM floor").Scan(&floor))
	require.Equal(t, high+1, floor)
	checkGenerations(t, db, q, goWrite, rust, open)
}
