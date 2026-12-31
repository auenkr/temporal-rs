package fixture

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"os"
	process "os/exec"
	"path/filepath"
	"sync"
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
	open := func(attrs map[string]string) (*store.Factory, persistence.Queue) {
		f := store.NewFactory(config.SQL{PluginName: sqlite.PluginName, DatabaseName: path, ConnectAttributes: attrs},
			resolver.NewNoopResolver(), "fixture", log.NewNoopLogger(), metrics.NoopMetricsHandler, serialization.NewSerializer())
		q, err := f.NewQueue(persistence.NamespaceReplicationQueueType)
		require.NoError(t, err)
		return f, q
	}
	f, q := open(nil)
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
	exec("CREATE TABLE commits(seq INTEGER PRIMARY KEY, id INTEGER UNIQUE, label BLOB UNIQUE)")
	exec(`CREATE TRIGGER allocate AFTER INSERT ON queue WHEN NEW.queue_type=-1 BEGIN
		UPDATE floor SET id=MAX(id+1,NEW.message_id);
		UPDATE queue SET message_id=(SELECT id FROM floor)
			WHERE queue_type=-1 AND message_id=NEW.message_id;
		INSERT INTO commits(id,label) SELECT id,NEW.message_payload FROM floor;
		SELECT RAISE(ABORT,'fixture failure') WHERE CAST(NEW.message_payload AS TEXT)='fail';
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
	f, q = open(nil)
	legacy("rollback-enforced", 4)
	drain(1) // an old finite bound must not remove the new generation
	rows, _, err = q.ReadMessagesFromDLQ(ctx, 3, 4, 10, nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "rollback-enforced", string(rows[0].Data))
	drain(4)
	// Force overlapping transactions before the free race. The default Go
	// connection reserves a writer at BEGIN IMMEDIATE without a busy timeout.
	held, err := db.Begin()
	require.NoError(t, err)
	_, err = held.Exec(insert, []byte("private"))
	require.NoError(t, err)
	enqueue := func(label string) error {
		_, err := q.EnqueueMessageToDLQ(ctx, &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte(label)})
		return err
	}
	conflict := enqueue("conflict")
	require.NoError(t, held.Rollback())
	require.ErrorContains(t, conflict, "database is locked")
	require.ErrorContains(t, enqueue("fail"), "fixture failure")
	_, err = db.Exec(insert, []byte("fail"))
	require.ErrorContains(t, err, "fixture failure")
	var current int64
	require.NoError(t, db.QueryRow("SELECT id FROM floor").Scan(&current))
	require.Equal(t, int64(4), current)

	// Separate connections with a bounded busy timeout for the free race.
	// The Go factory serializes its own calls, independently of the SQL writer.
	f.Close()
	f, q = open(map[string]string{"busy_timeout": "5000"})
	other, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)")
	require.NoError(t, err)
	other.SetMaxOpenConns(1)
	require.NoError(t, other.Ping())
	const count = 24
	start := make(chan struct{})
	done := make(chan error, count)
	var ready sync.WaitGroup
	ready.Add(count)
	expected := make(map[string]bool)
	for i := range count {
		label := fmt.Sprintf("writer-%02d", i)
		expected[label] = true
		go func() {
			ready.Done()
			<-start
			if i%2 == 0 {
				done <- enqueue(label)
			} else {
				_, writeErr := other.Exec(insert, []byte(label))
				done <- writeErr
			}
		}()
	}
	ready.Wait()
	close(start)
	for range count {
		require.NoError(t, <-done)
	}
	require.NoError(t, other.Close())
	f.Close()
	require.NoError(t, db.Close())
	db, err = sql.Open("sqlite", path)
	require.NoError(t, err)
	defer db.Close()
	f, q = open(nil)
	// Each insert is a single transaction. SQLite serializes writers, so the
	// ledger's row order records publication independently of ID sorting.
	logRows, err := db.Query("SELECT id,label FROM commits ORDER BY seq")
	require.NoError(t, err)
	var labels []string
	for logRows.Next() {
		var id int64
		var label string
		require.NoError(t, logRows.Scan(&id, &label))
		require.Equal(t, int64(2+len(labels)), id)
		labels = append(labels, label)
	}
	require.NoError(t, logRows.Err())
	require.NoError(t, logRows.Close())
	require.Len(t, labels, 3+count)
	require.Equal(t, []string{"new", "mixed", "rollback-enforced"}, labels[:3])
	for _, label := range labels[3:] {
		require.True(t, expected[label], label)
		delete(expected, label)
	}
	require.Empty(t, expected)
	const last = 4 + count
	require.NoError(t, db.QueryRow("SELECT id FROM floor").Scan(&current))
	require.Equal(t, int64(last), current)
	var token []byte
	seen := 0
	for {
		page, next, readErr := q.ReadMessagesFromDLQ(ctx, 4, last, 5, token)
		require.NoError(t, readErr)
		for _, row := range page {
			require.Less(t, seen, count)
			require.Equal(t, int64(5+seen), row.ID)
			require.Equal(t, labels[3+seen], string(row.Data))
			seen++
		}
		if len(next) == 0 {
			break
		}
		require.Len(t, page, 5)
		token = next
	}
	require.Equal(t, count, seen)
	require.Equal(t, uint64(0), binary.LittleEndian.Uint64(cursor))
	t.Logf("committed=%d floor=%d labels=%v", seen, current, labels[3:])
	drain(last)
	legacy("rollback-after-race", last+1)
	drain(1)
	rows, _, err = q.ReadMessagesFromDLQ(ctx, last, last+1, 10, cursor)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, int64(last+1), rows[0].ID)
	drain(last + 1)
	// Each helper exits before the next writer starts. These are deliberately
	// ordered commits, independent of the free Go/direct SQL race above.
	rust := func(label string) {
		cmd := process.CommandContext(ctx, os.Getenv("DLQ_WRITER"), label)
		cmd.Dir = filepath.Dir(path)
		output, runErr := cmd.CombinedOutput()
		require.NoError(t, runErr, "%s", output)
		t.Logf("rust %s %s", label, output)
	}
	next := int64(last + 2)
	for _, first := range []string{"rust", "go"} {
		var want []string
		for turn := range 6 {
			if turn == 2 {
				rust("fail")
				require.ErrorContains(t, enqueue("fail"), "fixture failure")
				require.NoError(t, db.QueryRow("SELECT id FROM floor").Scan(&current))
				require.Equal(t, next-1, current)
			}
			owner := "go"
			if (turn%2 == 0) == (first == "rust") {
				owner = "rust"
			}
			label := fmt.Sprintf("%s-first-%d-%s", first, turn, owner)
			if owner == "rust" {
				rust(label)
			} else {
				legacy(label, next)
			}
			want = append(want, label)
			var committed string
			require.NoError(t, db.QueryRow("SELECT label FROM commits WHERE id=?", next).Scan(&committed))
			require.Equal(t, label, committed)
			next++
		}
		page, end, readErr := q.ReadMessagesFromDLQ(ctx, -1, next-1, 10, nil)
		require.NoError(t, readErr)
		require.Empty(t, end)
		require.Len(t, page, len(want))
		for i, row := range page {
			require.Equal(t, next-int64(len(want))+int64(i), row.ID)
			require.Equal(t, want[i], string(row.Data))
		}
		t.Logf("controlled %s-first floor=%d labels=%v", first, next-1, want)
		drain(next - 1)
	}
	f.Close()
	require.NoError(t, db.Close())
	db, err = sql.Open("sqlite", path)
	require.NoError(t, err)
	defer db.Close()
	f, q = open(nil)
	legacy("rollback-after-alternation", next)
	drain(1)
	rows, _, err = q.ReadMessagesFromDLQ(ctx, -1, next, 10, nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, next, rows[0].ID)
	drain(next)
	f.Close()
	f, q = open(map[string]string{"busy_timeout": "5000"})
	overlaps := 0
	for trial := range 8 {
		overlaps += freeBurst(t, db, q, path, trial, next)
		next += 24
		drain(next)
	}
	require.Positive(t, overlaps, "no measured Go/Rust enqueue overlap")
	f.Close()
	require.NoError(t, db.Close())
	db, err = sql.Open("sqlite", path)
	require.NoError(t, err)
	defer db.Close()
	f, q = open(nil)
	defer f.Close()
	rust("fail")
	require.ErrorContains(t, enqueue("fail"), "fixture failure")
	next++
	legacy("rollback-after-free", next)
	drain(1)
	rows, _, err = q.ReadMessagesFromDLQ(ctx, -1, next, 10, nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, next, rows[0].ID)
	drain(next)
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
	require.Equal(t, next, floor)
}

// The two clients share a start signal only. Neither observes the other
// writer's progress. The last four trials add independent pauses to both.
func freeBurst(t *testing.T, db *sql.DB, q persistence.Queue, path string, trial int, floor int64) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := process.CommandContext(ctx, os.Getenv("DLQ_WRITER"), "burst")
	cmd.Dir = filepath.Dir(path)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	require.NoError(t, err)
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	reader := bufio.NewReader(out)
	ready, err := reader.ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "ready\n", ready)
	_, _, err = q.ReadMessagesFromDLQ(ctx, -1, floor, 1, nil)
	require.NoError(t, err)
	type interval struct{ begin, end int64 }
	var calls [12]interval
	expected := make(map[string]bool)
	for i := range calls {
		expected[fmt.Sprintf("G-%d-%d", trial, i)] = true
		expected[fmt.Sprintf("R-%d-%d", trial, i)] = true
	}
	_, err = fmt.Fprintln(in, trial)
	require.NoError(t, err)
	require.NoError(t, in.Close())
	for i := range calls {
		blob := &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte(fmt.Sprintf("G-%d-%d", trial, i))}
		calls[i].begin = time.Now().UnixNano()
		_, err = q.EnqueueMessageToDLQ(ctx, blob)
		calls[i].end = time.Now().UnixNano()
		require.NoError(t, err)
		if trial >= 4 {
			time.Sleep(time.Millisecond)
		}
	}
	overlaps := 0
	for range calls {
		var begin, end int64
		_, err = fmt.Fscan(reader, &begin, &end)
		require.NoError(t, err)
		require.Less(t, begin, end)
		for _, call := range calls {
			if call.begin < end && begin < call.end {
				overlaps++
			}
		}
	}
	require.NoError(t, cmd.Wait())
	page, token, err := q.ReadMessagesFromDLQ(ctx, floor, floor+25, 25, nil)
	require.NoError(t, err)
	require.Empty(t, token)
	require.Len(t, page, 24)
	query := "SELECT id,label FROM commits WHERE id>? ORDER BY seq"
	if filepath.Base(path) == "fixture.pg" {
		query = "SELECT id,label FROM commits WHERE id>$1 ORDER BY seq"
	}
	logRows, err := db.QueryContext(ctx, query, floor)
	require.NoError(t, err)
	defer logRows.Close()
	order := ""
	switches := 0
	for i, row := range page {
		require.True(t, logRows.Next())
		var id int64
		var label string
		require.NoError(t, logRows.Scan(&id, &label))
		require.Equal(t, floor+1+int64(i), id)
		require.Equal(t, id, row.ID)
		require.Equal(t, label, string(row.Data))
		require.True(t, expected[label], label)
		delete(expected, label)
		if i > 0 && order[i-1] != label[0] {
			switches++
		}
		order += label[:1]
	}
	require.False(t, logRows.Next())
	require.NoError(t, logRows.Err())
	require.Empty(t, expected)
	var high int64
	require.NoError(t, db.QueryRowContext(ctx, "SELECT id FROM floor").Scan(&high))
	require.Equal(t, floor+24, high)
	t.Logf("free=%d paced=%t order=%s switches=%d overlapPairs=%d floor=%d", trial, trial >= 4, order, switches, overlaps, high)
	return overlaps
}
