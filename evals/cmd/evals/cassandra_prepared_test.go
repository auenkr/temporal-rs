package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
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

func cassandraTestSession(t *testing.T, port int) driver.Session {
	t.Helper()
	cfg := config.Cassandra{Hosts: "127.0.0.1", Port: port, Keyspace: "matching_test", MaxConns: 2, Timeout: 10 * time.Second}
	session, err := driver.NewSession(func() (*gocql.ClusterConfig, error) {
		return driver.NewCassandraCluster(cfg, resolver.NewNoopResolver())
	}, log.NewNoopLogger(), metrics.NoopMetricsHandler)
	require.NoError(t, err)
	t.Cleanup(session.Close)
	return session
}

// cassandraTestShard creates a shard with range 7.
func cassandraTestShard(t *testing.T, ctx context.Context, session driver.Session, id int32) {
	t.Helper()
	_, err := cassandra.NewShardStore("alpha", session, log.NewNoopLogger()).GetOrCreateShard(ctx, &p.InternalGetOrCreateShardRequest{ShardID: id, CreateShardInfo: func() (int64, *commonpb.DataBlob, error) {
		blob, err := serialization.NewSerializer().ShardInfoToBlob(&pb.ShardInfo{ShardId: id, RangeId: 7})
		return 7, blob, err
	}})
	require.NoError(t, err)
}

type preparedStore struct {
	t      *testing.T
	stdin  io.Writer
	stdout *bufio.Scanner
}

func startPreparedStore(t *testing.T, ctx context.Context, port, capacity int) *preparedStore {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Getenv("RUST_PREPARED"), strconv.Itoa(port), strconv.Itoa(capacity))
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = stdin.Close()
		if err := cmd.Wait(); err != nil {
			t.Error(err)
		}
	})
	s := &preparedStore{t, stdin, bufio.NewScanner(stdout)}
	require.Equal(t, "connected", s.answer())
	return s
}

func (s *preparedStore) answer() string {
	s.t.Helper()
	require.True(s.t, s.stdout.Scan(), "the store exited")
	return s.stdout.Text()
}

func (s *preparedStore) do(command string, number int) string {
	s.t.Helper()
	_, err := fmt.Fprintf(s.stdin, "%s %d\n", command, number)
	require.NoError(s.t, err)
	return s.answer()
}

// The Rust stores prepare a statement once per session. They keep working when
// the server forgets it, when it changes, and when connections break, without
// sending a write again that may have been committed.
func TestCassandraPrepared(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("RUST_PREPARED") == "" {
		t.Skip("requires disposable Actions services")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	// After the cleanup that waits for the stores to exit.
	t.Cleanup(cancel)
	direct := cassandraTestSession(t, 9042)
	ddl := func(cql string) {
		t.Helper()
		out, err := exec.CommandContext(ctx, "docker", "exec", "cassandra", "cqlsh", "-k", "matching_test", "-e", cql).CombinedOutput()
		require.NoError(t, err, string(out))
	}
	cassandraTestShard(t, ctx, direct, 71)
	cassandraTestShard(t, ctx, direct, 72)
	proxy := startCQLProxy(t, "127.0.0.1:9042")
	store := startPreparedStore(t, ctx, proxy.port, 1000)
	number := 0
	// Returns the PREPARE requests and UNPREPARED errors of one pass.
	pass := func(s *preparedStore) (int, int) {
		t.Helper()
		number++
		prepares, unprepared := proxy.counts()
		require.Equal(t, "ok", s.do("pass", number))
		p2, u2 := proxy.counts()
		return p2 - prepares, u2 - unprepared
	}
	expect := func(s *preparedStore, prepares, unprepared int, what string) {
		t.Helper()
		gotPrepares, gotUnprepared := pass(s)
		t.Logf("%s: %d PREPARE, %d UNPREPARED", what, gotPrepares, gotUnprepared)
		require.Equal(t, prepares, gotPrepares, what)
		require.Equal(t, unprepared, gotUnprepared, what)
	}

	// Creation takes 3 statements; the other calls take one each.
	const statements = 7
	expect(store, statements, 0, "first pass")
	for range 3 {
		expect(store, 0, 0, "repeated pass")
	}

	// Cassandra drops the statements of a table that changes. The mutable
	// state is read with SELECT *, so the columns of its result change too.
	for _, change := range []string{"ALTER TABLE executions ADD prepared_probe int", "ALTER TABLE executions DROP prepared_probe"} {
		ddl(change)
		prepares, unprepared := pass(store)
		t.Logf("%s: %d PREPARE, %d UNPREPARED", change, prepares, unprepared)
		require.Positive(t, unprepared)
		require.Equal(t, unprepared, prepares, "each forgotten statement is prepared once")
		expect(store, 0, 0, "pass after the change")
	}

	// A write that the server did not know is sent a second time. If the
	// reply to that one is lost, nobody sends a third.
	require.Equal(t, "ok", store.do("update", 7))
	ddl("ALTER TABLE executions ADD prepared_probe int")
	pass(store)
	ddl("ALTER TABLE executions DROP prepared_probe")
	proxy.arm(func(op byte, statements string, _ []byte) bool {
		return op == cqlExecute && strings.Contains(statements, "UPDATE executions SET shard = ?")
	})
	answer := store.do("update", 8)
	t.Log(answer)
	require.Contains(t, answer, "timeout")
	requests, withheld := proxy.seen()
	require.Equal(t, 2, requests, "one unknown to the server, one committed")
	require.NotEmpty(t, withheld)
	require.EqualValues(t, cqlResult, withheld[0])
	proxy.arm(nil)
	shards := cassandra.NewShardStore("alpha", direct, log.NewNoopLogger())
	require.NoError(t, shards.AssertShardOwnership(ctx, &p.AssertShardOwnershipRequest{ShardID: 72, RangeID: 9}))
	require.Equal(t, "ownership lost", store.do("update", 8))

	// The same for a batch.
	pass(store)
	ddl("ALTER TABLE executions ADD prepared_probe int")
	proxy.arm(func(op byte, _ string, _ []byte) bool { return op == cqlBatch })
	number++
	answer = store.do("pass", number)
	t.Log(answer)
	require.Contains(t, answer, "timeout")
	requests, withheld = proxy.seen()
	require.NotEmpty(t, withheld)
	require.EqualValues(t, cqlResult, withheld[0])
	// The driver learns of one unknown statement per attempt.
	require.LessOrEqual(t, requests, 4)
	proxy.arm(nil)
	var rows int
	require.NoError(t, direct.Query(`SELECT count(*) FROM executions WHERE shard_id=71 AND type=1 AND namespace_id=aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa AND workflow_id=?`, fmt.Sprintf("pass-%d", number)).Scan(&rows))
	require.Equal(t, 2, rows, "the current and the concrete row")
	pass(store)

	// A table that is replaced by one with other types, and back.
	require.Equal(t, "not found", store.do("cluster", 0))
	replace := func(name string) {
		ddl("DROP TABLE cluster_metadata_info")
		ddl("CREATE TABLE cluster_metadata_info (metadata_partition int, cluster_name " + name + ", data blob, data_encoding text, version bigint, PRIMARY KEY (metadata_partition, cluster_name))")
	}
	replace("int")
	// This session still sends the old type, and the server refuses it.
	answer = store.do("cluster", 0)
	t.Log(answer)
	require.Contains(t, answer, "error")
	fresh := startPreparedStore(t, ctx, proxy.port, 1000)
	require.Contains(t, fresh.do("cluster", 0), "error")
	replace("text")
	require.Equal(t, "not found", fresh.do("cluster", 0), "a session that prepared the wrong types recovers")
	require.Equal(t, "not found", store.do("cluster", 0))

	// A server of another version computes another ID.
	proxy.mistake("SELECT current_run_id")
	changed := startPreparedStore(t, ctx, proxy.port, 1000)
	number++
	answer = changed.do("pass", number)
	t.Log(answer)
	require.Contains(t, answer, "error")
	expect(changed, statements, 0, "pass after the ID changed")
	expect(changed, 0, 0, "repeated pass after the ID changed")

	// Broken connections do not cost the statements. Calls fail until the
	// driver has new ones, and none of them repeats a batch by itself.
	recovered := func(what string) {
		t.Helper()
		started := time.Now()
		prepares, unprepared := proxy.counts()
		for {
			number++
			answer := store.do("pass", number)
			if answer == "ok" {
				break
			}
			require.Less(t, time.Since(started), 2*time.Minute, answer)
			time.Sleep(200 * time.Millisecond)
		}
		p2, u2 := proxy.counts()
		t.Logf("%s: recovered in %v with %d PREPARE, %d UNPREPARED", what, time.Since(started), p2-prepares, u2-unprepared)
		require.LessOrEqual(t, p2-prepares, statements)
		expect(store, 0, 0, "pass after "+what)
	}
	pass(store)
	proxy.cut()
	recovered("cut connections")
	out, err := exec.CommandContext(ctx, "docker", "restart", "cassandra").CombinedOutput()
	require.NoError(t, err, string(out))
	recovered("a Cassandra restart")

	// A cache of one statement evicts all the time, and nothing else changes.
	small := startPreparedStore(t, ctx, proxy.port, 1)
	for range 2 {
		expect(small, statements, 0, "pass with room for one statement")
	}
}
