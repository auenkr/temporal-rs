package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gocql/gocql"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

type cassandraSent struct{ sent chan struct{} }

func (s cassandraSent) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}
func (s cassandraSent) HandleRPC(_ context.Context, event stats.RPCStats) {
	if _, ok := event.(*stats.OutPayload); ok {
		select {
		case s.sent <- struct{}{}:
		default:
		}
	}
}
func (cassandraSent) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (cassandraSent) HandleConn(context.Context, stats.ConnStats) {}

type cassandraSignalRow struct {
	version, next int64
	ids           []gocql.UUID
	buffer        []map[string]interface{}
}

func (r cassandraSignalRow) contains(id string) bool {
	for _, v := range r.ids {
		if v.String() == id {
			return true
		}
	}
	return false
}

// After an outage, wait until Frontend and Matching are heard of again. New
// processes of Go and Rust look for a cluster only among the hosts that wrote a
// heartbeat in the last 20 seconds. Heartbeats are up to 15 seconds apart and
// fail without a quorum, so a replacement can start a ring of its own.
func cassandraHeartbeats(t *testing.T, ctx context.Context) {
	t.Helper()
	cluster := gocql.NewCluster("172.29.48.11")
	cluster.Keyspace = "global_active"
	cluster.Consistency = gocql.LocalQuorum
	cluster.NumConns = 1
	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	since := time.Now()
	logged := false
	err = awaitRestore(ctx, "survivors heard of again", func(attempt context.Context) error {
		latest := map[int16]time.Time{}
		rows := db.Query(`SELECT rpc_port,last_heartbeat FROM cluster_membership WHERE membership_partition=0`).WithContext(attempt).Iter()
		var port int16
		var at time.Time
		for rows.Scan(&port, &at) {
			if at.After(latest[port]) {
				latest[port] = at
			}
		}
		if err := rows.Close(); err != nil {
			return err
		}
		frontend, matching := latest[6933], latest[6935]
		if !logged {
			logged = true
			t.Logf("heartbeats after the outage: Frontend %v ago, Matching %v ago", since.Sub(frontend), since.Sub(matching))
		}
		if !frontend.After(since) || !matching.After(since) {
			return fmt.Errorf("last heartbeats: Frontend %v, Matching %v", frontend, matching)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Return a check to run on the replacement before completing the held token.
func cassandraLiveCut(t *testing.T, ctx context.Context, c *restoreCluster, signal *wf.SignalWorkflowExecutionRequest) func() {
	t.Helper()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	owner := c.peers[1]
	ns, err := c.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: signal.Namespace})
	check(err)
	id := ns.NamespaceInfo.Id
	nsKey, err := gocql.ParseUUID(id)
	check(err)
	runKey, err := gocql.ParseUUID(signal.WorkflowExecution.RunId)
	check(err)
	wid := signal.WorkflowExecution.WorkflowId
	shard := common.WorkflowIDToHistoryShard(id, wid, 4)
	cluster := gocql.NewCluster("172.29.48.11")
	cluster.Keyspace = "global_active"
	cluster.Consistency = gocql.LocalQuorum
	cluster.NumConns = 1
	db, err := cluster.CreateSession()
	check(err)
	t.Cleanup(db.Close)
	read := func() cassandraSignalRow {
		var row cassandraSignalRow
		check(awaitRestore(ctx, "quorum execution read", func(attempt context.Context) error {
			row = cassandraSignalRow{}
			return db.Query(`SELECT db_record_version,next_event_id,signal_requested,buffered_events_list FROM executions WHERE shard_id=? AND type=1 AND namespace_id=? AND workflow_id=? AND run_id=? AND visibility_ts=946684800000 AND task_id=-10`, shard, nsKey, wid, runKey).WithContext(attempt).Scan(&row.version, &row.next, &row.ids, &row.buffer)
		}))
		return row
	}
	before := read()
	if before.contains(signal.RequestId) || len(before.buffer) != 0 {
		t.Fatal("dirty signal baseline", before)
	}
	ring := func(phase string) {
		cmd := exec.CommandContext(ctx, "bash", "matching/testdata/cassandra/ring.sh", phase)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		check(cmd.Run())
	}
	sent := cassandraSent{make(chan struct{}, 1)}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(sent))
	check(err)
	defer conn.Close()
	api := hs.NewHistoryServiceClient(conn)
	req := &hs.SignalWorkflowExecutionRequest{NamespaceId: id, SignalRequest: signal}
	ring("freeze")
	type outcome struct {
		err     error
		elapsed time.Duration
	}
	result := make(chan outcome, 1)
	go func() {
		started := time.Now()
		attempt, cancel := context.WithTimeout(ctx, 12*time.Second)
		defer cancel()
		_, err := api.SignalWorkflowExecution(attempt, req)
		result <- outcome{err, time.Since(started)}
	}()
	select {
	case <-sent.sent:
	case <-time.After(5 * time.Second):
		t.Fatal("signal was never sent to History")
	}
	select {
	case got := <-result:
		t.Fatal("signal returned before outage", got.err)
	case <-time.After(250 * time.Millisecond):
	}
	ring("quorum-loss")
	got := <-result
	code := status.Code(got.err)
	if strings.Contains(status.Convert(got.err).Message(), "Operation timed out") && code != codes.DeadlineExceeded {
		t.Fatalf("coordinator write timeout mapped to %v: %v", code, got.err)
	}
	t.Logf("%s owner %d in-flight signal %v in %v", signal.SignalName, owner.Process.Pid, got.err, got.elapsed)
	if got.elapsed > 15*time.Second || (code != codes.Unavailable && code != codes.DeadlineExceeded) {
		t.Fatal("unexpected outage result", got.err)
	}
	check(owner.Process.Signal(syscall.Signal(0)))
	ring("restore")
	check(owner.Process.Signal(syscall.Signal(0)))
	after := read()
	if !reflect.DeepEqual(before, after) {
		t.Fatal("outage changed durable signal state", before, after)
	}
	// Deliberately suppress the first successful reply at the client boundary.
	// A real upstream error must never satisfy the lost-reply assertion.
	lost := status.Error(codes.Unavailable, "fixture discarded successful History reply")
	drop := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
			return err
		}
		return lost
	}
	retry, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(drop))
	check(err)
	defer retry.Close()
	check(awaitRestore(ctx, "successful signal reply withheld", func(attempt context.Context) error {
		_, err := hs.NewHistoryServiceClient(retry).SignalWorkflowExecution(attempt, req)
		if err == lost {
			return nil
		}
		if err == nil {
			return fmt.Errorf("missing synthetic reply loss")
		}
		return err
	}))
	committed := read()
	if !committed.contains(signal.RequestId) || committed.version != before.version+1 || committed.next != before.next || len(committed.buffer) != 1 {
		t.Fatal("signal was not committed once", before, committed)
	}
	check(owner.Process.Kill())
	err = owner.Wait()
	c.peers[1] = nil
	if err == nil || owner.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatal("History exit was not SIGKILL", err)
	}
	t.Logf("%s owner %d reaped, durable version %d -> %d", signal.SignalName, owner.Process.Pid, before.version, committed.version)
	return func() {
		check(awaitRestore(ctx, "stable signal retry on replacement", func(attempt context.Context) error {
			_, err := c.workflow.SignalWorkflowExecution(attempt, signal)
			return err
		}))
		replayed := read()
		if !reflect.DeepEqual(replayed, committed) {
			t.Fatal(fmt.Errorf("replay changed durable state at version %d -> %d", committed.version, replayed.version))
		}
	}
}
