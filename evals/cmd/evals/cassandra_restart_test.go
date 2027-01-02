package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	frontendMember = 6933
	historyMember  = 6934
	matchingMember = 6935
	// A starting server looks for others among those heard of this recently.
	healthyHeartbeat = 20 * time.Second
)

type cassandraRestart struct {
	t      *testing.T
	ctx    context.Context
	c      *restoreCluster
	db     *gocql.Session
	pg     *pgx.Conn // instead of db if PostgreSQL is the main store
	health health.HealthClient
	starts int
}

// heartbeats returns when each membership port was last heard of.
func (r *cassandraRestart) heartbeats(consistency gocql.Consistency) (map[int]time.Time, error) {
	attempt, cancel := context.WithTimeout(r.ctx, 2*time.Second)
	defer cancel()
	latest := map[int]time.Time{}
	if r.pg != nil {
		rows, err := r.pg.Query(attempt, `SELECT rpc_port,max(last_heartbeat) FROM cluster_membership GROUP BY rpc_port`)
		if err != nil {
			return nil, err
		}
		var port int
		var at time.Time
		_, err = pgx.ForEachRow(rows, []any{&port, &at}, func() error {
			latest[port] = at
			return nil
		})
		return latest, err
	}
	rows := r.db.Query(`SELECT rpc_port,last_heartbeat FROM cluster_membership WHERE membership_partition=0`).Consistency(consistency).WithContext(attempt).Iter()
	var port int
	var at time.Time
	for rows.Scan(&port, &at) {
		if at.After(latest[port]) {
			latest[port] = at
		}
	}
	return latest, rows.Close()
}

func (r *cassandraRestart) heardOf(port int) {
	r.t.Helper()
	since := time.Now()
	require.NoError(r.t, awaitRestore(r.ctx, fmt.Sprintf("%d heard of", port), func(context.Context) error {
		latest, err := r.heartbeats(gocql.LocalQuorum)
		if err == nil && !latest[port].After(since) {
			err = fmt.Errorf("last heard of at %v", latest[port])
		}
		return err
	}))
}

func (r *cassandraRestart) ring(phase string) error {
	cmd := exec.CommandContext(r.ctx, "bash", "matching/testdata/cassandra/ring.sh", phase)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s: %w: %s", phase, err, out)
	}
	return nil
}

// start makes one attempt to start a workflow through Frontend.
func (r *cassandraRestart) start() (string, error) {
	attempt, cancel := context.WithTimeout(r.ctx, 3*time.Second)
	defer cancel()
	r.starts++
	id := fmt.Sprintf("restart-%d", r.starts)
	_, err := r.c.workflow.StartWorkflowExecution(attempt, &wf.StartWorkflowExecutionRequest{Namespace: "restart", WorkflowId: id, RequestId: uuid.NewString(),
		WorkflowType: &commonpb.WorkflowType{Name: "restart"}, TaskQueue: &taskqueuepb.TaskQueue{Name: "restart"}})
	return id, err
}

// finish receives the workflow from Matching and completes it. History has
// sent the task to Matching, and Matching has asked History for the start.
func (r *cassandraRestart) finish(id string) {
	r.t.Helper()
	require.NoError(r.t, awaitRestore(r.ctx, id+" completed", func(attempt context.Context) error {
		task, err := r.c.workflow.PollWorkflowTaskQueue(attempt, &wf.PollWorkflowTaskQueueRequest{Namespace: "restart", TaskQueue: &taskqueuepb.TaskQueue{Name: "restart"}, Identity: "restart"})
		if err != nil {
			return err
		}
		if len(task.TaskToken) == 0 {
			return errors.New("no task yet")
		}
		_, err = r.c.workflow.RespondWorkflowTaskCompleted(attempt, &wf.RespondWorkflowTaskCompletedRequest{Namespace: "restart", TaskToken: task.TaskToken, Identity: "restart",
			Commands: []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{}}}}})
		if err == nil && task.WorkflowExecution.WorkflowId != id {
			// An attempt whose reply came too late.
			err = errors.New("completed " + task.WorkflowExecution.WorkflowId)
		}
		return err
	}))
}

// serves waits until a workflow starts, and returns the last error before.
func (r *cassandraRestart) serves(since time.Time, limit time.Duration) (after time.Duration, last error) {
	for {
		id, err := r.start()
		if err == nil {
			after = time.Since(since)
			r.finish(id)
			return after, last
		}
		if last == nil || last.Error() != err.Error() {
			r.t.Logf("after %v: %v", time.Since(since), err)
		}
		last = err
		if time.Since(since) > limit {
			return 0, last
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// bootstrapHosts waits for the line that Go and Rust log before joining.
func (r *cassandraRestart) bootstrapHosts(label string) string {
	r.t.Helper()
	path := filepath.Join(os.Getenv("RESULTS"), "namespace-logs", r.c.name+"-"+label+".log")
	var found string
	require.NoError(r.t, awaitRestore(r.ctx, label+" looked for hosts", func(context.Context) error {
		out, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for line := range strings.Lines(string(out)) {
			if strings.Contains(line, "bootstrap hosts fetched") {
				found = line
				return nil
			}
		}
		return errors.New("not in the log")
	}))
	return found
}

// History is replaced after Cassandra lost its quorum and got it back. Every
// combination of Go and Rust must behave as Go alone does:
//
//   - After fresh heartbeats of the survivors the replacement joins them.
//   - Before them it finds only itself, and starts a ring of its own. Ringpop
//     merges rings only through the hosts that a server found when it started.
//     If a survivor found the old History, the rings merge. If none did, they
//     stay apart until the replacement is started again.
func TestCassandraRestart(t *testing.T) {
	survivors, replacement, order := os.Getenv("SURVIVORS"), os.Getenv("REPLACEMENT"), os.Getenv("ORDER")
	if os.Getenv("GITHUB_ACTIONS") != "true" || survivors == "" {
		t.Skip("requires disposable Actions services")
	}
	binaries := map[string]string{"go": os.Getenv("GO_SERVER"), "rust": os.Getenv("RUST_SERVER")}
	require.Contains(t, binaries, survivors)
	require.Contains(t, binaries, replacement)
	require.Contains(t, []string{"listed", "unlisted"}, order)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	r := &cassandraRestart{t: t, ctx: ctx, c: cassandraCluster(t)}
	defer func() {
		if err := r.c.close(); err != nil {
			t.Error(err)
		}
	}()
	cluster := gocql.NewCluster("172.29.48.11")
	cluster.Keyspace = "global_active"
	cluster.NumConns = 1
	cluster.Timeout = 2 * time.Second
	var err error
	r.db, err = cluster.CreateSession()
	require.NoError(t, err)
	defer r.db.Close()
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	r.health = health.NewHealthClient(conn)
	launch := func(version, label, role string) *exec.Cmd {
		t.Helper()
		p, err := r.c.launch(ctx, binaries[version], label, role)
		require.NoError(t, err)
		t.Logf("%s is %s, process %d", label, version, p.Process.Pid)
		return p
	}
	stop := func() {
		t.Helper()
		old := r.c.peers[1]
		r.c.peers[1] = nil
		require.NoError(t, stopRestoreServer(old))
	}
	joined := func(hosts string) bool {
		return strings.Contains(hosts, fmt.Sprint(":", frontendMember)) || strings.Contains(hosts, fmt.Sprint(":", matchingMember))
	}

	// A server finds those that started before it.
	r.c.peers = make([]*exec.Cmd, 2)
	r.c.frontend = launch(survivors, "frontend", "frontend")
	require.NoError(t, r.c.ready(ctx))
	if order == "listed" {
		r.c.peers[1] = launch(survivors, "history", "history")
		r.heardOf(historyMember)
	}
	r.c.peers[0] = launch(survivors, "matching", "matching")
	matchingHosts := r.bootstrapHosts("matching")
	t.Log(matchingHosts)
	require.Equal(t, order == "listed", strings.Contains(matchingHosts, fmt.Sprint(":", historyMember)))
	if order == "unlisted" {
		r.heardOf(matchingMember)
		r.c.peers[1] = launch(survivors, "history", "history")
	}
	_, err = r.c.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: "restart", WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	_, last := r.serves(time.Now(), 90*time.Second)
	t.Log("before the first workflow:", last)

	stop()
	require.NoError(t, r.ring("outage"))
	require.NoError(t, r.ring("restore"))
	cassandraHeartbeats(t, ctx)
	launched := time.Now()
	r.c.peers[1] = launch(replacement, "history-fresh", "history")
	hosts := r.bootstrapHosts("history-fresh")
	t.Log(hosts)
	require.True(t, joined(hosts))
	after, last := r.serves(launched, 90*time.Second)
	require.NotZero(t, after, last)
	result := fmt.Sprintf("| %s | %s | %s | %.1f s |", survivors, replacement, order, after.Seconds())

	// A survivor may write its heartbeat before the replacement reads them.
	// Try again then, because that is the case above.
	for cycle := 1; ; cycle++ {
		require.LessOrEqual(t, cycle, 6, "the survivors were always heard of in time")
		stop()
		require.NoError(t, r.ring("outage"))
		var before map[int]time.Time
		require.NoError(t, awaitRestore(ctx, "heartbeats out of date", func(context.Context) error {
			var err error
			before, err = r.heartbeats(gocql.One)
			if err != nil {
				return err
			}
			for _, port := range []int{frontendMember, matchingMember} {
				if age := time.Since(before[port]); age < healthyHeartbeat {
					return fmt.Errorf("%d was heard of %v ago", port, age)
				}
			}
			return nil
		}))
		restored := make(chan error, 1)
		go func() { restored <- r.ring("restore") }()
		var latest map[int]time.Time
		quorum := time.Now().Add(2 * time.Minute)
		for {
			var err error
			if latest, err = r.heartbeats(gocql.LocalQuorum); err == nil {
				break
			}
			require.True(t, time.Now().Before(quorum), err)
			time.Sleep(100 * time.Millisecond)
		}
		quorum = time.Now()
		label := fmt.Sprintf("history-stale-%d", cycle)
		r.c.peers[1] = launch(replacement, label, "history")
		for _, port := range []int{frontendMember, matchingMember} {
			t.Logf("cycle %d: with the quorum back, %d was heard of %v ago", cycle, port, quorum.Sub(latest[port]))
		}
		hosts := r.bootstrapHosts(label)
		t.Log(hosts)
		// How long an operator has to wait for the heartbeats.
		heard := map[int]time.Duration{}
		allHeard := make(chan error, 1)
		go func() {
			allHeard <- awaitRestore(ctx, "survivors heard of", func(context.Context) error {
				now, err := r.heartbeats(gocql.LocalQuorum)
				if err != nil {
					return err
				}
				for _, port := range []int{frontendMember, matchingMember} {
					if heard[port] == 0 && now[port].After(before[port]) {
						heard[port] = now[port].Sub(quorum)
					}
				}
				if len(heard) < 2 {
					return fmt.Errorf("heard of %v", heard)
				}
				return nil
			})
		}()
		settled := func() {
			t.Helper()
			require.NoError(t, <-allHeard)
			require.NoError(t, <-restored)
			t.Logf("cycle %d: first heartbeats after the quorum: Frontend %v, Matching %v", cycle, heard[frontendMember], heard[matchingMember])
		}
		if joined(hosts) {
			after, last := r.serves(quorum, 2*time.Minute)
			settled()
			require.NotZero(t, after, last)
			t.Logf("cycle %d: joined at once", cycle)
			continue
		}
		limit := 80 * time.Second
		if order == "listed" {
			limit = 2 * time.Minute
		}
		after, last := r.serves(quorum, limit)
		settled()
		t.Logf("cycle %d: served after %v; last error: %v", cycle, after, last)
		status, err := r.health.Check(ctx, &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.HistoryService"})
		t.Logf("health of the replacement: %v %v", status.GetStatus(), err)
		heardLast := max(heard[frontendMember], heard[matchingMember]).Seconds()
		if order == "listed" {
			require.NotZero(t, after, last)
			result += fmt.Sprintf(" %.1f s | %.1f s | not needed |", heardLast, after.Seconds())
			break
		}
		require.Zero(t, after, "the rings merged, but nobody knew the other one")
		require.Error(t, last)
		stop()
		launched := time.Now()
		r.c.peers[1] = launch(replacement, "history-again", "history")
		require.True(t, joined(r.bootstrapHosts("history-again")))
		after, last = r.serves(launched, 90*time.Second)
		require.NotZero(t, after, last)
		result += fmt.Sprintf(" %.1f s | never | %.1f s |", heardLast, after.Seconds())
		break
	}
	t.Log(result)
	if path := os.Getenv("GITHUB_STEP_SUMMARY"); path != "" {
		header := "| Survivors | Replacement | Old History was | Fresh heartbeats: serves after | Survivors heard of after the quorum | Stale: serves after | Started again: serves after |\n| --- | --- | --- | --- | --- | --- | --- |\n"
		require.NoError(t, os.WriteFile(path, []byte(header+result+"\n"), 0600))
	}
}
