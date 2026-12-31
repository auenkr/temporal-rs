package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcpeer "google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func rollingWorkflow(ctx workflow.Context) (string, error) {
	workflow.GetSignalChannel(ctx, "release").Receive(ctx, nil)
	if err := workflow.Sleep(ctx, 4*time.Second); err != nil {
		return "", err
	}
	return workflow.GetInfo(ctx).WorkflowExecution.ID, nil
}

type rollingSample struct {
	ID, Run, RequestID         string
	Phase                      [3]int32
	SentMS, AckMS, LatencyUS   [3]int64
	LagMS, LifetimeUS, Signals int64
	OpenedUS, ClosedUS         int64
	SentUS                     [3]int64
	Local, Remote              [3]string
	Retried                    [3]bool
	CommittedEvent, ObservedUS int64
}

func (s *rollingSample) handover(ctx context.Context, ns string, peers []client.Client, phase *atomic.Int32, req *wf.SignalWorkflowExecutionRequest, socket *grpcpeer.Peer) error {
	old := s.Phase[1]
	if old > 1 {
		return fmt.Errorf("missed handover for %s", s.ID)
	}
	addr := "192.0.2.2:7233"
	if old == 1 {
		addr = "192.0.2.2:9233"
	}
	// Isolate the withheld HTTP/2 reply from worker polls and other calls.
	first, err := client.DialContext(ctx, client.Options{HostPort: addr, Namespace: ns})
	if err != nil {
		return err
	}
	defer first.Close()
	done := make(chan error, 1)
	go func() {
		_, err := first.WorkflowService().SignalWorkflowExecution(ctx, req)
		done <- err
	}()
	for phase.Load() == old {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	replacement := peers[old+1]
	if err := s.observeCommit(ctx, replacement); err != nil {
		return err
	}
	err = <-done
	var unavailable *serviceerror.Unavailable
	if !errors.As(err, &unavailable) && status.Code(err) != codes.Unavailable {
		return fmt.Errorf("expected lost response for %s, got %v", s.ID, err)
	}
	s.Retried[1] = true
	_, err = replacement.WorkflowService().SignalWorkflowExecution(ctx, req, grpc.Peer(socket))
	return err
}

func (s *rollingSample) observeCommit(ctx context.Context, replacement client.Client) error {
	if err := s.readSignal(ctx, replacement); err != nil {
		return err
	}
	marker := filepath.Join(os.Getenv("RESULTS"), "..", "..", s.RequestID)
	return os.WriteFile(marker, []byte(s.Run), 0600)
}

func (s *rollingSample) readSignal(ctx context.Context, replacement client.Client) error {
	it := replacement.GetWorkflowHistory(ctx, s.ID, s.Run, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for it.HasNext() {
		event, err := it.Next()
		if err != nil {
			return err
		}
		if signal := event.GetWorkflowExecutionSignaledEventAttributes(); signal != nil {
			if signal.SignalName != "release" || s.CommittedEvent != 0 {
				return fmt.Errorf("unexpected pre-retry signal on %s", s.ID)
			}
			s.CommittedEvent = event.EventId
		}
	}
	if s.CommittedEvent == 0 {
		return fmt.Errorf("missing committed signal on %s", s.ID)
	}
	s.ObservedUS = time.Now().UnixMicro()
	return nil
}

func signalStore(ctx context.Context, s *rollingSample) (time.Time, error) {
	conn, err := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/"+os.Getenv("DBNAME")+"?sslmode=disable")
	if err != nil {
		return time.Time{}, err
	}
	defer conn.Close(ctx)
	var started time.Time
	var next, count int64
	err = conn.QueryRow(ctx, `SELECT pg_postmaster_start_time(), e.next_event_id,
		(SELECT count(*) FROM signals_requested_sets r WHERE r.run_id=e.run_id
		 AND r.workflow_id=e.workflow_id AND r.namespace_id=e.namespace_id AND r.signal_id=$3)
		FROM executions e WHERE e.workflow_id=$1 AND e.run_id=uuid_send($2::uuid)`,
		s.ID, s.Run, s.RequestID).Scan(&started, &next, &count)
	if err != nil {
		return time.Time{}, err
	}
	if count != 1 || next != s.CommittedEvent+1 {
		return time.Time{}, fmt.Errorf("request rows=%d next event=%d committed=%d", count, next, s.CommittedEvent)
	}
	return started, nil
}

func crashSignalStore(t *testing.T, ctx context.Context, id string, stopped, crashHistory func()) func() {
	t.Helper()
	docker := func(args ...string) string {
		t.Helper()
		output, err := exec.CommandContext(ctx, "docker", append(args, id)...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker %s: %v: %s", args[0], err, output)
		}
		return strings.TrimSpace(string(output))
	}
	volume := func() string {
		return docker("inspect", "--format", `{{range .Mounts}}{{if eq .Destination "/var/lib/postgresql/data"}}{{.Name}}{{end}}{{end}}`)
	}
	mount := volume()
	pidOne, err := exec.CommandContext(ctx, "docker", "exec", id, "cat", "/proc/1/comm").Output()
	if mount == "" || err != nil || strings.TrimSpace(string(pidOne)) != "postgres" {
		t.Fatalf("expected a mounted PostgreSQL service with postgres as PID 1: %q %v", pidOne, err)
	}
	docker("kill", "--signal=KILL")
	state := docker("inspect", "--format", "{{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}}")
	if state != "exited 137 false" {
		t.Fatalf("unexpected PostgreSQL exit: %s", state)
	}
	if crashHistory != nil {
		stopped()
		crashHistory()
	}
	if os.Getenv("ROLLING_EARLY") != "1" {
		time.Sleep(heartbeats)
	}
	stopped()
	start := time.Now()
	docker("start")
	if volume() != mount {
		t.Fatal("PostgreSQL volume changed")
	}
	return func() {
		elapsed := time.Since(start)
		since := docker("inspect", "--format", "{{.State.StartedAt}}")
		logs := docker("logs", "--since", since)
		var evidence []string
		for _, line := range strings.Split(logs, "\n") {
			if strings.Contains(line, "automatic recovery in progress") || strings.Contains(line, "redo starts at") || strings.Contains(line, "redo done at") {
				evidence = append(evidence, line)
			}
		}
		if len(evidence) != 3 || !strings.Contains(evidence[0], "automatic recovery in progress") ||
			!strings.Contains(evidence[1], "redo starts at") || !strings.Contains(evidence[2], "redo done at") {
			t.Fatalf("missing fresh PostgreSQL WAL recovery evidence: %v", evidence)
		}
		fmt.Printf("postgres SIGKILL exit=137 restart-sql-us=%d WAL=%v\n", elapsed.Microseconds(), evidence)
	}
}

func restartSignalStore(t *testing.T, ctx context.Context, s *rollingSample, crashHistory func()) (time.Time, error) {
	id := os.Getenv("STORE_CONTAINER")
	if !regexp.MustCompile("^[a-f0-9]{64}$").MatchString(id) {
		return time.Time{}, fmt.Errorf("requires the Actions PostgreSQL service ID")
	}
	image, err := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.Config.Image}}", id).Output()
	if err != nil || strings.TrimSpace(string(image)) != "postgres:17.5" {
		return time.Time{}, fmt.Errorf("unexpected PostgreSQL service %q: %v", image, err)
	}
	before, err := signalStore(ctx, s)
	if err != nil {
		return time.Time{}, err
	}
	stopped := func() {
		conn, err := net.DialTimeout("tcp", "127.0.0.1:5432", time.Second)
		if err == nil {
			conn.Close()
			t.Fatal("PostgreSQL remained reachable")
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatalf("expected PostgreSQL connection refusal: %v", err)
		}
	}
	var verify func()
	if os.Getenv("ROLLING_PG_CRASH") == "1" {
		verify = crashSignalStore(t, ctx, id, stopped, crashHistory)
	} else {
		restartDatabase(t, stopped)
	}
	ready, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		after, err := signalStore(ready, s)
		if err == nil {
			if !after.After(before) {
				return time.Time{}, fmt.Errorf("postmaster did not restart")
			}
			if verify != nil {
				verify()
			}
			return after, nil
		}
		select {
		case <-ready.Done():
			return time.Time{}, fmt.Errorf("PostgreSQL recovery: %w", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func committedHistoryRestart(t *testing.T, ctx context.Context, c *cluster.Cluster, ns, out string, source, target client.Client) error {
	s := rollingSample{ID: ns + "-000", RequestID: "commit-" + uuid.NewString()}
	run, err := source.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: s.ID, TaskQueue: ns, WorkflowExecutionTimeout: 3 * time.Minute,
		WorkflowIDReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}, rollingWorkflow)
	if err != nil {
		return err
	}
	s.Run = run.GetRunID()
	req := &wf.SignalWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: &common.WorkflowExecution{WorkflowId: s.ID, RunId: s.Run},
		SignalName: "release", RequestId: s.RequestID,
	}
	attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := source.WorkflowService().SignalWorkflowExecution(attempt, req)
		done <- err
	}()
	held := filepath.Join(out, "..", "..", s.RequestID+".held")
	for {
		if _, err := os.Stat(held); err == nil {
			break
		} else if !os.IsNotExist(err) {
			return err
		}
		select {
		case <-attempt.Done():
			return attempt.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := s.observeCommit(attempt, target); err != nil {
		return err
	}
	err = <-done
	var unavailable *serviceerror.Unavailable
	if !errors.As(err, &unavailable) && status.Code(err) != codes.Unavailable {
		return fmt.Errorf("expected lost response, got %v", err)
	}
	before := c.PIDs()
	stopping := time.Now().UnixMicro()
	postgres := os.Getenv("ROLLING_POSTGRES") == "1"
	overlap := os.Getenv("ROLLING_OVERLAP") == "1"
	early := os.Getenv("ROLLING_EARLY") == "1"
	owner := os.Getenv("ROLLING_RECOVER")
	var killed, recovered int64
	var postmaster time.Time
	if postgres {
		var crashHistory func()
		if overlap {
			crashHistory = func() {
				pid, err := c.CrashCanaryService("history")
				if err != nil || pid != before["history"] {
					t.Fatalf("History SIGKILL pid=%d expected=%d: %v", pid, before["history"], err)
				}
				killed = time.Now().UnixMicro()
				if early {
					hold := heartbeats
					if os.Getenv("ROLLING_TIMEOUT") == "1" {
						hold = 35 * time.Second
					}
					if err := c.StartHistoryOffline(ctx, owner, hold); err != nil {
						t.Fatal(err)
					}
				}
			}
		}
		postmaster, err = restartSignalStore(t, ctx, &s, crashHistory)
		if err != nil {
			return err
		}
		if overlap {
			recovered = time.Now().UnixMicro()
			if killed == 0 || recovered-killed < heartbeats.Microseconds() || (c.PIDs()["history"] != 0) != early {
				return fmt.Errorf("missing overlapping History and SQL outage")
			}
			if early {
				if err := c.FinishHistoryStartup(ctx); err != nil {
					return err
				}
				if _, err := verifiedExecutable(c.PIDs()["history"], owner); err != nil {
					return err
				}
			} else if err := c.RecoverHistory(ctx, owner); err != nil {
				return err
			}
			fmt.Printf("overlap replacement=%s SIGKILL pid=%d new=%d\n", owner, before["history"], c.PIDs()["history"])
		}
	} else if os.Getenv("ROLLING_CRASH") == "1" {
		if _, err := verifiedExecutable(before["history"], cluster.Rust); err != nil {
			return err
		}
		pid, err := c.CrashCanaryService("history")
		if err != nil {
			return err
		}
		if pid != before["history"] {
			return fmt.Errorf("unexpected History exit %d, wanted %d", pid, before["history"])
		}
		replacement := cluster.Go
		if pair := os.Getenv("ROLLING_PAIR"); pair == "c" || pair == "d" {
			replacement = cluster.Rust
		}
		// A killed member cannot leave gracefully. Recover on the same address
		// after reaping it and require both Frontends to agree on membership.
		if err := c.RecoverHistory(ctx, replacement); err != nil {
			return err
		}
		fmt.Printf("SIGKILL history=rust replacement=%s pid=%d\n", replacement, pid)
	} else if err := c.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	after := c.PIDs()
	for role, pid := range before {
		if (pid != after[role]) != (role == "history" && (!postgres || overlap)) {
			return fmt.Errorf("unexpected process transition %v -> %v", before, after)
		}
		if postgres {
			if _, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", after[role])); err != nil {
				return err
			}
		}
	}
	reloaded := rollingSample{ID: s.ID, Run: s.Run}
	if err := reloaded.readSignal(ctx, target); err != nil {
		return err
	}
	if reloaded.CommittedEvent != s.CommittedEvent {
		return fmt.Errorf("reloaded signal %d, expected %d", reloaded.CommittedEvent, s.CommittedEvent)
	}
	retry, finish := context.WithTimeout(ctx, 5*time.Second)
	defer finish()
	if _, err := target.WorkflowService().SignalWorkflowExecution(retry, req); err != nil {
		return err
	}
	ack := time.Now().UnixMicro()
	if postgres {
		current, err := signalStore(ctx, &s)
		if err != nil || !current.Equal(postmaster) {
			return fmt.Errorf("unexpected post-retry store %v: %v", current, err)
		}
	}
	// Keep the run open until both sends finish, regardless of restart duration.
	w := worker.New(target, ns, worker.Options{})
	w.RegisterWorkflow(rollingWorkflow)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	if err := s.verifyOutcome(ctx, target, 4000000, 180000000); err != nil {
		return err
	}
	if postgres {
		fmt.Printf("postgres-restart history=%d event=%d signals=%d postmaster=%s\n", after["history"], s.CommittedEvent, s.Signals, postmaster)
	} else {
		fmt.Printf("history-restart old=%d new=%d event=%d signals=%d\n", before["history"], after["history"], s.CommittedEvent, s.Signals)
	}
	data, err := json.Marshal(map[string]any{
		"sample": s, "stopping": stopping, "reloaded": reloaded.ObservedUS, "ack": ack,
		"historyKilled": killed, "storeRecovered": recovered,
	})
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(out, "restart.json"), data, 0600)
}

func (s *rollingSample) drive(ctx context.Context, origin, due time.Time, ns string, peers []client.Client, phase *atomic.Int32) error {
	s.LagMS = time.Since(due).Milliseconds()
	if s.LagMS > 250 {
		return fmt.Errorf("launch lag %d ms", s.LagMS)
	}
	for i, delay := range []time.Duration{0, 4 * time.Second, 1500 * time.Millisecond} {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		s.Phase[i] = phase.Load()
		peer := peers[s.Phase[i]]
		var socket grpcpeer.Peer
		start := time.Now()
		s.SentUS[i] = start.UnixMicro()
		s.SentMS[i] = start.Sub(origin).Milliseconds()
		var err error
		if i == 0 {
			var run client.WorkflowRun
			run, err = peer.ExecuteWorkflow(call, client.StartWorkflowOptions{
				ID: s.ID, TaskQueue: ns, WorkflowExecutionTimeout: 90 * time.Second,
				WorkflowIDReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
			}, rollingWorkflow)
			if err == nil {
				s.Run = run.GetRunID()
			}
		} else if i == 1 && strings.HasPrefix(s.RequestID, "commit-") {
			err = s.handover(call, ns, peers, phase, &wf.SignalWorkflowExecutionRequest{
				Namespace: ns, WorkflowExecution: &common.WorkflowExecution{WorkflowId: s.ID, RunId: s.Run},
				SignalName: "release", RequestId: s.RequestID,
			}, &socket)
		} else {
			req := &wf.SignalWorkflowExecutionRequest{
				Namespace: ns, WorkflowExecution: &common.WorkflowExecution{WorkflowId: s.ID, RunId: s.Run},
				SignalName: "release", RequestId: s.RequestID,
			}
			attempt := call
			if os.Getenv("ROLLING_INTERRUPT") == "1" {
				var finish context.CancelFunc
				attempt, finish = context.WithTimeout(call, 350*time.Millisecond)
				defer finish()
			}
			_, err = peer.WorkflowService().SignalWorkflowExecution(attempt, req, grpc.Peer(&socket))
			var unavailable *serviceerror.Unavailable
			reset := os.Getenv("ROLLING_RESET") == "1" && (errors.As(err, &unavailable) || status.Code(err) == codes.Unavailable)
			if err != nil && (attempt.Err() == context.DeadlineExceeded || reset) && call.Err() == nil {
				s.Retried[i] = true
				socket = grpcpeer.Peer{}
				_, err = peer.WorkflowService().SignalWorkflowExecution(call, req, grpc.Peer(&socket))
			}
		}
		s.LatencyUS[i] = time.Since(start).Microseconds()
		if socket.LocalAddr != nil && socket.Addr != nil {
			s.Local[i], s.Remote[i] = socket.LocalAddr.String(), socket.Addr.String()
		}
		s.AckMS[i] = time.Since(origin).Milliseconds()
		cancel()
		if err != nil {
			return fmt.Errorf("request %d for %s via phase %d: %w", i, s.ID, s.Phase[i], err)
		}
	}
	return nil
}

func (s *rollingSample) verify(ctx context.Context, sdk client.Client) error {
	return s.verifyOutcome(ctx, sdk, 7500000, 30000000)
}

func (s *rollingSample) verifyOutcome(ctx context.Context, sdk client.Client, minUS, maxUS int64) error {
	var got string
	if err := sdk.GetWorkflow(ctx, s.ID, s.Run).Get(ctx, &got); err != nil {
		return err
	}
	it := sdk.GetWorkflowHistory(ctx, s.ID, s.Run, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var started time.Time
	var starts, timers, fired, completed int
	for next := int64(1); it.HasNext(); next++ {
		e, err := it.Next()
		if err != nil {
			return err
		}
		if e.EventId != next {
			return fmt.Errorf("history gap at %d", next)
		}
		switch e.EventType {
		case enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED:
			starts++
			started = e.EventTime.AsTime()
			s.OpenedUS = started.UnixMicro()
		case enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED:
			if s.CommittedEvent != 0 && s.CommittedEvent != e.EventId {
				return fmt.Errorf("committed event changed on %s", s.ID)
			}
			if e.GetWorkflowExecutionSignaledEventAttributes().SignalName != "release" {
				return fmt.Errorf("unexpected signal on %s", s.ID)
			}
			s.Signals++
		case enums.EVENT_TYPE_TIMER_STARTED:
			timers++
		case enums.EVENT_TYPE_TIMER_FIRED:
			fired++
		case enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED:
			completed++
			s.ClosedUS = e.EventTime.AsTime().UnixMicro()
			s.LifetimeUS = e.EventTime.AsTime().Sub(started).Microseconds()
		}
	}
	if got != s.ID || starts != 1 || s.Signals != 1 || timers != 1 || fired != 1 || completed != 1 || s.LifetimeUS < minUS || s.LifetimeUS > maxUS {
		return fmt.Errorf("unexpected history %+v result=%q starts=%d timers=%d/%d completed=%d", s, got, starts, timers, fired, completed)
	}
	return nil
}

func TestFrontendRollingLoad(t *testing.T) {
	frontendRollingFixture(t, false)
}

func TestFrontendCommittedPostgresRestart(t *testing.T) {
	if os.Getenv("ROLLING_EARLY") == "1" && os.Getenv("ROLLING_OVERLAP") != "1" {
		t.Fatal("early History requires overlapping outage")
	}
	if os.Getenv("ROLLING_POSTGRES") != "1" || os.Getenv("ROLLING_COMMIT") != "1" || os.Getenv("ROLLING_VETH") != "1" {
		t.Skip("dedicated PostgreSQL restart fixture")
	}
	if os.Getenv("ROLLING_HISTORY") == "1" || os.Getenv("ROLLING_CRASH") == "1" {
		t.Fatal("cannot combine PostgreSQL and History restarts")
	}
	frontendRollingFixture(t, true)
}

func TestFrontendCommittedHistoryRestart(t *testing.T) {
	if os.Getenv("ROLLING_HISTORY") != "1" || os.Getenv("ROLLING_COMMIT") != "1" || os.Getenv("ROLLING_VETH") != "1" {
		t.Skip("dedicated History restart fixture")
	}
	frontendRollingFixture(t, true)
}

func frontendRollingFixture(t *testing.T, restart bool) {
	if os.Getenv("ROLLING_LOAD") != "1" {
		t.Skip("dedicated Actions fixture")
	}
	out := os.Getenv("RESULTS")
	candidate := os.Getenv("ROLLING_CANDIDATE")
	if candidate != cluster.Go && candidate != cluster.Rust {
		t.Fatal("expected Go control or Rust Frontend")
	}
	store := "frontend_rolling_"
	pair := os.Getenv("ROLLING_PAIR")
	repeated := pair != ""
	if repeated {
		if !slices.Contains([]string{"a", "b", "c", "d", "a_release", "b_release", "c_release"}, pair) {
			t.Fatal("invalid load pair")
		}
		store += pair + "_"
	}
	if os.Getenv("ROLLING_OVERLAP") == "1" {
		owner := os.Getenv("ROLLING_RECOVER")
		if !restart || candidate != cluster.Rust || os.Getenv("ROLLING_PG_CRASH") != "1" ||
			os.Getenv("ROLLING_POSTGRES") != "1" || (owner != cluster.Go && owner != cluster.Rust) {
			t.Fatal("requires dedicated overlapping crash trial")
		}
		store += "recover_" + owner + "_"
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" ||
		os.Getenv("DBNAME") != "temporal_"+store+candidate || os.Getenv("VISIBILITY_DBNAME") != "visibility_"+store+candidate || out == "" || os.Getenv("EVALS_SCENARIO") != "" {
		t.Fatal("requires isolated Actions PostgreSQL and local listeners")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	env, err := serverEnvironment()
	check(err)
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	impl := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": cluster.Go}
	if restart && (os.Getenv("ROLLING_CRASH") == "1" || (os.Getenv("ROLLING_POSTGRES") == "1" && (pair == "c" || pair == "d"))) {
		impl["history"] = cluster.Rust
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: binaries, Env: env, LogDir: out, Impl: impl,
	})
	check(err)
	defer c.Kill()
	before := c.PIDs()
	for role, pid := range before {
		_, err := verifiedExecutable(pid, impl[role])
		check(err)
	}
	ns := "rolling-" + uuid.NewString()
	setup, err := scenarios.SetupNamespace(ctx, c, ns)
	check(err)
	setup.Close()

	log, err := os.Create(filepath.Join(out, "candidate-frontend.log"))
	check(err)
	defer log.Close()
	cmd := exec.CommandContext(ctx, binaries[candidate], "--allow-no-auth", "start", "--service", "frontend")
	cmd.Env = append(env, "FRONTEND_GRPC_PORT=9233", "FRONTEND_MEMBERSHIP_PORT=9933", "FRONTEND_HTTP_PORT=9243")
	cmd.Stdout, cmd.Stderr = log, log
	check(cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	const address = "127.0.0.1:9233"
	check(c.ExpectSecondFrontend(ctx, address))
	_, err = verifiedExecutable(cmd.Process.Pid, candidate)
	check(err)
	dial := func(addr string) client.Client {
		sdk, err := client.DialContext(ctx, client.Options{HostPort: addr, Namespace: ns})
		check(err)
		_, err = sdk.CountWorkflow(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: ns})
		check(err)
		return sdk
	}
	primary, secondary := cluster.FrontendAddress, address
	if os.Getenv("ROLLING_VETH") == "1" {
		primary, secondary = "192.0.2.2:7233", "192.0.2.2:9233"
	}
	goSDK := dial(primary)
	defer goSDK.Close()
	nextSDK := dial(secondary)
	defer nextSDK.Close()
	if restart {
		if !slices.Contains([]string{"a", "b", "c", "d"}, pair) {
			t.Fatal("History restart requires paired stores")
		}
		source, target := goSDK, nextSDK
		if pair == "b" || pair == "d" {
			source, target = nextSDK, goSDK
		}
		check(committedHistoryRestart(t, ctx, c, ns, out, source, target))
		_, err = verifiedExecutable(cmd.Process.Pid, candidate)
		check(err)
		return
	}
	startWorker := func(sdk client.Client) func() {
		w := worker.New(sdk, ns, worker.Options{StickyScheduleToStartTimeout: time.Second})
		w.RegisterWorkflow(rollingWorkflow)
		check(w.Start())
		stop := sync.OnceFunc(w.Stop)
		return stop
	}
	stopGo := startWorker(goSDK)
	defer stopGo()
	var phase atomic.Int32
	origin := time.Now()
	peers := []client.Client{goSDK, nextSDK, goSDK}
	limit, spacing := 360, 500*time.Millisecond
	if repeated {
		limit, spacing = 480, 125*time.Millisecond
	}
	samples := make([]rollingSample, limit)
	failures := make(chan error, limit)
	done := make(chan int, 1)
	halt := make(chan struct{})
	go func() {
		var pending sync.WaitGroup
		i := 0
		defer func() {
			pending.Wait()
			done <- i
		}()
		for ; i < limit; i++ {
			due := origin.Add(time.Duration(i) * spacing)
			select {
			case <-ctx.Done():
				return
			case <-halt:
				return
			case <-time.After(time.Until(due)):
			}
			s := &samples[i]
			s.ID, s.RequestID = fmt.Sprintf("%s-%03d", ns, i), uuid.NewString()
			if os.Getenv("ROLLING_COMMIT") == "1" {
				if i == 56 || i == 296 {
					s.RequestID = "commit-" + s.RequestID
				} else {
					s.RequestID = "track-" + s.RequestID
				}
			} else if os.Getenv("ROLLING_RESET") == "1" {
				// First signal about 0.45s after upgrade and rollback.
				if i == 68 || i == 308 {
					s.RequestID = "reset-" + s.RequestID
				} else {
					s.RequestID = "track-" + s.RequestID
				}
			}
			pending.Go(func() {
				if err := s.drive(ctx, origin, due, ns, peers, &phase); err != nil {
					failures <- err
				}
			})
		}
	}()
	// Switch between launch slots. Never compensate for late readiness by
	// silently shortening the candidate measurement window.
	at := func(second int) {
		time.Sleep(time.Until(origin.Add(time.Duration(second)*time.Second + spacing/2)))
	}
	switchTo := func(next int32) int64 {
		interrupt := os.Getenv("ROLLING_INTERRUPT") == "1"
		loss := func(percent string) {
			output, err := exec.CommandContext(ctx, "sudo", "-n", "ip", "netns", "exec", "rolling",
				"tc", "qdisc", "change", "dev", "rolling-peer", "root", "netem", "delay", "5ms", "loss", percent).CombinedOutput()
			if err != nil {
				t.Fatalf("netem %s: %v %s", percent, err, output)
			}
		}
		if interrupt {
			if !repeated || os.Getenv("ROLLING_VETH") != "1" {
				t.Fatal("requires isolated network trials")
			}
			loss("100%")
		}
		phase.Store(next)
		cut := time.Since(origin)
		if interrupt {
			time.Sleep(600 * time.Millisecond)
			loss("0%")
			restored := time.Since(origin)
			t.Logf("interruption phase=%d begin=%d restored=%d", next, cut.Milliseconds(), restored.Milliseconds())
			if restored-cut > time.Second {
				t.Fatal("interruption exceeded one second")
			}
		}
		time.Sleep(time.Until(origin.Add(cut + 6*time.Second)))
		return cut.Milliseconds()
	}
	if repeated {
		at(11)
	} else {
		time.Sleep(12 * time.Second)
	}
	stopNext := startWorker(nextSDK)
	defer stopNext()
	if repeated {
		at(12)
	}
	up := switchTo(1)
	stopGo()
	check(c.StopService("frontend"))
	time.Sleep(8 * time.Second)
	check(c.StartService(ctx, "frontend"))
	after := c.PIDs()
	if before["frontend"] == after["frontend"] {
		t.Fatal("Go Frontend was not replaced")
	}
	_, err = verifiedExecutable(after["frontend"], cluster.Go)
	check(err)
	_, err = goSDK.CountWorkflow(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: ns})
	check(err)
	if repeated {
		at(41)
	}
	stopRollback := startWorker(goSDK)
	defer stopRollback()
	if repeated {
		at(42)
	}
	down := switchTo(2)
	t.Logf("namespace=%s go=%d %s=%d go=%d cutovers-ms=%d,%d", ns, before["frontend"], candidate, cmd.Process.Pid, after["frontend"], up, down)
	stopNext()
	check(cmd.Process.Signal(syscall.SIGTERM))
	check(cmd.Wait())
	if repeated {
		at(60)
	} else {
		time.Sleep(10 * time.Second)
	}
	close(halt)
	count := <-done
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	if t.Failed() || (!repeated && count == limit) {
		t.Fatalf("load failed or hit safety limit after %d starts", count)
	}
	if repeated && (count != limit || up > 12250 || down > 42250) {
		t.Fatalf("missed comparison schedule: starts=%d switch-ms=%d,%d", count, up, down)
	}
	samples = samples[:count]
	verifyRollingLedger(t, ctx, goSDK, ns, samples, []int64{up, down}, out)
	if repeated {
		compareRollingSignals(t, samples)
	}
	for role, pid := range c.PIDs() {
		if role != "frontend" && before[role] != pid {
			t.Fatalf("%s changed during rollout", role)
		}
		_, err := verifiedExecutable(pid, cluster.Go)
		check(err)
	}
}

func compareRollingSignals(t *testing.T, samples []rollingSample) {
	t.Helper()
	var opened, closed, signals []int64
	for i, s := range samples {
		opened = append(opened, s.OpenedUS)
		closed = append(closed, s.ClosedUS)
		// Starts from 9s through 36.875s send their first signals around
		// 13s through 40.875s. Keep the same 224 slots in every trial.
		if i >= 72 && i < 296 {
			if s.Phase[1] != 1 {
				t.Fatalf("slot %d missed candidate: %+v", i, s)
			}
			signals = append(signals, s.LatencyUS[1])
		}
	}
	slices.Sort(opened)
	slices.Sort(closed)
	peak, ended := 0, 0
	for i, start := range opened {
		for ended < len(closed) && closed[ended] <= start {
			ended++
		}
		peak = max(peak, i+1-ended)
	}
	if peak < 60 || len(signals) != 224 {
		t.Fatalf("insufficient concurrency or samples: %d/%d", peak, len(signals))
	}
	slices.Sort(signals)
	t.Logf("matched signals=%d peak-open=%d p95-us=%d", len(signals), peak, signals[(95*len(signals)-1)/100])
}

func verifyRollingLedger(t *testing.T, ctx context.Context, sdk client.Client, ns string, samples []rollingSample, cuts []int64, out string) {
	t.Helper()
	expected := map[string]string{}
	runs := map[string]bool{}
	var latency [3][4][]int64
	var crossings, retries [2]int
	var maxLag int64
	for i := range samples {
		s := &samples[i]
		if s.Run == "" || runs[s.Run] || expected[s.ID] != "" {
			t.Fatalf("duplicate or empty run: %+v", s)
		}
		expected[s.ID], runs[s.Run] = s.Run, true
		if err := s.verify(ctx, sdk); err != nil {
			t.Fatalf("%s: %v", s.ID, err)
		}
		maxLag = max(maxLag, s.LagMS)
		for j, phase := range s.Phase {
			latency[phase][j] = append(latency[phase][j], s.LatencyUS[j])
		}
		latency[s.Phase[0]][3] = append(latency[s.Phase[0]][3], s.LifetimeUS)
		for j, at := range cuts {
			if s.AckMS[0] < at && s.SentMS[1] > at && s.Phase[0] != s.Phase[1] {
				crossings[j]++
			}
			if s.AckMS[1] < at && s.SentMS[2] > at && s.Phase[1] != s.Phase[2] {
				retries[j]++
			}
		}
	}
	data, err := json.MarshalIndent(samples, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(out, "ledger.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	for phase, metrics := range latency {
		for metric, values := range metrics {
			if len(values) < 12 {
				t.Fatalf("insufficient phase %d metric %d samples: %d", phase, metric, len(values))
			}
			slices.Sort(values)
			name := []string{"start", "signal", "replay", "lifetime"}[metric]
			t.Logf("phase=%d metric=%s n=%d p50-us=%d p95-us=%d max-us=%d", phase, name, len(values), values[(len(values)-1)/2], values[(95*len(values)-1)/100], values[len(values)-1])
		}
	}
	if min(crossings[0], crossings[1]) < 4 || min(retries[0], retries[1]) < 1 {
		t.Fatalf("insufficient cross-Frontend requests: starts=%v replay=%v", crossings, retries)
	}
	// A successful Get alone would miss an extra execution with a different run ID.
	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		seen := map[string]bool{}
		req := &wf.ListWorkflowExecutionsRequest{Namespace: ns, PageSize: 25}
		for {
			page, err := sdk.WorkflowService().ListWorkflowExecutions(wait, req)
			if err != nil {
				t.Fatalf("visibility after %d rows: %v", len(seen), err)
			}
			for _, row := range page.Executions {
				id := row.Execution.WorkflowId
				if seen[id] || expected[id] != row.Execution.RunId || row.Status != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
					t.Fatalf("unexpected visibility row %v", row)
				}
				seen[id] = true
			}
			req.NextPageToken = page.NextPageToken
			if len(req.NextPageToken) == 0 {
				break
			}
			// Keep the post-drain scan below Go's default 10 visibility
			// requests per namespace per second, even for a 20-page ledger.
			time.Sleep(125 * time.Millisecond)
		}
		if len(seen) == len(samples) {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Logf("rolling completed=%d duplicates=0 crossed=%v replayed=%v max-launch-lag-ms=%d", len(samples), crossings, retries, maxLag)
}
