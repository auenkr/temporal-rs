package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
)

func TestHistoryNamespaceShutdown(t *testing.T) {
	impl, out := os.Getenv("NAMESPACE_STOP"), os.Getenv("RESULTS")
	if impl == "" {
		t.Skip("dedicated startup fixture")
	}
	if (impl != cluster.Go && impl != cluster.Rust) || out == "" || os.Getenv("GITHUB_ACTIONS") != "true" ||
		os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || os.Getenv("EVALS_SCENARIO") != "" ||
		os.Getenv("DBNAME") != "temporal_namespace_stop_"+impl || os.Getenv("VISIBILITY_DBNAME") != "visibility_namespace_stop_"+impl {
		t.Fatal("requires disposable Actions databases")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	env, err := serverEnvironment()
	check(err)
	bins := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	servers, err := cluster.Start(ctx, cluster.Config{
		Binaries: bins, Env: env, LogDir: out,
		Impl: map[string]string{"frontend": cluster.Go, "history": impl, "matching": cluster.Go, "worker": cluster.Go},
	})
	check(err)
	defer servers.Kill()
	_, err = verifiedExecutable(servers.PIDs()["history"], impl)
	check(err)
	ns := "namespace-stop-" + uuid.NewString()
	setup, err := scenarios.SetupNamespace(ctx, servers, ns)
	check(err)
	defer setup.Close()
	sdk := setup.Client
	s := rollingSample{ID: ns + "-restart"}
	run, err := sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: s.ID, TaskQueue: ns}, rollingWorkflow)
	check(err)
	s.Run = run.GetRunID()
	check(sdk.SignalWorkflow(ctx, s.ID, s.Run, "release", nil))
	check(s.readSignal(ctx, sdk))
	check(servers.StopService("history"))
	db, err := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/"+os.Getenv("DBNAME")+"?sslmode=disable")
	check(err)
	defer db.Close(ctx)
	tx, err := db.Begin(ctx)
	check(err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "LOCK TABLE namespaces IN SHARE MODE NOWAIT")
	check(err)
	log, err := os.Create(filepath.Join(out, "pending.log"))
	check(err)
	defer log.Close()
	cmd := exec.CommandContext(ctx, bins[impl], "--allow-no-auth", "start", "--service", "history")
	cmd.Env, cmd.Stdout, cmd.Stderr = env, log, log
	check(cmd.Start())
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(done)
	}()
	defer func() {
		_ = cmd.Process.Kill()
		<-done
	}()
	// pg_locks reflects live waiters even within the transaction holding the lock.
	waiting := func() bool {
		var blocked bool
		check(tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_locks
			WHERE relation='namespaces'::regclass AND mode='RowExclusiveLock'
			AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&blocked))
		return blocked
	}
	unready := func() {
		probe, stop := context.WithTimeout(ctx, 250*time.Millisecond)
		defer stop()
		conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
		check(err)
		defer conn.Close()
		reply, err := health.NewHealthClient(conn).Check(probe, &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.HistoryService"})
		if err == nil && reply.GetStatus() == health.HealthCheckResponse_SERVING {
			t.Fatal("History reported SERVING during system namespace initialization")
		}
		t.Logf("blocked readiness reply=%v err=%v", reply, err)
	}
	deadline := time.After(15 * time.Second)
	for !waiting() {
		select {
		case <-done:
			t.Fatalf("exited before namespace insert: %v", cmd.ProcessState)
		case <-deadline:
			t.Fatal("namespace insert did not block")
		case <-time.After(50 * time.Millisecond):
		}
	}
	unready()
	if !waiting() {
		t.Fatal("lost namespace blocker before SIGTERM")
	}
	start := time.Now()
	check(cmd.Process.Signal(syscall.SIGTERM))
	select {
	case <-done:
		t.Logf("namespace blocked impl=%s exit=%v elapsed-us=%d", impl, cmd.ProcessState, time.Since(start).Microseconds())
	case <-time.After(5 * time.Second):
		unready()
		if !waiting() {
			t.Fatal("shutdown pending without namespace blocker")
		}
		t.Logf("%s still waiting on namespace insert 5s after SIGTERM", impl)
		check(cmd.Process.Kill())
		<-done
	}
	if impl == cluster.Rust && (!cmd.ProcessState.Success() || time.Since(start) > 2*time.Second) {
		t.Error("Rust did not stop promptly and cleanly")
	}
	check(tx.Rollback(ctx))
	check(servers.StartStoppedHistory(ctx, impl))
	_, err = verifiedExecutable(servers.PIDs()["history"], impl)
	check(err)
	reloaded := rollingSample{ID: s.ID, Run: s.Run}
	check(reloaded.readSignal(ctx, sdk))
	if reloaded.CommittedEvent != s.CommittedEvent {
		t.Fatal("signal changed across History restart")
	}
	w := worker.New(sdk, ns, worker.Options{})
	w.RegisterWorkflow(rollingWorkflow)
	check(w.Start())
	defer w.Stop()
	check(s.verifyOutcome(ctx, sdk, 4000000, 150000000))
	t.Logf("normal restart impl=%s signals=%d event=%d", impl, s.Signals, s.CommittedEvent)
}
