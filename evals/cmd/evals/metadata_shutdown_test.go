package main

import (
	"context"
	"net"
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
)

func TestHistoryMetadataShutdown(t *testing.T) {
	impl, out := os.Getenv("METADATA_STOP"), os.Getenv("RESULTS")
	if impl == "" {
		t.Skip("dedicated startup fixture")
	}
	if (impl != cluster.Go && impl != cluster.Rust) || out == "" || os.Getenv("GITHUB_ACTIONS") != "true" ||
		os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || os.Getenv("EVALS_SCENARIO") != "" ||
		os.Getenv("DBNAME") != "temporal_metadata_stop_"+impl || os.Getenv("VISIBILITY_DBNAME") != "visibility_metadata_stop_"+impl {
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
	db, err := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/"+os.Getenv("DBNAME")+"?sslmode=disable")
	check(err)
	defer db.Close(ctx)
	tx, err := db.Begin(ctx)
	check(err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "LOCK TABLE cluster_metadata_info IN ACCESS EXCLUSIVE MODE NOWAIT")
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
			WHERE relation='cluster_metadata_info'::regclass AND mode='AccessShareLock'
			AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&blocked))
		return blocked
	}
	unready := func() {
		conn, err := net.DialTimeout("tcp", "127.0.0.1:7234", 100*time.Millisecond)
		if err == nil {
			conn.Close()
			t.Fatal("History opened its listener before metadata initialization")
		}
	}
	deadline := time.After(15 * time.Second)
	for !waiting() {
		select {
		case <-done:
			t.Fatalf("exited before reaching metadata: %v", cmd.ProcessState)
		case <-deadline:
			t.Fatal("no blocked metadata read")
		case <-time.After(50 * time.Millisecond):
		}
	}
	unready()
	start := time.Now()
	check(cmd.Process.Signal(syscall.SIGTERM))
	select {
	case <-done:
		t.Logf("metadata blocked impl=%s exit=%v elapsed-us=%d", impl, cmd.ProcessState, time.Since(start).Microseconds())
	case <-time.After(5 * time.Second):
		unready()
		if impl != cluster.Go || !waiting() {
			t.Fatalf("unexpected pending startup after SIGTERM for %s", impl)
		}
		// Pinned Go queues SIGTERM behind the lock. Reap the control
		// before releasing it so the control cannot initialize the store.
		t.Log("Go metadata still blocked 5s after SIGTERM, forcing fixture cleanup")
		check(cmd.Process.Kill())
		<-done
		if cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Fatal("unexpected Go control exit")
		}
	}
	if impl == cluster.Rust && (!cmd.ProcessState.Success() || time.Since(start) > 2*time.Second) {
		t.Fatal("Rust did not stop promptly and cleanly")
	}
	check(tx.Rollback(ctx))
	var rows int
	check(db.QueryRow(ctx, "SELECT count(*) FROM cluster_metadata_info").Scan(&rows))
	if rows != 0 {
		t.Fatalf("interrupted bootstrap left %d metadata rows", rows)
	}
	servers, err := cluster.Start(ctx, cluster.Config{
		Binaries: bins, Env: env, LogDir: out,
		Impl: map[string]string{"frontend": cluster.Go, "history": impl, "matching": cluster.Go, "worker": cluster.Go},
	})
	check(err)
	defer servers.Kill()
	_, err = verifiedExecutable(servers.PIDs()["history"], impl)
	check(err)
	ns := "startup-" + uuid.NewString()
	setup, err := scenarios.SetupNamespace(ctx, servers, ns)
	check(err)
	defer setup.Close()
	sdk := setup.Client
	w := worker.New(sdk, ns, worker.Options{})
	w.RegisterWorkflow(rollingWorkflow)
	check(w.Start())
	defer w.Stop()
	id := ns + "-restart"
	run, err := sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: ns}, rollingWorkflow)
	check(err)
	check(sdk.SignalWorkflow(ctx, id, run.GetRunID(), "release", nil))
	sample := rollingSample{ID: id, Run: run.GetRunID()}
	check(sample.verifyOutcome(ctx, sdk, 4000000, 60000000))
	t.Logf("normal restart impl=%s signals=%d", impl, sample.Signals)
}
