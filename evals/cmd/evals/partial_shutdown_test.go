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
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
)

func TestPartialShutdown(t *testing.T) {
	impl, out := os.Getenv("PARTIAL_STOP"), os.Getenv("RESULTS")
	if impl == "" {
		t.Skip("dedicated partial startup fixture")
	}
	if (impl != cluster.Go && impl != cluster.Rust) || out == "" || os.Getenv("GITHUB_ACTIONS") != "true" ||
		os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || os.Getenv("EVALS_SCENARIO") != "" ||
		os.Getenv("DBNAME") != "temporal_partial_stop_"+impl || os.Getenv("VISIBILITY_DBNAME") != "visibility_partial_stop_"+impl {
		t.Fatal("requires disposable Actions databases")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	env, err := serverEnvironment()
	check(err)
	db, err := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/"+os.Getenv("DBNAME")+"?sslmode=disable")
	check(err)
	defer db.Close(ctx)
	// The updatable view leaves bootstrap writes and point reads untouched.
	// Only the second registry scan waits on our session's advisory lock.
	_, err = db.Exec(ctx, `
		CREATE SEQUENCE registry_scans;
		CREATE FUNCTION registry_gate(n text) RETURNS boolean LANGUAGE plpgsql AS $$
		BEGIN
			IF n = 'temporal-system' AND current_query() ILIKE '%ORDER BY id LIMIT%' THEN
				IF nextval('registry_scans') = 2 THEN
					PERFORM pg_advisory_xact_lock(7351);
				END IF;
			END IF;
			RETURN true;
		END $$;
		ALTER TABLE namespaces RENAME TO registry_rows;
		CREATE VIEW namespaces AS SELECT * FROM registry_rows WHERE registry_gate(name);
		SELECT pg_advisory_lock(7351)`)
	check(err)
	bin := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}[impl]
	launch := func(file string) (*exec.Cmd, <-chan struct{}) {
		log, err := os.Create(filepath.Join(out, file))
		check(err)
		defer log.Close()
		cmd := exec.CommandContext(ctx, bin, "--allow-no-auth", "start", "--service", "matching", "--service", "history")
		cmd.Env, cmd.Stdout, cmd.Stderr = env, log, log
		check(cmd.Start())
		done := make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(done)
		}()
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			<-done
		})
		return cmd, done
	}
	serving := func(service string) bool {
		probe, stop := context.WithTimeout(ctx, 250*time.Millisecond)
		defer stop()
		port := map[string]string{"Matching": "7235", "History": "7234"}[service]
		conn, err := grpc.NewClient("127.0.0.1:"+port, grpc.WithTransportCredentials(insecure.NewCredentials()))
		check(err)
		defer conn.Close()
		reply, err := health.NewHealthClient(conn).Check(probe, &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1." + service + "Service"})
		return err == nil && reply.GetStatus() == health.HealthCheckResponse_SERVING
	}
	blocked := func() bool {
		var waiting bool
		check(db.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory'
			AND objid=7351 AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&waiting))
		return waiting
	}
	cmd, done := launch("pending.log")
	deadline := time.After(20 * time.Second)
	for !blocked() || !serving("Matching") {
		select {
		case <-done:
			t.Fatalf("early exit: %v", cmd.ProcessState)
		case <-deadline:
			t.Fatalf("missing partial startup, blocked=%v", blocked())
		case <-time.After(50 * time.Millisecond):
		}
	}
	if serving("History") || !blocked() {
		t.Fatal("History must still be blocked before SIGTERM")
	}
	t.Log("Matching serving, History blocked")
	start := time.Now()
	check(cmd.Process.Signal(syscall.SIGTERM))
	select {
	case <-done:
		t.Logf("impl=%s exit=%v elapsed-us=%d", impl, cmd.ProcessState, time.Since(start).Microseconds())
	case <-time.After(5 * time.Second):
		t.Logf("impl=%s pending at 5s blocked=%v matching-serving=%v history-serving=%v", impl, blocked(), serving("Matching"), serving("History"))
		check(cmd.Process.Kill())
		<-done
	}
	if impl == cluster.Rust && (!cmd.ProcessState.Success() || time.Since(start) > 5*time.Second) {
		t.Error("Rust did not cleanly stop partial startup")
	}
	_, err = db.Exec(ctx, `SELECT pg_advisory_unlock(7351);
		DROP VIEW namespaces;
		ALTER TABLE registry_rows RENAME TO namespaces`)
	check(err)
	restart, exited := launch("restart.log")
	deadline = time.After(45 * time.Second)
	for !serving("Matching") || !serving("History") {
		select {
		case <-exited:
			t.Fatalf("restart exited: %v", restart.ProcessState)
		case <-deadline:
			t.Fatal("restart did not become ready")
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Logf("restart ready impl=%s", impl)
	check(restart.Process.Signal(syscall.SIGTERM))
	select {
	case <-exited:
		if !restart.ProcessState.Success() {
			t.Fatal(restart.ProcessState)
		}
	case <-time.After(40 * time.Second):
		t.Fatal("normal shutdown timed out")
	}
}
