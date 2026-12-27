package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
)

func TestHistoryReadiness(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "history_readiness" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Skip("requires disposable Actions database")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	env, err := serverEnvironment()
	check(err)
	config, err := filepath.Abs("../../../rust/crates/temporal-config/src/config_template_embedded.yaml")
	check(err)
	env = append(env, "TEMPORAL_SERVER_CONFIG_FILE_PATH="+config)
	impl, logs := os.Getenv("FIRST"), os.Getenv("RESULTS")
	bins := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: bins, Env: env, LogDir: logs,
		Impl: map[string]string{"frontend": cluster.Go, "matching": cluster.Go, "worker": cluster.Go, "history": impl}})
	check(err)
	defer servers.Kill()
	check(servers.StopService("history"))

	// Keep the three Go peers live and watch the replacement through SIGTERM.
	path := filepath.Join(logs, "replacement.log")
	out, err := os.Create(path)
	check(err)
	defer out.Close()
	cmd := exec.CommandContext(ctx, bins[impl], "--allow-no-auth", "start", "--service", "history")
	cmd.Env, cmd.Stdout, cmd.Stderr = env, out, out
	check(cmd.Start())
	defer cmd.Process.Kill()
	var start, bootstrap, acquired time.Time
	check(awaitRestore(ctx, "initial acquisition", func(context.Context) error {
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, line := range bytes.Split(data, []byte("\n")) {
			var entry struct {
				Ts  time.Time
				Msg string
			}
			if json.Unmarshal(line, &entry) != nil {
				continue
			}
			switch strings.ToLower(entry.Msg) {
			case "history starting":
				start = entry.Ts
			case "bootstrap hosts fetched", "membership bootstrap hosts fetched":
				if bootstrap.IsZero() {
					bootstrap = entry.Ts
				}
			case "initial shards ready":
				acquired = entry.Ts
			}
		}
		if acquired.IsZero() {
			return fmt.Errorf("waiting for initial shards")
		}
		return nil
	}))
	if start.IsZero() || bootstrap.Sub(start) < 2*time.Second || acquired.Before(bootstrap) {
		t.Fatalf("invalid order start=%v bootstrap=%v acquired=%v", start, bootstrap, acquired)
	}
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	check(err)
	defer conn.Close()
	names := []string{"temporal.api.workflowservice.v1.HistoryService"}
	if impl == cluster.Rust {
		names = append(names, "temporal.server.api.historyservice.v1.HistoryService")
	}
	var watches []health.Health_WatchClient
	for _, name := range names {
		watch, err := health.NewHealthClient(conn).Watch(ctx, &health.HealthCheckRequest{Service: name})
		check(err)
		initial, err := watch.Recv()
		check(err)
		if initial.Status != health.HealthCheckResponse_NOT_SERVING {
			t.Fatalf("%s before SIGTERM: %v", name, initial)
		}
		watches = append(watches, watch)
	}
	// Place the scheduled health transition inside Rust's two-second drain
	// grace period. Observe stream closure independently of process exit.
	deadline := acquired.Add(5 * time.Second)
	type observation struct {
		name   string
		closed time.Time
		update *health.HealthCheckResponse
	}
	results := make(chan observation, len(watches))
	for i, watch := range watches {
		go func() {
			for {
				update, err := watch.Recv()
				if err != nil || update.Status != health.HealthCheckResponse_NOT_SERVING {
					results <- observation{names[i], time.Now(), update}
					return
				}
			}
		}()
	}
	select {
	case <-time.After(time.Until(deadline.Add(-time.Second))):
	case early := <-results:
		t.Fatalf("premature watch termination or status on %s: %v", early.name, early.update)
	}
	elapsed := time.Since(acquired)
	if elapsed < 0 || elapsed >= 5*time.Second {
		t.Fatalf("missed stabilization window: %s", elapsed)
	}
	check(stopRestoreServer(cmd))
	for range watches {
		result := <-results
		check(ctx.Err())
		if result.update != nil || result.closed.Before(deadline) {
			t.Fatalf("%s unexpected update %v or early close at %s relative to readiness", result.name, result.update, result.closed.Sub(deadline))
		}
		t.Logf("%s watch closed %s after scheduled readiness", result.name, result.closed.Sub(deadline))
	}
	t.Logf("%s bootstrap after %s, SIGTERM %s after acquisition, clean exit without SERVING on %v", impl, bootstrap.Sub(start), elapsed, names)
}
