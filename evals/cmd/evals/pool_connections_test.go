package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Members write their heartbeats every 10 to 15 seconds, so each service uses its main pool in this time.
const heartbeats = 17 * time.Second

// connectionLoss is what each service counted while its connections were lost.
type connectionLoss struct {
	event         string
	before, after map[string][]metricSample
	during        map[string][]metricSample
	// Until the Frontend could write again.
	recovery time.Duration
}

// rustWorkerParts turns on parts of the Rust Worker, which has none by default. Go ignores them.
func rustWorkerParts(t *testing.T, plugin string) []string {
	t.Helper()
	if rustWorkerReadsVisibility(plugin) {
		return []string{"TEMPORAL_SERVER_CONFIG_FILE_PATH=" + configWithoutTLS(t), "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE=evals-schedule-unknown", "TEMPORAL_WORKER_BUILD_ID_DRY_RUN=1"}
	}
	return []string{"TEMPORAL_WORKER_BATCH_NAMESPACE=pools-batch"}
}

// configWithoutTLS writes the default configuration without the TLS sections of the databases, which
// are disabled. The scanners of the Rust Worker refuse to run if there are any.
func configWithoutTLS(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile("../../../go/common/config/config_template_embedded.yaml")
	if err != nil {
		t.Fatal(err)
	}
	const section = "                tls:"
	var kept strings.Builder
	removed, inside := 0, false
	for line := range strings.Lines(string(data)) {
		if strings.TrimRight(line, "\n") == section {
			removed, inside = removed+1, true
			continue
		}
		if inside = inside && strings.HasPrefix(line, "                    "); !inside {
			kept.WriteString(line)
		}
	}
	if removed == 0 {
		t.Fatal("the default configuration has no TLS sections")
	}
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(kept.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// rustWorkerReadsVisibility tells whether the Rust Worker opens a visibility pool. Go's always does,
// for its scanners. Those of Rust only run with postgres12 so far.
func rustWorkerReadsVisibility(plugin string) bool { return plugin == "postgres12" }

// withoutVisibility returns what Go's Worker would report without its visibility pool: no gauges for
// it, and one connect less.
func withoutVisibility(t *testing.T, fixed []string) []string {
	t.Helper()
	const attempts = "persistence_session_refresh_attempts map[service_name:worker] = "
	var kept []string
	gauges, connects := 0, 0
	for _, text := range fixed {
		switch {
		case strings.Contains(text, "db_kind:visibility"):
			gauges++
			continue
		case text == attempts+"2":
			connects++
			text = attempts + "1"
		}
		kept = append(kept, text)
	}
	if gauges != 4 || connects != 1 {
		t.Errorf("Go's Worker has no usual visibility pool: %q", fixed)
	}
	return kept
}

func storeDatabases() string {
	return "'" + os.Getenv("DBNAME") + "', '" + os.Getenv("VISIBILITY_DBNAME") + "'"
}

// endSessions ends all sessions of the servers, while the database keeps running.
func endSessions(t *testing.T, plugin string) {
	t.Helper()
	if plugin != "mysql8" {
		inStoreContainer(t, "psql", "-U", os.Getenv("SQL_USER"), "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c",
			"SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname IN ("+storeDatabases()+")")
		return
	}
	mysql := []string{"mysql", "-u" + os.Getenv("SQL_USER"), "-N", "-B", "-e"}
	ids := strings.Fields(inStoreContainer(t, append(mysql, "SELECT id FROM information_schema.processlist WHERE db IN ("+storeDatabases()+")")...))
	for _, id := range ids {
		// Those that end by themselves cannot be killed.
		args := append([]string{"exec", "-e", "MYSQL_PWD=" + os.Getenv("SQL_PASSWORD"), os.Getenv("STORE_CONTAINER")}, mysql...)
		_ = exec.Command("docker", append(args, "KILL "+id)...).Run()
	}
}

// restartDatabase stops the database for long enough that every service notices.
func restartDatabase(t *testing.T, stopped func()) {
	t.Helper()
	container := os.Getenv("STORE_CONTAINER")
	if out, err := exec.Command("docker", "stop", "-t", "20", container).CombinedOutput(); err != nil {
		t.Fatalf("stop the database: %v: %s", err, out)
	}
	defer func() {
		if out, err := exec.Command("docker", "start", container).CombinedOutput(); err != nil {
			t.Fatalf("start the database: %v: %s", err, out)
		}
	}()
	time.Sleep(heartbeats)
	stopped()
}

func loseConnections(t *testing.T, ctx context.Context, plugin, impl string, pids map[string]int, register func(string) error) []connectionLoss {
	t.Helper()
	read := func() map[string][]metricSample {
		all := map[string][]metricSample{}
		for service := range pids {
			samples, err := scrapeMetrics(ctx, poolEndpoints[service])
			if err != nil {
				t.Fatalf("%s %s: %v", impl, service, err)
			}
			all[service] = refreshes(samples)
			if reconnectOnly() {
				for _, sample := range samples {
					if sample.name == "persistence_sqlx_connections_created" && sample.labels["service_name"] == service {
						all[service] = append(all[service], sample)
					}
				}
			}
		}
		return all
	}
	var losses []connectionLoss
	for _, event := range []struct {
		name string
		do   func(*connectionLoss)
	}{
		{"sessions-ended", func(*connectionLoss) { endSessions(t, plugin) }},
		{"database-restarted", func(loss *connectionLoss) {
			restartDatabase(t, func() {
				if reconnectOnly() {
					loss.during = read()
				}
			})
		}},
	} {
		if reconnectOnly() && event.name != "database-restarted" {
			continue
		}
		loss := connectionLoss{event: event.name, before: read()}
		event.do(&loss)
		for start := time.Now(); ; time.Sleep(500 * time.Millisecond) {
			err := register(event.name)
			loss.recovery = time.Since(start)
			if err == nil || strings.Contains(err.Error(), "already exists") {
				break
			}
			if loss.recovery > 90*time.Second {
				t.Errorf("%s did not recover after %s: %v", impl, event.name, err)
				break
			}
		}
		time.Sleep(heartbeats)
		loss.after = read()
		losses = append(losses, loss)
		for service, pid := range pids {
			if err := syscall.Kill(pid, 0); err != nil {
				t.Errorf("%s %s did not survive %s: %v", impl, service, event.name, err)
			}
		}
	}
	return losses
}

func reconnectOnly() bool {
	return os.Getenv("SQL_RECONNECT_ONLY") == "true"
}

func compareReconnect(t *testing.T, goRun, rustRun poolRun) {
	for impl, run := range map[string]poolRun{"Go": goRun, "Rust": rustRun} {
		if len(run.losses) != 1 || run.losses[0].event != "database-restarted" {
			t.Fatalf("%s: expected one isolated restart", impl)
		}
		loss := run.losses[0]
		for service := range poolEndpoints {
			before := refreshCounts(service, loss.before[service])
			down := refreshCounts(service, loss.during[service])
			after := refreshCounts(service, loss.after[service])
			if impl == "Rust" {
				for _, kind := range []string{"main", "visibility"} {
					key := "created-" + kind
					t.Logf("Rust %s %s: baseline=%v stopped=%v recovered=%v", service, key, before[key], down[key], after[key])
					if kind == "main" && (before[key] <= 0 || after[key] <= down[key]) {
						t.Errorf("Rust %s: missing initial or replacement main connection", service)
					}
					if down[key] < before[key] || after[key] < down[key] {
						t.Errorf("Rust %s: %s decreased", service, key)
					}
				}
			}
			if before["attempts"] <= 0 {
				t.Errorf("%s %s: missing baseline attempts", impl, service)
			}
			for _, counter := range []string{"attempts", "error", "throttle"} {
				baseline, outage, recovered := before[counter], down[counter], after[counter]
				t.Logf("%s %s %s: baseline=%v outage_delta=%v recovery_delta=%v", impl, service, counter, baseline, outage-baseline, recovered-outage)
				if outage < baseline || recovered < outage {
					t.Errorf("%s %s: %s decreased", impl, service, counter)
				}
			}
			if impl == "Go" && down["error"] <= before["error"] {
				t.Errorf("Go %s: no failed refresh while SQL was down", service)
			}
		}
	}
}

// refreshCounts returns the attempts and failures of a service itself, without those of its start.
func refreshCounts(service string, samples []metricSample) map[string]float64 {
	counts := map[string]float64{}
	for _, s := range samples {
		if s.labels["service_name"] != service {
			continue
		}
		if s.name == "persistence_sqlx_connections_created" {
			counts["created-"+s.labels["db_kind"]] = s.value
		} else if s.name == "persistence_session_refresh_attempts" {
			counts["attempts"] = s.value
		} else {
			counts[s.labels["failure"]] = s.value
		}
	}
	return counts
}

// compareLosses checks that both servers get over lost connections and that their pools report after
// that. How often they refresh differs: Go's handle opens a new pool when a connection breaks, while
// sqlx replaces the connection within the pool.
func compareLosses(t *testing.T, plugin string, goRun, rustRun poolRun) {
	services := []string{"frontend", "history", "matching", "worker"}
	for impl, run := range map[string]poolRun{"Go": goRun, "Rust": rustRun} {
		for _, loss := range run.losses {
			t.Logf("%s, %s: wrote again after %s", impl, loss.event, loss.recovery.Round(100*time.Millisecond))
			grown := 0
			for _, service := range services {
				before, after := refreshCounts(service, loss.before[service]), refreshCounts(service, loss.after[service])
				t.Logf("%s, %s: %s %v to %v", impl, loss.event, service, before, after)
				if after["attempts"] > before["attempts"] {
					grown++
				}
				if impl == "Rust" && after["error"] != 0 {
					t.Errorf("Rust %s counted a refresh that could not connect", service)
				}
			}
			if impl == "Go" && loss.event == "database-restarted" && grown != len(services) {
				t.Errorf("only %d Go services refreshed after the restart", grown)
			}
		}
		for _, service := range services {
			pools := run.recovered[service]
			t.Logf("%s %s, recovered:", impl, service)
			logPools(t, impl, pools)
			checkPools(t, impl, service, pools, true)
			if pools.max == 0 {
				t.Errorf("%s %s has no connections anymore", impl, service)
			}
		}
	}
	for _, service := range services {
		// The number of refreshes differs, but not which pools there are and their limits.
		gauges := func(run poolRun) []string {
			return slices.DeleteFunc(fixedPools(run.recovered[service].samples), func(s string) bool {
				return strings.HasPrefix(s, "persistence_session_") ||
					service == "worker" && !rustWorkerReadsVisibility(plugin) && strings.Contains(s, "db_kind:visibility")
			})
		}
		if want, got := gauges(goRun), gauges(rustRun); !slices.Equal(want, got) {
			t.Errorf("%s: pools differ after the restart\nGo:   %q\nRust: %q", service, want, got)
		}
	}
}
