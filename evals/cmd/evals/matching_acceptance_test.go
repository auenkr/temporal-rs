package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/report"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
)

// Verify the executable and the actual listening socket, not just the requested
// service map. Each server is started with exactly one --service argument.
func matchingOwners(t *testing.T, c *cluster.Cluster, impl string, prior map[string]int, restart bool) map[string]int {
	return serviceOwners(t, c, "matching", 7235, impl, prior, restart)
}

func serviceOwners(t *testing.T, c *cluster.Cluster, target string, port int, impl string, prior map[string]int, restart bool) map[string]int {
	t.Helper()
	pids := c.PIDs()
	for _, service := range []string{"matching", "history", "frontend", "worker"} {
		pid := pids[service]
		want := cluster.Go
		if service == target {
			want = impl
		}
		path, err := verifiedExecutable(pid, want)
		if err != nil {
			t.Fatalf("%s executable: %v", service, err)
		}
		cmd, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		if err != nil {
			t.Fatal(err)
		}
		args := strings.Split(strings.TrimSuffix(string(cmd), "\x00"), "\x00")
		if !slices.Equal(args[1:], []string{"--allow-no-auth", "start", "--service", service}) {
			t.Fatalf("unexpected %s command %q", service, args)
		}
		if prior != nil && (prior[service] != pid) != (restart && service == target) {
			t.Fatalf("unexpected PID transition for %s: %d -> %d", service, prior[service], pid)
		}
		t.Logf("%s %s pid=%d executable=%s", service, want, pid, path)
	}
	out, err := exec.Command("ss", "-H", "-ltnp", fmt.Sprintf("sport = :%d", port)).CombinedOutput()
	listener := strings.TrimSpace(string(out))
	if err != nil || strings.Contains(listener, "\n") || strings.Count(listener, "pid=") != 1 || !strings.Contains(listener, fmt.Sprintf("pid=%d,", pids[target])) {
		t.Fatalf("expected only %s pid %d on %d: %s %v", target, pids[target], port, listener, err)
	}
	t.Log(listener)
	return pids
}

func TestMatchingAcceptance(t *testing.T) {
	if os.Getenv("MATCHING_ACCEPTANCE") != "1" {
		t.Skip("run through Matching acceptance on Actions")
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("RESULTS") == "" || os.Getenv("EVALS_SCENARIO") != "" {
		t.Fatal("requires the dedicated Actions harness")
	}
	byName := map[string]scenarios.Scenario{"official_sdk": scenarios.OfficialSDK()}
	for _, s := range scenarios.All {
		byName[s.Name] = s
	}
	var results []*report.Result
	for _, impl := range []string{cluster.Go, cluster.Rust} {
		t.Run(impl, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
			defer cancel()
			out := os.Getenv("RESULTS")
			store := "matching_acceptance_" + impl
			t.Setenv("DBNAME", store)
			t.Setenv("VISIBILITY_DBNAME", store+"_visibility")
			env, err := serverEnvironment()
			if err != nil {
				t.Fatal(err)
			}
			services := map[string]string{"matching": impl, "frontend": cluster.Go, "history": cluster.Go, "worker": cluster.Go}
			result := &report.Result{Label: "matching-" + impl, SchemaVersion: 1, Commit: os.Getenv("GITHUB_SHA"), StartedAt: time.Now(), Services: map[string]report.Service{}, Status: report.Failed}
			defer func() {
				result.DurationMS = report.Milliseconds(time.Since(result.StartedAt))
				if err := result.Write(filepath.Join(out, impl+".json")); err != nil {
					t.Error(err)
				}
			}()
			c, err := cluster.Start(ctx, cluster.Config{
				Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")},
				Impl:     services,
				Env:      env,
				LogDir:   filepath.Join(out, impl),
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := c.Stop(); err != nil {
					result.Status = report.Failed
					t.Error(err)
				}
			}()
			pids := matchingOwners(t, c, impl, nil, false)
			for name, pid := range pids {
				result.Services[name] = report.Service{Impl: services[name], PID: pid, Executable: os.Getenv(strings.ToUpper(services[name]) + "_SERVER")}
			}
			e, err := scenarios.Setup(ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			for _, name := range []string{"workflow_complete", "workflow_activity", "signal", "query", "update", "official_sdk", "restart_matching", "restart_matching_with_backlog", "workflow_activity", "official_sdk"} {
				s, found := byName[name]
				if !found {
					t.Fatalf("missing scenario %s", name)
				}
				restart := strings.HasPrefix(name, "restart_")
				if pids["matching"] != result.Services["matching"].PID && !restart {
					s.Name += "_after_restart"
				}
				n := 3
				if restart || name == "official_sdk" {
					n = 1
				}
				r := runScenario(ctx, e, s, n)
				result.Scenarios = append(result.Scenarios, r)
				if r.Status != report.Passed || len(r.LatenciesMS) != n {
					t.Fatalf("%s: %+v", impl, r)
				}
				t.Logf("%s %s passed %d", impl, r.Name, n)
				pids = matchingOwners(t, c, impl, pids, restart)
			}
			m := result.Services["matching"]
			m.ReplacementPID = pids["matching"]
			result.Services["matching"] = m
			result.Status = report.Passed
			results = append(results, result)
		})
	}
	if len(results) != 2 || t.Failed() {
		t.Fatal("both deployments must pass")
	}
	md, ok := report.Compare(results[0], results[1])
	t.Log(md)
	if err := os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "comparison.md"), []byte(md), 0600); err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("scenario comparison failed")
	}
}
