package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/report"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
)

func TestFrontendAcceptance(t *testing.T) {
	if os.Getenv("FRONTEND_ACCEPTANCE") != "1" {
		t.Skip("run through Frontend acceptance on Actions")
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
			store := "frontend_acceptance_" + impl
			t.Setenv("DBNAME", store)
			t.Setenv("VISIBILITY_DBNAME", store+"_visibility")
			env, err := serverEnvironment()
			if err != nil {
				t.Fatal(err)
			}
			services := map[string]string{"frontend": impl, "matching": cluster.Go, "history": cluster.Go, "worker": cluster.Go}
			result := &report.Result{Label: "frontend-" + impl, SchemaVersion: 1, Commit: os.Getenv("GITHUB_SHA"), StartedAt: time.Now(), Services: map[string]report.Service{}, Status: report.Failed}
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
			pids := serviceOwners(t, c, "frontend", 7233, impl, nil, false)
			for name, pid := range pids {
				result.Services[name] = report.Service{Impl: services[name], PID: pid, Executable: os.Getenv(strings.ToUpper(services[name]) + "_SERVER")}
			}
			e, err := scenarios.Setup(ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			t.Setenv("EVALS_SCENARIO", "restart_frontend")
			for phase, target := range []string{impl, impl, cluster.Go, impl} {
				check := func(s scenarios.Scenario, restart bool) {
					t.Helper()
					s.Name = fmt.Sprintf("phase_%d_%s", phase, s.Name)
					r := runScenario(ctx, e, s, 1)
					result.Scenarios = append(result.Scenarios, r)
					if r.Status != report.Passed || len(r.LatenciesMS) != 1 {
						t.Fatalf("%s: %+v", impl, r)
					}
					pids = serviceOwners(t, c, "frontend", 7233, target, pids, restart)
					t.Logf("%s %s passed", target, s.Name)
				}
				if phase > 0 {
					check(scenarios.FrontendHandoff(target), true)
				}
				for _, name := range []string{"workflow_activity", "query", "signal", "official_sdk"} {
					check(byName[name], false)
				}
			}
			pids = persistentFrontendSDK(t, ctx, e, impl, pids)
			m := result.Services["frontend"]
			m.ReplacementPID = pids["frontend"]
			result.Services["frontend"] = m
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
