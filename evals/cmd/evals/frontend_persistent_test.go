package main

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
)

func persistentFrontendSDK(t *testing.T, parent context.Context, e *scenarios.Env, impl string, prior map[string]int) map[string]int {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 3*time.Minute)
	dir := t.TempDir()
	id := "persistent-" + uuid.NewString()
	cmd := exec.CommandContext(ctx, os.Getenv("RUST_SDK_CLIENT"), "http://"+cluster.FrontendAddress, e.Namespace, id)
	cmd.Env = append(os.Environ(), "SDK_OUTAGE_DIR="+dir)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	done := make(chan struct{})
	var exit error
	go func() {
		exit = cmd.Wait()
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()
	wait := func(name string) {
		t.Helper()
		for {
			if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
				return
			} else if !os.IsNotExist(err) {
				t.Fatal(err)
			}
			select {
			case <-done:
				t.Fatalf("SDK exited before %s: %v", name, exit)
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	for _, phase := range []string{"term", "kill"} {
		wait(phase + ".ready")
		stop := e.Cluster.StopService
		if phase == "kill" {
			stop = e.Cluster.CrashService
		}
		if err := stop("frontend"); err != nil {
			t.Fatal(err)
		}
		if conn, err := net.DialTimeout("tcp", cluster.FrontendAddress, time.Second); err == nil {
			conn.Close()
			t.Fatal("Frontend listener survived outage")
		}
		if err := os.WriteFile(filepath.Join(dir, phase+".down"), nil, 0600); err != nil {
			t.Fatal(err)
		}
		wait(phase + ".pending")
		t.Logf("%s %s SDK pid=%d signal pending while Frontend offline", impl, phase, cmd.Process.Pid)
		if err := e.Cluster.StartService(ctx, "frontend"); err != nil {
			t.Fatal(err)
		}
		prior = serviceOwners(t, e.Cluster, "frontend", 7233, impl, prior, true)
	}
	<-done
	if exit != nil {
		t.Fatal(exit)
	}
	run, err := os.ReadFile(filepath.Join(dir, "run"))
	if err != nil || len(run) == 0 {
		t.Fatalf("missing run ID: %v", err)
	}
	history := e.Client.GetWorkflowHistory(ctx, id, string(run), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	counts := map[enumspb.EventType]int{}
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			t.Fatal(err)
		}
		counts[event.EventType]++
	}
	for kind, want := range map[enumspb.EventType]int{
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED:   1,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED:  4,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED: 1,
	} {
		if counts[kind] != want {
			t.Fatalf("run %s %v got %d want %d", run, kind, counts[kind], want)
		}
	}
	t.Logf("%s SDK pid=%d run=%s one start, four signals, one completion", impl, cmd.Process.Pid, run)
	return prior
}
