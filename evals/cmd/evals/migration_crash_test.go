//go:build migrationpoll

package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/common/primitives"
)

// Only the pinned Go activity poller runs here. Its workflow driver and
// loopback status server stay alive in TestMigrationPoll across SIGKILL.
func TestMigrationCrashPoller(t *testing.T) {
	ns := os.Getenv("MIGRATION_CRASH_NAMESPACE")
	if ns == "" {
		t.Skip("only launched from TestMigrationPoll")
	}
	// Cross-language retries must poll the Rust fixture's namespace too.
	id := strings.TrimSuffix(strings.TrimPrefix(ns, "evals-migration-"), "-control")
	parsed, err := uuid.Parse(id)
	if os.Getenv("GITHUB_ACTIONS") != "true" || err != nil || parsed.String() != id || (ns != "evals-migration-"+id && ns != "evals-migration-"+id+"-control") {
		t.Fatal("isolated migration namespace required")
	}
	port, err := strconv.ParseUint(os.Getenv("MIGRATION_CRASH_PORT"), 10, 16)
	if err != nil || port == 0 {
		t.Fatal("invalid fixture port")
	}
	cli, err := client.DialContext(t.Context(), client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	w := worker.New(cli, primitives.MigrationShardedActivityTQ, worker.Options{Identity: fmt.Sprintf("go-crash-%d", os.Getpid()), DisableWorkflowWorker: true})
	registerShardedWait(w, cli, dialLagReader(t, fmt.Sprintf("127.0.0.1:%d", port)))
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	<-t.Context().Done()
}

func crashPoller(t *testing.T, ctx context.Context, ns, port string) (string, func()) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestMigrationCrashPoller$", "-test.timeout=2m", "-test.v")
	cmd.Env = []string{"GITHUB_ACTIONS=true", "MIGRATION_CRASH_NAMESPACE=" + ns, "MIGRATION_CRASH_PORT=" + port}
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	return fmt.Sprintf("go-crash-%d", cmd.Process.Pid), func() {
		if err := cmd.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		if err := cmd.Wait(); err == nil || cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Fatalf("unexpected poller exit %v", err)
		}
	}
}

// Do not admit a replacement until History has made a heartbeat-timeout
// retry visible. A graceful cancellation failure cannot satisfy this guard.
func waitCrashRetry(t *testing.T, ctx context.Context, p targetProbe, run client.WorkflowRun) {
	t.Helper()
	for {
		d, err := p.cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		if err != nil {
			t.Fatal(err)
		}
		pending := d.GetPendingActivities()
		if d.GetWorkflowExecutionInfo().GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING || len(pending) != 1 || pending[0].GetActivityType().GetName() != shardedWait {
			t.Fatalf("expected one pending sharded wait: %v", d)
		}
		a := pending[0]
		if a.GetAttempt() == 2 {
			if a.GetState() != enums.PENDING_ACTIVITY_STATE_SCHEDULED || a.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType() != enums.TIMEOUT_TYPE_HEARTBEAT {
				t.Fatalf("wrong retry after crash: %v", a)
			}
			t.Logf("pending crash retry owner=%s run=%s attempt=2 cause=heartbeat", p.owner, run.GetRunID())
			return
		}
		if a.GetAttempt() != 1 || a.GetLastWorkerIdentity() != p.owner {
			t.Fatalf("unexpected pending activity: %v", a)
		}
		time.Sleep(150 * time.Millisecond)
	}
}
