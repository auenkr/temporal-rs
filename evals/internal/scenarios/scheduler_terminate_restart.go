package scenarios

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"time"

	schedulespb "go.temporal.io/server/api/schedule/v1"
	"google.golang.org/protobuf/proto"
)

func SchedulerTimerTerminateRestart(original string) Scenario {
	return schedulerScenario(original, "scheduler_timer_terminate_restart")
}

func crashPendingTermination(ctx context.Context, env *Env, ns, id, run string) (result error) {
	db := os.Getenv("DBNAME")
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("EVALS_SCENARIO") != "scheduler_timer_terminate_restart" ||
		(db != "temporal_baseline" && db != "temporal_rust_history") || os.Getenv("SQL_HOST") != "127.0.0.1" ||
		os.Getenv("SQL_PORT") != "5432" || os.Getenv("SQL_USER") != "temporal" {
		return errors.New("termination crash requires disposable Actions PostgreSQL")
	}
	holder := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", "temporal", "-d", db, "-v", "ns="+ns, "-v", "run="+run)
	holder.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	holder.Stderr = os.Stderr
	input, err := holder.StdinPipe()
	if err != nil {
		return err
	}
	output, err := holder.StdoutPipe()
	if err != nil {
		return err
	}
	if err := holder.Start(); err != nil {
		return err
	}
	defer func() {
		result = errors.Join(result, input.Close(), holder.Wait())
	}()
	if _, err := fmt.Fprintln(input, `BEGIN; SET LOCAL lock_timeout='3s';
SELECT workflow_id FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND run_id=uuid_send(:'run'::uuid) FOR UPDATE;
\echo ready`); err != nil {
		return err
	}
	rows := bufio.NewScanner(output)
	if !rows.Scan() || rows.Text() == "ready" {
		return fmt.Errorf("missing termination leader %s: %v", run, rows.Err())
	}
	workflow := rows.Text()
	if !rows.Scan() || rows.Text() != "ready" {
		return fmt.Errorf("expected one locked leader: %v", rows.Err())
	}
	var waiter *schedulespb.BufferedStart
	pending := func() error {
		_, inv, _, err := schedulerCallbackRows(ctx, ns, id)
		if err != nil {
			return err
		}
		if len(inv.TerminateWorkflows) != 1 || len(inv.CancelWorkflows) != 0 || len(inv.BufferedStarts) != 2 ||
			inv.TerminateWorkflows[0].WorkflowId != workflow || inv.TerminateWorkflows[0].RunId != run ||
			inv.BufferedStarts[0].RunId != run || inv.BufferedStarts[0].Completed != nil {
			return fmt.Errorf("expected pending termination: %v", inv)
		}
		next := inv.BufferedStarts[1]
		if next.Attempt != -1 || next.RunId != "" || next.StartTime != nil || next.Completed != nil || next.HasCallback ||
			(waiter != nil && !proto.Equal(waiter, next)) {
			return fmt.Errorf("unexpected deferred replacement: %v", next)
		}
		waiter = next
		_, root, err := schedulerRoot(ctx, ns, id, true)
		if err != nil {
			return err
		}
		if root.GetSchedule().GetState().GetRemainingActions() != 1 || root.GetInfo().GetActionCount() != 1 {
			return fmt.Errorf("replacement charged before termination: %v", root)
		}
		if err := schedulerTargetCount(ctx, ns, id, 1); err != nil {
			return err
		}
		return pendingSchedulerTask(ctx, ns, id, true)
	}
	if err := eventually(ctx, 8*time.Second, pending); err != nil {
		return err
	}
	pid, err := env.Cluster.CrashCanaryService("history")
	if err != nil {
		return err
	}
	fmt.Printf("scheduler pending termination pid=%d leader=%s replacement=%s remaining=1\n", pid, run, waiter.RequestId)
	return pending()
}
