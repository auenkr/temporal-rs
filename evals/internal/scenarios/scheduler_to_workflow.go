package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/converter"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func SchedulerToWorkflowCross(owner string) Scenario {
	return schedulerScenario(owner, "scheduler_to_workflow_cross")
}

func SchedulerToWorkflow(owner string) Scenario {
	return schedulerScenario(owner, "scheduler_to_workflow")
}

func legacyOwner(ctx context.Context, ns, id string) (string, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"), "PGOPTIONS=-c default_transaction_read_only=on")
	cmd.Stdin = strings.NewReader(`SELECT encode(e.run_id,'hex'),p.run_id=e.run_id,p.status FROM executions e LEFT JOIN current_executions p USING(shard_id,namespace_id,workflow_id) WHERE e.namespace_id=uuid_send(:'ns'::uuid) AND e.workflow_id=:'wid';`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("legacy query %w %s", err, out)
	}
	if len(out) == 0 {
		return "", nil
	}
	fields := strings.Split(strings.TrimSpace(string(out)), "|")
	if len(fields) != 3 || fields[1] != "t" || fields[2] != "1" {
		return "", fmt.Errorf("expected one running current legacy workflow: %s", out)
	}
	return fields[0], nil
}

func checkToWorkflow(ctx context.Context, env *Env, owner string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, seed, crash *schedulerpb.CreateFromMigrationStateRequest) error {
	ns, id := seed.NamespaceId, seed.State.SchedulerState.ScheduleId
	seed.State.SchedulerState.ConflictToken = 37
	wid := "temporal-sys-scheduler:" + id
	req := &schedulerpb.MigrateToWorkflowRequest{NamespaceId: ns, ScheduleId: id}
	var old, legacy string
	var closed *schedulerpb.SchedulerState
	for phase := range 2 {
		err := run(owner, func(c schedulerpb.SchedulerServiceClient) error {
			if phase == 0 {
				if _, err := c.CreateFromMigrationState(ctx, seed); err != nil {
					return err
				}
				before, root, err := migrationRows(ctx, ns, id)
				if err != nil || before == "" || root.GetClosed() || !root.GetSchedule().GetState().GetPaused() {
					return fmt.Errorf("initial state %v %v", root, err)
				}
				old = before
				if rid, err := legacyOwner(ctx, ns, wid); err != nil || rid != "" {
					return fmt.Errorf("unexpected initial owner %s %v", rid, err)
				}
				start := func() error { _, err := c.MigrateToWorkflow(ctx, req); return err }
				pair := schedulerRace(start, start)
				fmt.Printf("reverse source=%s requests=%v\n", old, pair)
				if pair[0] != nil && pair[1] != nil {
					return fmt.Errorf("both migrations failed %v", pair)
				}
				for _, e := range pair {
					if e != nil && (status.Code(e) != codes.FailedPrecondition || status.Convert(e).Message() != "schedule closed") {
						return e
					}
				}
				if err := eventually(ctx, 30*time.Second, func() error {
					rid, s, err := migrationRows(ctx, ns, id)
					if err != nil || rid != old || !s.GetClosed() || s.GetWorkflowMigration() != nil {
						return fmt.Errorf("waiting for source close %v %v", s, err)
					}
					closed = s
					return nil
				}); err != nil {
					return err
				}
				legacy, err = legacyOwner(ctx, ns, wid)
				if err != nil || legacy == "" {
					return fmt.Errorf("missing owner %s %v", legacy, err)
				}
				event, err := env.Client.GetWorkflowHistory(ctx, wid, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
				if err != nil {
					return err
				}
				var args schedulespb.StartScheduleArgs
				if err := converter.GetDefaultDataConverter().FromPayloads(event.GetWorkflowExecutionStartedEventAttributes().GetInput(), &args); err != nil {
					return err
				}
				if args.GetState().GetScheduleId() != id || args.State.NamespaceId != ns || args.State.ConflictToken != 37 || !args.GetSchedule().GetState().GetPaused() || args.Schedule.State.Notes != "keep original" || args.State.LastProcessedTime == nil || args.GetInfo().GetActionCount() != 0 {
					return fmt.Errorf("wrong restored input %v", &args)
				}
			}
			_, err := c.MigrateToWorkflow(ctx, req)
			fmt.Printf("reverse phase=%d old=%s legacy=%s replay=%v\n", phase, old, legacy, err)
			if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "schedule closed" {
				return fmt.Errorf("unexpected replay %v", err)
			}
			rid, root, err := migrationRows(ctx, ns, id)
			if err != nil || rid != old || !proto.Equal(root, closed) {
				return fmt.Errorf("source changed %v %v", root, err)
			}
			if current, err := legacyOwner(ctx, ns, wid); err != nil || current != legacy {
				return fmt.Errorf("legacy changed %s %v", current, err)
			}
			if phase == 1 {
				if err := crashReverse(ctx, env, c, crash, ""); err != nil {
					return err
				}
			}
			return schedulerTargetCount(ctx, ns, id, 0)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// Stop only the closing transaction. The legacy workflow must already be visible
// to another connection, while the source still owns a durable pending transfer.
func crashReverse(ctx context.Context, env *Env, c schedulerpb.SchedulerServiceClient, seed *schedulerpb.CreateFromMigrationStateRequest, takeover string) error {
	return crashReverseAtClose(ctx, env, c, seed, takeover, nil)
}

func crashReverseAtClose(ctx context.Context, env *Env, c schedulerpb.SchedulerServiceClient, seed *schedulerpb.CreateFromMigrationStateRequest, takeover string, activeCheck func(string) error) (result error) {
	db := os.Getenv("DBNAME")
	scenario := os.Getenv("EVALS_SCENARIO")
	allowed := scenario == "scheduler_to_workflow" || scenario == "scheduler_to_workflow_cross"
	if activeCheck != nil {
		allowed = scenario == "scheduler_to_workflow_active"
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || !allowed || (db != "temporal_baseline" && db != "temporal_rust_history") || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || os.Getenv("SQL_USER") != "temporal" {
		return errors.New("reverse crash requires disposable Actions PostgreSQL")
	}
	ns, id := seed.NamespaceId, seed.State.SchedulerState.ScheduleId
	wid := "temporal-sys-scheduler:" + id
	if activeCheck == nil {
		if _, err := c.CreateFromMigrationState(ctx, seed); err != nil {
			return err
		}
	}
	old, initial, err := migrationRows(ctx, ns, id)
	if err != nil || old == "" || initial.GetClosed() || initial.GetWorkflowMigration() != nil || initial.GetSchedule().GetState().GetPaused() != (activeCheck == nil) {
		return fmt.Errorf("invalid crash source %v %v", initial, err)
	}
	if _, err := chainSQL(ctx, id, `SET lock_timeout='5s'; BEGIN;
CREATE FUNCTION eval_reverse_pause() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN PERFORM pg_advisory_xact_lock(4198,772); RETURN NEW; END $$;
CREATE TRIGGER eval_reverse_close AFTER UPDATE ON current_chasm_executions
FOR EACH ROW WHEN (NEW.business_id=:'wid' AND OLD.status<>NEW.status)
EXECUTE FUNCTION eval_reverse_pause(); COMMIT;`); err != nil {
		return err
	}
	remove := func() error {
		_, err := chainSQL(ctx, id, `SET lock_timeout='5s'; DROP TRIGGER eval_reverse_close ON current_chasm_executions; DROP FUNCTION eval_reverse_pause();`)
		return err
	}
	defer func() {
		if remove != nil {
			result = errors.Join(result, remove())
		}
	}()
	holder := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", "temporal", "-d", db)
	holder.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	holder.Stderr = os.Stderr
	input, err := holder.StdinPipe()
	if err != nil {
		return err
	}
	if err = holder.Start(); err != nil {
		return err
	}
	release := func() error { _ = input.Close(); return holder.Wait() }
	defer func() {
		if release != nil {
			result = errors.Join(result, release())
		}
	}()
	if _, err := fmt.Fprintln(input, "SELECT pg_advisory_lock(4198,772);"); err != nil {
		return err
	}
	wait := func(expected string) error {
		return eventually(ctx, 10*time.Second, func() error {
			locks, err := chainSQL(ctx, id, `SELECT count(*) FILTER (WHERE granted),count(*) FILTER (WHERE NOT granted)
 FROM pg_locks WHERE database=(SELECT oid FROM pg_database WHERE datname=current_database())
 AND locktype='advisory' AND classid=4198 AND objid=772 AND objsubid=2;`)
			if err != nil {
				return err
			}
			return equal("reverse close barrier", locks, expected)
		})
	}
	if err = wait("1|0"); err != nil {
		return err
	}
	req := &schedulerpb.MigrateToWorkflowRequest{NamespaceId: ns, ScheduleId: id}
	if _, err = c.MigrateToWorkflow(ctx, req); err != nil {
		return err
	}
	if err = wait("1|1"); err != nil {
		return err
	}
	rid, pending, err := migrationRows(ctx, ns, id)
	saved := pending.GetWorkflowMigration()
	if err != nil || rid != old || pending.GetClosed() || saved == nil || saved.GetPreMigrationPaused() != initial.GetSchedule().GetState().GetPaused() || saved.GetPreMigrationNotes() != "keep original" || !pending.GetSchedule().GetState().GetPaused() {
		return fmt.Errorf("missing pending transfer %v %v", pending, err)
	}
	legacy, err := legacyOwner(ctx, ns, wid)
	if err != nil || legacy == "" {
		return fmt.Errorf("missing committed legacy %s %v", legacy, err)
	}
	if activeCheck != nil {
		if err := activeCheck(legacy); err != nil {
			return fmt.Errorf("before crash: %w", err)
		}
	}
	pid := env.Cluster.PIDs()["history"]
	fmt.Printf("reverse crash pending=%s legacy=%s pid=%d\n", old, legacy, pid)
	if err = env.Cluster.CrashService("history"); err != nil {
		return err
	}
	err = release()
	release = nil
	if err != nil {
		return err
	}
	err = remove()
	remove = nil
	if err != nil {
		return err
	}
	if rid, s, err := migrationRows(ctx, ns, id); err != nil || rid != old || !proto.Equal(s, pending) {
		return fmt.Errorf("pending transfer changed on crash %v %v", s, err)
	}
	if takeover == "" {
		err = env.Cluster.StartService(ctx, "history")
	} else {
		err = env.Cluster.RecoverHistory(ctx, takeover)
	}
	if err != nil {
		return err
	}
	next := env.Cluster.PIDs()["history"]
	if next == 0 || next == pid {
		return errors.New("History did not restart")
	}
	var closed *schedulerpb.SchedulerState
	if err = eventually(ctx, 30*time.Second, func() error {
		rid, s, err := migrationRows(ctx, ns, id)
		if err != nil || rid != old || !s.GetClosed() || s.GetWorkflowMigration() != nil || !s.GetSchedule().GetState().GetPaused() {
			return fmt.Errorf("pending after restart %v %v", s, err)
		}
		closed = s
		return nil
	}); err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	_, err = schedulerpb.NewSchedulerServiceClient(conn).MigrateToWorkflow(ctx, req)
	fmt.Printf("reverse recovered source=%s legacy=%s pid=%d replay=%v\n", old, legacy, next, err)
	if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "schedule closed" {
		return fmt.Errorf("unexpected recovered replay %v", err)
	}
	if rid, s, err := migrationRows(ctx, ns, id); err != nil || rid != old || !proto.Equal(s, closed) {
		return fmt.Errorf("replay changed recovered source %v %v", s, err)
	}
	if current, err := legacyOwner(ctx, ns, wid); err != nil || current != legacy {
		return fmt.Errorf("changed legacy after crash %s %v", current, err)
	}
	if activeCheck != nil {
		if err := activeCheck(legacy); err != nil {
			return fmt.Errorf("after recovered replay: %w", err)
		}
	}
	return schedulerTargetCount(ctx, ns, id, 0)
}
