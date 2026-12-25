package scenarios

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// Only the disposable PostgreSQL service in the build_crash job gets this trigger.
// AFTER ROW means the new version already exists in the writer's uncommitted transaction.
const installRuleBarrier = `
SET lock_timeout='5s';
BEGIN;
CREATE FUNCTION eval_rule_barrier() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(4198, 771);
  RETURN NEW;
END $$;
CREATE TRIGGER eval_rule_pause AFTER UPDATE ON task_queue_user_data
FOR EACH ROW WHEN (NEW.task_queue_name = :'wid' AND NEW.version = OLD.version + 1)
EXECUTE FUNCTION eval_rule_barrier();
COMMIT;`

const removeRuleBarrier = `
SET lock_timeout='10s';
BEGIN;
DROP TRIGGER eval_rule_pause ON task_queue_user_data;
DROP FUNCTION eval_rule_barrier();
COMMIT;`

// The data, version and reverse index must all survive rollback unchanged.
func (r *assignmentRace) snapshot(ctx context.Context) (string, int64, error) {
	row, err := chainSQL(ctx, r.queue, `SELECT version, data_encoding, encode(data,'hex'),
 (SELECT string_agg(build_id,',' ORDER BY build_id) FROM build_id_to_task_queue b
 WHERE b.namespace_id=u.namespace_id AND b.task_queue_name=u.task_queue_name)
 FROM task_queue_user_data u WHERE task_queue_name=:'wid';`)
	if err != nil {
		return "", 0, err
	}
	first, _, ok := strings.Cut(row, "|")
	if !ok || strings.Contains(row, "\n") {
		return "", 0, errors.New("expected exactly one assignment row")
	}
	version, err := strconv.ParseInt(first, 10, 64)
	return row, version, err
}

func (r *assignmentRace) crashUpdate(ctx context.Context, e *Env, next string) (version int64, retErr error) {
	db := os.Getenv("DBNAME")
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("EVALS_SCENARIO") != "build_crash" || (db != "temporal_baseline" && db != "temporal_rust_matching") || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || os.Getenv("SQL_USER") != "temporal" || !strings.HasPrefix(r.queue, "assignment-") {
		return 0, errors.New("build crash requires the isolated Actions PostgreSQL fixture")
	}
	before, version, err := r.snapshot(ctx)
	if err != nil {
		return 0, err
	}
	if _, err = chainSQL(ctx, r.queue, installRuleBarrier); err != nil {
		return 0, fmt.Errorf("install rule barrier: %w", err)
	}
	// Dropping the trigger needs the table lock, so it also waits for the disconnected
	// writer to leave its transaction before we sample the row again.
	remove := func() error {
		cleanup, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, err := chainSQL(cleanup, r.queue, removeRuleBarrier)
		return err
	}
	installed := true
	defer func() {
		if installed {
			retErr = errors.Join(retErr, remove())
		}
	}()
	holder := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", "temporal", "-d", db)
	holder.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	holder.Stderr = os.Stderr
	input, err := holder.StdinPipe()
	if err != nil {
		return 0, err
	}
	if err = holder.Start(); err != nil {
		return 0, err
	}
	release := func() error { _ = input.Close(); return holder.Wait() }
	held := true
	defer func() {
		if held {
			retErr = errors.Join(retErr, release())
		}
	}()
	if _, err = io.WriteString(input, "SELECT pg_advisory_lock(4198,771);\n"); err != nil {
		return 0, err
	}
	wait := func(expected string) error {
		return eventually(ctx, 10*time.Second, func() error {
			locks, err := chainSQL(ctx, r.queue, `SELECT count(*) FILTER (WHERE granted),count(*) FILTER (WHERE NOT granted)
 FROM pg_locks WHERE database=(SELECT oid FROM pg_database WHERE datname=current_database())
 AND locktype='advisory' AND classid=4198 AND objid=771 AND objsubid=2;`)
			if err != nil {
				return err
			}
			return equal("rule barrier holder and waiting writer", locks, expected)
		})
	}
	if err = wait("1|0"); err != nil {
		return 0, err
	}
	writeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := r.write(writeCtx, e, r.committed.ConflictToken, r.loser, false); result <- err }()
	if err = wait("1|1"); err != nil {
		return 0, err
	}
	select {
	case err := <-result:
		return 0, fmt.Errorf("write finished before crash: %v", err)
	default:
	}
	previous := e.Cluster.PIDs()["matching"]
	if err = e.Cluster.CrashService("matching"); err != nil {
		return 0, err
	}
	cancel() // Stop automatic frontend retries before starting a new owner.
	if err = <-result; err == nil {
		return 0, errors.New("blocked update was acknowledged")
	}
	held = false
	if err = release(); err != nil {
		return 0, err
	}
	installed = false
	if err = remove(); err != nil {
		return 0, err
	}
	after, _, err := r.snapshot(ctx)
	if err != nil {
		return 0, err
	}
	if before != after {
		return 0, errors.New("crashed transaction changed user data or build index")
	}
	fmt.Printf("Matching SIGKILL pid=%d after row update, rollback verified version=%d\n", previous, version)
	return version, e.Cluster.StartMatchingReplacement(ctx, next, previous)
}

func (r *assignmentRace) checkRetry(ctx context.Context, e *Env, version int64) error {
	_, got, err := r.snapshot(ctx)
	if err != nil {
		return err
	}
	if got != version+1 {
		return fmt.Errorf("retry changed version %d to %d", version, got)
	}
	// Repeating the same write after its successful retry must now be stale.
	_, err = r.write(ctx, e, r.retryToken, r.loser, false)
	if err := staleAssignment(err, r.retryToken, r.committed.ConflictToken); err != nil {
		return err
	}
	return r.verify(ctx, e, r.loser)
}
