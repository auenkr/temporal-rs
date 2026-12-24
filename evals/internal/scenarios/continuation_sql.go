package scenarios

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// In a fresh Actions database record transaction identity, without changing
// workflow rows. A successful SDK result alone cannot prove atomicity.
func chainSQL(ctx context.Context, id, sql string) (string, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1",
		"-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"),
		"-d", os.Getenv("DBNAME"), "-v", "wid="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(sql)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("continuation SQL: %w (%s)", err, out)
	}
	return strings.TrimSpace(string(out)), nil
}

const observeChain = `
CREATE TABLE IF NOT EXISTS eval_chain_writes (
  xid xid8, source text, operation text, wid text, previous bytea, run bytea
);
CREATE OR REPLACE FUNCTION eval_record_chain() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO eval_chain_writes VALUES
    (pg_current_xact_id(), TG_TABLE_NAME, TG_OP, NEW.workflow_id, OLD.run_id, NEW.run_id);
  RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER eval_chain_runs AFTER INSERT OR UPDATE ON executions
  FOR EACH ROW EXECUTE FUNCTION eval_record_chain();
CREATE OR REPLACE TRIGGER eval_chain_pointer AFTER UPDATE ON current_executions
  FOR EACH ROW WHEN (OLD.run_id IS DISTINCT FROM NEW.run_id)
  EXECUTE FUNCTION eval_record_chain();
`

func checkChain(ctx context.Context, id, first, last string) error {
	rows, err := chainSQL(ctx, id, `
WITH switches AS (
  SELECT * FROM eval_chain_writes WHERE wid=:'wid' AND source='current_executions'
), verified AS (
  SELECT s.* FROM switches s
  JOIN eval_chain_writes p ON p.xid=s.xid AND p.wid=s.wid AND p.source='executions'
    AND p.operation='UPDATE' AND p.run=s.previous
  JOIN eval_chain_writes n ON n.xid=s.xid AND n.wid=s.wid AND n.source='executions'
    AND n.operation='INSERT' AND n.run=s.run
)
SELECT encode(a.previous,'hex')::uuid, encode(b.run,'hex')::uuid,
       (SELECT count(*) FROM switches), (SELECT count(*) FROM verified),
       (SELECT count(*) FROM executions WHERE workflow_id=:'wid')
FROM verified a JOIN verified b ON a.run=b.previous AND a.xid<>b.xid
JOIN current_executions c ON c.workflow_id=a.wid AND c.run_id=b.run;`)
	if err != nil {
		return err
	}
	if rows != first+"|"+last+"|2|2|3" {
		return fmt.Errorf("expected two atomic switches from %s to %s over three runs, got %q", first, last, rows)
	}
	fmt.Printf("verified two atomic SQL switches over three runs for %s\n", id)
	return nil
}
