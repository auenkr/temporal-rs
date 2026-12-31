package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	common "go.temporal.io/api/common/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
)

// A retryable database error delays real visibility tasks. The sequence
// survives transaction rollback and proves a write hit the gate. Only the
// service can populate the index, including after the gate is released.
const resetIndexGate = `
CREATE SEQUENCE eval_reset_attempt;
CREATE TABLE eval_reset_gate (workflow text PRIMARY KEY, base text, held text);
CREATE FUNCTION eval_reset_delay() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF EXISTS (SELECT 1 FROM eval_reset_gate WHERE workflow=NEW.workflow_id
      AND base<>trim(NEW.run_id) AND (held IS NULL OR held=trim(NEW.run_id))) THEN
    PERFORM nextval('eval_reset_attempt');
    RAISE EXCEPTION 'isolated reset visibility delay' USING ERRCODE='40001';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER eval_reset_delay BEFORE INSERT OR UPDATE ON executions_visibility
  FOR EACH ROW EXECUTE FUNCTION eval_reset_delay();`

func resetIndexDelay(ctx context.Context, ns, owner string, clients []wf.WorkflowServiceClient) (err error) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != "temporal_business_ids" ||
		os.Getenv("VISIBILITY_DBNAME") != "temporal_visibility_business_ids" || ns != "reset-export" {
		return fmt.Errorf("reset indexing delay requires disposable Actions databases")
	}
	cfg, err := pgx.ParseConfig("host=127.0.0.1 port=5432 dbname=temporal_visibility_business_ids sslmode=disable")
	if err != nil {
		return err
	}
	cfg.User, cfg.Password = os.Getenv("SQL_USER"), os.Getenv("SQL_PASSWORD")
	db, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	if _, err := db.Exec(ctx, resetIndexGate); err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, drop := db.Exec(cleanup, `DROP TRIGGER eval_reset_delay ON executions_visibility;
			DROP FUNCTION eval_reset_delay(); DROP TABLE eval_reset_gate; DROP SEQUENCE eval_reset_attempt`)
		err = errors.Join(err, drop)
	}()
	start := smokeStartRequest(ns)
	base, _, err := runningResetBase(ctx, &restoreCluster{workflow: clients[0]}, start)
	if err != nil {
		return err
	}
	if _, err := db.Exec(ctx, `INSERT INTO eval_reset_gate(workflow,base) VALUES ($1,$2)`, base.WorkflowId, base.RunId); err != nil {
		return err
	}
	// Deliberate ID collision in setup only. B and C separate two A forks
	// so neither A is current. No recovery decision issues a reset.
	a := uuid.NewString()
	original := &wf.ResetWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: base, WorkflowTaskFinishEventId: 4, RequestId: a, Reason: "reset index delay"}
	runs := []string{base.RunId}
	ids := []string{a, uuid.NewString(), a, uuid.NewString()}
	for i, id := range ids {
		req := proto.CloneOf(original)
		req.RequestId = id
		resp, err := clients[i%2].ResetWorkflowExecution(ctx, req)
		if err != nil || uuid.Validate(resp.GetRunId()) != nil || slices.Contains(runs, resp.GetRunId()) {
			return fmt.Errorf("reset fixture step %d: %v", i, err)
		}
		runs = append(runs, resp.RunId)
		if i == 0 {
			if _, err := db.Exec(ctx, `UPDATE eval_reset_gate SET held=$1 WHERE workflow=$2`, resp.RunId, base.WorkflowId); err != nil {
				return err
			}
		}
	}
	snapshots := map[string]*history.History{}
	verify := func(client wf.WorkflowServiceClient) error {
		for i, run := range runs {
			h, err := fullLocalHistory(ctx, client, ns, &common.WorkflowExecution{WorkflowId: base.WorkflowId, RunId: run})
			if err != nil || len(h.GetEvents()) == 0 || (snapshots[run] != nil && !proto.Equal(snapshots[run], h)) {
				return fmt.Errorf("history changed at %d: %v", i, err)
			}
			last := h.Events[len(h.Events)-1]
			if (i < 4 && last.GetWorkflowExecutionTerminatedEventAttributes() == nil) || (i == 4 && last.GetWorkflowTaskScheduledEventAttributes() == nil) {
				return fmt.Errorf("unexpected terminal state at %d", i)
			}
			snapshots[run] = h
		}
		w, err := diagnoseReset(ctx, base.WorkflowId, runs[4], ids[3], resetEnabled)
		if err != nil || w.missingEvidence {
			return fmt.Errorf("intervening run changed: %v", err)
		}
		return nil
	}
	if err := verify(clients[0]); err != nil {
		return err
	}
	for _, delayed := range []bool{true, false} {
		want, assessment := 4, "observed-only"
		if !delayed {
			if _, err := db.Exec(ctx, `DELETE FROM eval_reset_gate WHERE workflow=$1`, base.WorkflowId); err != nil {
				return err
			}
			want, assessment = 5, "ambiguous"
		}
		if err := awaitRestore(ctx, "reset visibility phase ready", func(ctx context.Context) error {
			var hit bool
			var indexed []string
			err := db.QueryRow(ctx, `SELECT (SELECT is_called FROM eval_reset_attempt), array_agg(trim(run_id))
				FROM executions_visibility WHERE workflow_id=$1`, base.WorkflowId).Scan(&hit, &indexed)
			if err != nil || !hit || len(indexed) != want || slices.Contains(indexed, runs[1]) == delayed {
				return fmt.Errorf("delayed=%t hit=%t indexed=%v: %v", delayed, hit, indexed, err)
			}
			return nil
		}); err != nil {
			return err
		}
		for i, client := range clients {
			e, err := resetPublicEvidence(ctx, client, original)
			if err != nil || e.runs != want || e.assessment() != assessment || !slices.Contains(e.matches, runs[3]) ||
				(delayed && e.candidate() != runs[3]) || (!delayed && (len(e.matches) != 2 || !slices.Contains(e.matches, runs[1]) || e.candidate() != "")) {
				return fmt.Errorf("delayed=%t unexpected evidence %+v: %v", delayed, e, err)
			}
			if err := verify(client); err != nil {
				return err
			}
			fmt.Printf("Reset index owner=%s frontend=%d delayed=%t runs=%d matches=%d evidence=%s replay=false\n", owner, i, delayed, e.runs, len(e.matches), e.assessment())
		}
	}
	return nil
}
