package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

// The replacement configuration is supplied by the fixture. It says nothing
// about how the current successor was created. Never probe by issuing a reset.
type resetWarnings struct {
	missingEvidence bool
	replacement     resetSetting
}

func diagnoseReset(ctx context.Context, workflowID, successor, requestID string, replacement resetSetting) (resetWarnings, error) {
	if workflowID == "" || successor == "" || requestID == "" {
		return resetWarnings{}, fmt.Errorf("reset diagnostic requires workflow, successor and request IDs")
	}
	db, err := workflowEvalDB(ctx)
	if err != nil {
		return resetWarnings{}, err
	}
	defer db.Close(ctx)
	tx, err := db.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return resetWarnings{}, err
	}
	defer tx.Rollback(ctx)
	var raw []byte
	var createID string
	err = tx.QueryRow(ctx, `SELECT e.state, c.create_request_id FROM executions e
		JOIN current_executions c USING (shard_id, namespace_id, workflow_id, run_id)
		WHERE e.workflow_id=$1 AND e.run_id=uuid_send($2::text::uuid)`, workflowID, successor).Scan(&raw, &createID)
	if err != nil {
		return resetWarnings{}, fmt.Errorf("read current reset successor: %w", err)
	}
	var state persistence.WorkflowExecutionState
	if err := proto.Unmarshal(raw, &state); err != nil {
		return resetWarnings{}, err
	}
	if state.CreateRequestId != createID {
		return resetWarnings{}, fmt.Errorf("reset successor creation IDs disagree")
	}
	return resetWarnings{
		missingEvidence: createID != requestID || state.RequestIds[requestID].GetEventId() != 1,
		replacement:     replacement,
	}, nil
}
