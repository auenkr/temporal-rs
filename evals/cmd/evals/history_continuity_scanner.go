package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	taskqueue "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Called only inside the disposable backfill guard. The Go worker owns all
// cleanup decisions. The first run already has both staged and live branches.
func (f *continuityFixture) scanUnpublished(ctx context.Context, standby *restoreCluster, run *common.WorkflowExecution) error {
	const ns = "temporal-system"
	req := &wf.StartWorkflowExecutionRequest{
		Namespace:           ns,
		WorkflowId:          f.name + "-scan",
		WorkflowType:        &common.WorkflowType{Name: "temporal-sys-history-scanner-workflow"},
		TaskQueue:           &taskqueue.TaskQueue{Name: "temporal-sys-history-scanner-taskqueue-0"},
		WorkflowTaskTimeout: durationpb.New(10 * time.Second),
		RequestId:           uuid.NewString(),
	}
	start, err := standby.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return fmt.Errorf("start standby scanner: %w", err)
	}
	scan := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: start.RunId}
	var result struct{ SuccessCount, ErrorCount, SkipCount int }
	if err := awaitRestore(ctx, "standby scanner completion", func(call context.Context) error {
		h, err := fullLocalHistory(call, standby.workflow, ns, scan)
		if err != nil {
			return err
		}
		for _, event := range h.Events {
			if a := event.GetActivityTaskCompletedEventAttributes(); a != nil {
				payloads := a.GetResult().GetPayloads()
				if len(payloads) != 1 || json.Unmarshal(payloads[0].Data, &result) != nil {
					return fmt.Errorf("unexpected scanner result")
				}
			}
			if event.GetWorkflowExecutionCompletedEventAttributes() != nil {
				return nil
			}
		}
		return fmt.Errorf("scanner pending events=%d", len(h.Events))
	}); err != nil {
		return err
	}
	id, err := uuid.Parse(run.RunId)
	if err != nil {
		return err
	}
	db := &workerCluster{restoreCluster: standby}
	rows, err := db.sql(ctx, fmt.Sprintf(`WITH k AS (SELECT decode('%x','hex') AS id)
SELECT (SELECT count(*) FROM executions WHERE run_id=id),
 (SELECT count(*) FROM current_executions WHERE run_id=id OR workflow_id='%s'),
 (SELECT count(*) FROM history_tree WHERE tree_id=id),
 (SELECT count(*) FROM history_node WHERE tree_id=id)
FROM k`, id[:], run.WorkflowId))
	if err != nil || rows != "0|0|0|0" || result.SuccessCount < 4 || result.ErrorCount != 0 || result.SkipCount != 0 {
		return fmt.Errorf("scanner result=%+v unpublished rows=%q: %v", result, rows, err)
	}
	fmt.Printf("scanner removed unpublished branch result=%+v rows=%s\n", result, rows)
	return nil
}
