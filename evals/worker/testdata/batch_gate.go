package frontend

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"go.temporal.io/api/workflowservice/v1"
)

func batchSignalGate(ctx context.Context, request *workflowservice.SignalWorkflowExecutionRequest) error {
	dir := os.Getenv("BATCH_GATE_DIR")
	if dir == "" || request.GetIdentity() != "checkpoint-eval" || request.GetSignalName() != "check" {
		return nil
	}
	target, err := os.ReadFile(filepath.Join(dir, "target"))
	if err != nil {
		return err
	}
	phase := "first"
	if _, err := os.Stat(filepath.Join(dir, "released")); err == nil {
		phase = "replacement"
	} else if !os.IsNotExist(err) {
		return err
	}
	execution := request.GetWorkflowExecution()
	record := fmt.Sprintf("%s %s %s %s\n", phase, execution.GetWorkflowId(), execution.GetRunId(), request.GetRequestId())
	file, err := os.OpenFile(filepath.Join(dir, "requests"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = file.WriteString(record)
	if closeErr := file.Close(); closeErr != nil {
		return closeErr
	}
	if err != nil {
		return err
	}
	if execution.GetRunId() != string(target) || phase == "replacement" {
		return nil
	}
	if err := os.WriteFile(filepath.Join(dir, "blocked"), nil, 0600); err != nil {
		return err
	}
	<-ctx.Done()
	if err := os.WriteFile(filepath.Join(dir, "aborted"), nil, 0600); err != nil {
		return err
	}
	return ctx.Err()
}

// The public API still constructs the workflow and waits for its result.
func reclaimQueue(name, normal string) string {
	if path := os.Getenv("EVAL_RECLAIM_ROUTE"); path != "" {
		if target, err := os.ReadFile(path); err == nil && name != "" && name == string(target) {
			return "evals-reclaim-" + name
		}
	}
	return normal
}
