package scanner

import (
	"encoding/json"
	"os"
	"testing"
)

func TestExportExecutionStart(t *testing.T) {
	o := executionsScannerWFStartOptions
	data, err := json.Marshal([]any{
		o.ID, executionsScannerWFTypeName, o.TaskQueue, o.CronSchedule,
		int32(o.WorkflowIDReusePolicy), o.WorkflowRunTimeout.Seconds(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("GO_EXECUTION_OPTIONS"), data, 0600); err != nil {
		t.Fatal(err)
	}
}
