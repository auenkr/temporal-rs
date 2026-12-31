// Overlaid on the disposable Go Frontend immediately before forwarding to History.
package frontend

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
)

var recoveryCalls atomic.Int64

func recoveryGate(ctx context.Context, r *workflowservice.RequestCancelWorkflowExecutionRequest) error {
	dir := os.Getenv("RECOVERY_DIR")
	if dir == "" || r.Namespace != os.Getenv("TEMPORAL_WORKER_BATCH_NAMESPACE") || r.Identity != "batch-canceler" || r.WorkflowExecution.GetWorkflowId() == "control" {
		return nil
	}
	n := recoveryCalls.Add(1)
	if _, err := os.Stat(filepath.Join(dir, "replaced")); err == nil {
		return nil
	}
	pair := r.WorkflowExecution.GetWorkflowId() + "/" + r.WorkflowExecution.GetRunId()
	if err := os.WriteFile(filepath.Join(dir, fmt.Sprint(n)), []byte(pair), 0600); err != nil {
		return err
	}
	if n <= 3 {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Minute):
		return serviceerror.NewUnavailable("recovery gate expired")
	}
}
