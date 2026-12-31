// Overlaid on the disposable Go Frontend immediately before forwarding to History.
package frontend

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
)

var recoveryCalls atomic.Int64

// Called only by the disposable admission probe, after normal validation.
func recoveryQueue(r *workflowservice.StartBatchOperationRequest, shared string) string {
	dir := os.Getenv("RECOVERY_DIR")
	if dir == "" || r.Namespace != "evals-recovery" || r.GetCancellationOperation() == nil ||
		r.VisibilityQuery != "" || len(r.TargetExecutions) != 1 || r.TargetExecutions[0].GetRunId() == "" {
		return shared
	}
	if data, err := os.ReadFile(filepath.Join(dir, "admit")); err == nil && string(data) == "version-1" {
		return "eval-version"
	}
	return shared
}

// Model a trusted adapter before normal public link validation. A deterministic
// request ID identifies a protocol operation, not an authenticated principal.
func recoveryLink(r *workflowservice.RequestCancelWorkflowExecutionRequest) error {
	dir := os.Getenv("RECOVERY_DIR")
	if dir == "" || r.Namespace != os.Getenv("TEMPORAL_WORKER_BATCH_NAMESPACE") {
		return nil
	}
	run, err := os.ReadFile(filepath.Join(dir, "manifest-run"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(r.Links) != 0 {
		return serviceerror.NewInvalidArgument("reserved eval link")
	}
	x := r.WorkflowExecution
	if r.RequestId == uuid.NewSHA1(uuid.Nil, []byte("job:cancel:"+x.WorkflowId+":"+x.RunId)).String() {
		r.Links = []*commonpb.Link{{Variant: &commonpb.Link_WorkflowEvent_{WorkflowEvent: &commonpb.Link_WorkflowEvent{
			Namespace: r.Namespace, WorkflowId: "ledger", RunId: string(run),
		}}}}
	}
	return nil
}

func recoveryGate(ctx context.Context, r *workflowservice.RequestCancelWorkflowExecutionRequest) error {
	dir := os.Getenv("RECOVERY_DIR")
	if dir == "" || r.Namespace != os.Getenv("TEMPORAL_WORKER_BATCH_NAMESPACE") || r.Identity != "batch-canceler" || r.WorkflowExecution.GetWorkflowId() == "control" {
		return nil
	}
	if r.RequestId == "independent" {
		return nil
	}
	pair := r.WorkflowExecution.GetWorkflowId() + "/" + r.WorkflowExecution.GetRunId()
	n := recoveryCalls.Add(1)
	if _, err := os.Stat(filepath.Join(dir, "replaced")); err == nil {
		return os.WriteFile(filepath.Join(dir, fmt.Sprintf("retry-%d", n)), []byte(pair+"/"+r.RequestId), 0600)
	}
	if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("id-%d", n)), []byte(r.RequestId), 0600); err != nil {
		return err
	}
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
