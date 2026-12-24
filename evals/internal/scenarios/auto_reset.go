package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	namespacepb "go.temporal.io/api/namespace/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// AutoReset exercises a persisted transfer without issuing ResetWorkflowExecution.
// A unique checksum keeps repeated runs independent within a namespace.
func AutoReset(frontend, history string) Scenario {
	return Scenario{Name: "auto_reset", Once: true, Run: func(ctx context.Context, env *Env) error {
		service := env.Client.WorkflowService()
		ns, err := service.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		queue := "auto-reset-" + uuid.NewString()
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "reset")
		if err != nil {
			return err
		}
		w := resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue}
		first := run.GetRunID()
		task, err := w.poll(ctx, first)
		if err != nil {
			return err
		}
		checksum := uuid.NewString()
		_, err = service.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace, Identity: "reset", TaskToken: task.GetTaskToken(), BinaryChecksum: checksum,
		})
		if err != nil {
			return fmt.Errorf("record reset point: %w", err)
		}
		if err := w.signal(ctx, first, "a"); err != nil {
			return err
		}
		if err := w.completeTask(ctx, first, false); err != nil {
			return err
		}

		// UpdateNamespace is owned by Go. Restore the original frontend before
		// triggering the transfer and reload the registry on the History host.
		if frontend != cluster.Go {
			if err := env.Cluster.SwapNamespaceFrontend(ctx, cluster.Go); err != nil {
				return err
			}
		}
		const reason = "auto-reset rejected checksum"
		_, err = service.UpdateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{
			Namespace: env.Namespace,
			Config: &namespacepb.NamespaceConfig{BadBinaries: &namespacepb.BadBinaries{
				Binaries: map[string]*namespacepb.BadBinaryInfo{checksum: {Reason: reason, Operator: "evals"}},
			}},
		}, grpc.WaitForReady(true))
		if err != nil {
			return fmt.Errorf("mark bad binary: %w", err)
		}
		if frontend != cluster.Go {
			if err := env.Cluster.SwapNamespaceFrontend(ctx, frontend); err != nil {
				return err
			}
		}
		if err := env.Cluster.SwapHistory(ctx, history); err != nil {
			return err
		}
		if err := w.signal(ctx, first, "b"); err != nil {
			return fmt.Errorf("trigger auto-reset: %w", err)
		}
		var next string
		err = eventually(ctx, 30*time.Second, func() error {
			before, err := env.Client.DescribeWorkflowExecution(ctx, w.id, first)
			if err != nil {
				return err
			}
			next = before.GetWorkflowExtendedInfo().GetResetRunId()
			if next == "" || next == first {
				return fmt.Errorf("no replacement for %s", first)
			}
			return nil
		})
		if err != nil {
			return err
		}
		if err := w.wantTerminated(ctx, first); err != nil {
			return err
		}
		if err := w.wantHistory(ctx, next, first, resetPrefix); err != nil {
			return err
		}
		events, err := w.history(ctx, next)
		if err != nil {
			return err
		}
		if err := equal("reset reason", events[3].GetWorkflowTaskFailedEventAttributes().GetFailure().GetMessage(), reason); err != nil {
			return err
		}
		if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		if err := w.wantState(ctx, first, next); err != nil {
			return err
		}
		if err := w.completeTask(ctx, next, true); err != nil {
			return err
		}
		return env.Cluster.SwapHistory(ctx, history)
	}}
}
