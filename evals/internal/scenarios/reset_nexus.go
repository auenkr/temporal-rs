package scenarios

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// ResetNexus keeps the started operation but forks before its timeout.
func ResetNexus(frontend, original string) Scenario {
	return Scenario{Name: "reset_nexus", Once: true, Run: func(ctx context.Context, env *Env) error {
		if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		// The Rust operator service does not create endpoints. Restore the
		// selected frontend before resetting the completed Go fixture.
		if frontend != cluster.Go {
			if err := env.Cluster.SwapNamespaceFrontend(ctx, cluster.Go); err != nil {
				return err
			}
		}
		run, stop, err := startUnfinishedOperation(ctx, env)
		if err != nil {
			return err
		}
		err = wantResult(ctx, run, enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE.String())
		stop()
		if err != nil {
			return err
		}
		w := resetWorkflow{env: env, id: run.GetID(), queue: "dlq-" + run.GetID()}
		before, err := w.history(ctx, run.GetRunID())
		if err != nil {
			return err
		}
		var finish int64
		var timeout proto.Message
		for _, event := range before {
			if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
				finish = event.GetEventId()
			}
			if attrs := event.GetNexusOperationTimedOutEventAttributes(); attrs != nil {
				timeout = attrs
				break
			}
		}
		if finish == 0 || timeout == nil {
			return fmt.Errorf("missing reset point or Nexus timeout")
		}
		if frontend != cluster.Go {
			if err := env.Cluster.SwapNamespaceFrontend(ctx, frontend); err != nil {
				return err
			}
		}
		if err := env.Cluster.SwapHistory(ctx, original); err != nil {
			return err
		}
		response, err := env.Client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
			Namespace: env.Namespace, WorkflowExecution: w.execution(run.GetRunID()),
			Reason: "reapply timeout", RequestId: uuid.NewString(), WorkflowTaskFinishEventId: finish,
		})
		if err != nil {
			return err
		}
		next := response.GetRunId()
		if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		after, err := w.history(ctx, next)
		if err != nil {
			return err
		}
		if int64(len(after)) != finish+2 || after[finish-1].GetWorkflowTaskFailedEventAttributes() == nil ||
			!proto.Equal(timeout, after[finish].GetNexusOperationTimedOutEventAttributes()) ||
			after[finish+1].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("unexpected history after reset at %d: %v", finish, after)
		}
		if err := w.completeTask(ctx, next, true); err != nil {
			return err
		}
		return env.Cluster.SwapHistory(ctx, original)
	}}
}
