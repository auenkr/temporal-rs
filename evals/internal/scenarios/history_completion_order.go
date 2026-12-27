package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	h "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var HistoryCompletionOrder = Scenario{Name: "history_completion_order", Once: true, Run: historyCompletionOrder}

func historyCompletionOrder(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	description, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := description.GetNamespaceInfo().GetId()
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history := h.NewHistoryServiceClient(conn)
	for _, phase := range []string{"duplicate", "terminated", "delete-running"} {
		if err := orderedCompletion(ctx, env, history, ns, phase); err != nil {
			return fmt.Errorf("%s: %w", phase, err)
		}
	}
	return nil
}

func orderedCompletion(ctx context.Context, env *Env, history h.HistoryServiceClient, ns, phase string) error {
	id := uuid.NewString()
	queue := "held-" + id
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: id, TaskQueue: queue, WorkflowTaskTimeout: time.Minute, WorkflowRunTimeout: 5 * time.Minute,
	}, waitWorkflow)
	if err != nil {
		return err
	}
	task, err := env.pollWorkflow(ctx, queue)
	if err != nil {
		return err
	}
	if err := env.isFirstDelivery(run, task.WorkflowExecution, task.Attempt); err != nil {
		return err
	}
	started, err := readRepair(ctx, ns, run)
	if err != nil || task.StartedEventId != 3 || started.info.WorkflowTaskStartedEventId != task.StartedEventId || started.next != 4 {
		return fmt.Errorf("expected persisted first start, next=%d: %v", started.next, err)
	}
	complete := func() error {
		_, err := history.RespondWorkflowTaskCompleted(ctx, &h.RespondWorkflowTaskCompletedRequest{
			NamespaceId: ns, CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: env.Namespace, TaskToken: task.TaskToken, Identity: "transfer-eval",
			},
		})
		return err
	}
	reject := func(message string) error {
		err := complete()
		if status.Code(err) != codes.NotFound || status.Convert(err).Message() != message {
			return fmt.Errorf("want NotFound %q, got %v", message, err)
		}
		if _, ok := serviceerror.FromStatus(status.Convert(err)).(*serviceerror.NotFound); !ok {
			return fmt.Errorf("expected typed NotFound: %v", err)
		}
		return nil
	}
	fmt.Printf("held task phase=%s workflow=%s run=%s\n", phase, id, run.GetRunID())
	if phase == "duplicate" {
		if err := complete(); err != nil {
			return err
		}
	} else if phase == "terminated" {
		if err := env.Client.TerminateWorkflow(ctx, id, run.GetRunID(), "held task"); err != nil {
			return err
		}
	}
	if phase != "delete-running" {
		before, err := readRepair(ctx, ns, run)
		if err != nil || before.next <= started.next {
			return fmt.Errorf("missing persisted transition: next=%d: %v", before.next, err)
		}
		if err := reject("Workflow task not found."); err != nil {
			return err
		}
		after, err := readRepair(ctx, ns, run)
		if err != nil || after.next != before.next || after.version != before.version {
			return fmt.Errorf("rejection changed execution: %v", err)
		}
		events, err := (resetWorkflow{env: env, id: id}).history(ctx, run.GetRunID())
		if err != nil || int64(len(events))+1 != after.next {
			return fmt.Errorf("unexpected history length %d: %v", len(events), err)
		}
		if phase == "duplicate" {
			completed := events[3].GetWorkflowTaskCompletedEventAttributes()
			if len(events) != 4 || completed.GetScheduledEventId() != 2 || completed.GetStartedEventId() != 3 {
				return fmt.Errorf("expected exactly one linked task completion")
			}
			return env.Client.TerminateWorkflow(ctx, id, run.GetRunID(), "duplicate checked")
		}
		if events[len(events)-1].GetWorkflowExecutionTerminatedEventAttributes() == nil {
			return fmt.Errorf("missing termination")
		}
		for _, event := range events {
			if event.GetWorkflowTaskCompletedEventAttributes() != nil {
				return fmt.Errorf("unexpected completion after termination")
			}
		}
	}
	_, err = env.Client.WorkflowService().DeleteWorkflowExecution(ctx, &workflowservice.DeleteWorkflowExecutionRequest{
		Namespace: env.Namespace, WorkflowExecution: task.WorkflowExecution,
	})
	if err != nil {
		return err
	}
	absent := func() error {
		rows, err := repairRows(ctx, ns, run, `SELECT
			(SELECT count(*) FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid'),
			(SELECT count(*) FROM current_executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid');`)
		if err != nil {
			return err
		}
		return equal("execution and current rows", rows, "0 0")
	}
	if err := eventually(ctx, 30*time.Second, absent); err != nil {
		return err
	}
	fmt.Printf("deleted phase=%s execution=0 current=0\n", phase)
	if err := reject(fmt.Sprintf("workflow execution not found for workflow ID %q and run ID %q", id, run.GetRunID())); err != nil {
		return err
	}
	return absent()
}
