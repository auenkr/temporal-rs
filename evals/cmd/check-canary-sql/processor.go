package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5"
	common "go.temporal.io/api/common/v1"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	"google.golang.org/protobuf/proto"
)

// Check both the dispatched signal and the processor's scheduled activity.
func checkPolicyPayload(input *common.Payloads, ids map[string]string, name, ns string) error {
	var batch struct {
		ParentExecution *common.WorkflowExecution
		Executions      []struct {
			Namespace, NamespaceID, WorkflowID, RunID string
			Policy                                    enum.ParentClosePolicy
		}
	}
	if len(input.GetPayloads()) != 1 || json.Unmarshal(input.Payloads[0].Data, &batch) != nil ||
		batch.ParentExecution.GetWorkflowId() != "policy-parent" || batch.ParentExecution.GetRunId() != ids["policy-parent"] || len(batch.Executions) != 3 {
		return fmt.Errorf("unexpected parent or batch size %v", input)
	}
	want := map[string]enum.ParentClosePolicy{
		"policy-default":   enum.PARENT_CLOSE_POLICY_TERMINATE,
		"policy-terminate": enum.PARENT_CLOSE_POLICY_TERMINATE,
		"policy-cancel":    enum.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
	}
	for _, child := range batch.Executions {
		policy, ok := want[child.WorkflowID]
		if !ok || child.Policy != policy || child.RunID != ids[child.WorkflowID] || child.Namespace != name || child.NamespaceID != ns {
			return fmt.Errorf("unexpected processor target %+v", child)
		}
		delete(want, child.WorkflowID)
	}
	return nil
}

func verifyProcessor(ctx context.Context, ids map[string]string, name, ns string) error {
	return inspect(ctx, os.Getenv("DBNAME"), func(tx pgx.Tx) error {
		var rid string
		err := tx.QueryRow(ctx, `SELECT encode(e.run_id,'hex')::uuid::text FROM executions e JOIN namespaces n ON e.namespace_id=n.id
WHERE n.name='temporal-system' AND e.workflow_id LIKE 'parent-close-policy-workflow-%'
AND (SELECT count(*) FROM executions WHERE workflow_id LIKE 'parent-close-policy-workflow-%')=1`).Scan(&rid)
		if err != nil {
			return fmt.Errorf("expected one processor: %w", err)
		}
		nodes, err := query[node](ctx, tx, historyNodesSQL, rid)
		if err != nil {
			return err
		}
		counts := map[enum.EventType]int{}
		var next int64 = 1
		for _, n := range nodes {
			var batch history.History
			if n.First != next || proto.Unmarshal(n.Data, &batch) != nil {
				return fmt.Errorf("invalid processor batch %d", n.First)
			}
			for _, e := range batch.Events {
				if e.EventId != next {
					return fmt.Errorf("processor event gap at %d", next)
				}
				next++
				counts[e.EventType]++
				if a := e.GetWorkflowExecutionStartedEventAttributes(); a != nil && a.WorkflowType.GetName() != "temporal-sys-parent-close-policy-workflow" {
					return fmt.Errorf("wrong processor type")
				}
				if a := e.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
					if a.SignalName != "ParentClosePolicyProcessorChannelName" {
						return fmt.Errorf("wrong processor signal %s", a.SignalName)
					}
					if err := checkPolicyPayload(a.Input, ids, name, ns); err != nil {
						return err
					}
				}
				if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
					if a.ActivityType.GetName() != "temporal-sys-parent-close-policy-activity" {
						return fmt.Errorf("wrong processor activity")
					}
					if err := checkPolicyPayload(a.Input, ids, name, ns); err != nil {
						return err
					}
				}
			}
		}
		for _, kind := range []enum.EventType{enum.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enum.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, enum.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enum.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, enum.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED} {
			if counts[kind] != 1 {
				return fmt.Errorf("processor %s expected one %s: %v", rid, kind, counts)
			}
		}
		fmt.Printf("processor run=%s events=%d one signal and activity targeting three children, eight excluded\n", rid, next-1)
		return nil
	})
}
