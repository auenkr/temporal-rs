package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/google/uuid"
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

func verifyProcessor(ctx context.Context, dir string, ids map[string]string, name, ns string) error {
	return inspect(ctx, os.Getenv("DBNAME"), func(tx pgx.Tx) error {
		var rid string
		err := tx.QueryRow(ctx, `SELECT encode(e.run_id,'hex')::uuid::text FROM executions e JOIN namespaces n ON e.namespace_id=n.id
WHERE n.name='temporal-system' AND e.workflow_id LIKE 'parent-close-policy-workflow-%'
AND (SELECT count(*) FROM executions WHERE workflow_id LIKE 'parent-close-policy-workflow-%')=1`).Scan(&rid)
		if err != nil {
			return fmt.Errorf("expected one processor: %w", err)
		}
		var owner string
		var original *common.Payloads
		if os.Getenv("CANARY_SCOPED_PROCESSOR") == "true" {
			var runs []string
			var peers map[string]struct {
				Impl  string
				PID   int
				Scope string
			}
			if err := read(dir, "before.json", &peers); err != nil {
				return err
			}
			w := peers["worker"]
			if err := read(dir, "processor.json", &runs); err != nil || len(runs) != 3 || runs[0] != rid || runs[2] != w.Scope || w.Scope == "temporal-system" || w.PID <= 0 {
				return fmt.Errorf("invalid processor ledger %v", runs)
			}
			suffix, scoped := strings.CutPrefix(w.Scope, "evals-processor-")
			if !scoped || uuid.Validate(suffix) != nil || w.Impl != "rust" || runs[1] == rid {
				return fmt.Errorf("invalid scoped processor owner or run %v %v", w, runs)
			}
			owner = "temporal-system@127.0.0.1:7239"
			var source history.History
			if err := read(dir, rid+".json", &source); err != nil {
				return err
			}
			if len(source.Events) != 3 || source.Events[0].EventType != enum.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED ||
				source.Events[1].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "ParentClosePolicyProcessorChannelName" ||
				source.Events[2].EventType != enum.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED {
				return fmt.Errorf("source was not pending")
			}
			original = source.Events[1].GetWorkflowExecutionSignaledEventAttributes().GetInput()
			for i, scope := range []string{"temporal-system", w.Scope} {
				var sdk, sql history.History
				if err := read(dir, runs[i]+".json", &sdk); err != nil {
					return err
				}
				var next int64
				if err := tx.QueryRow(ctx, `SELECT next_event_id FROM executions e JOIN namespaces n ON e.namespace_id=n.id
WHERE n.name=$1 AND e.run_id=uuid_send($2::text::uuid)`, scope, runs[i]).Scan(&next); err != nil {
					return err
				}
				rows, err := query[node](ctx, tx, historyNodesSQL, runs[i])
				if err != nil {
					return err
				}
				for _, row := range rows {
					var batch history.History
					if err := proto.Unmarshal(row.Data, &batch); err != nil {
						return err
					}
					sql.Events = append(sql.Events, batch.Events...)
				}
				if next != int64(len(sdk.Events)+1) || !proto.Equal(&sql, &sdk) {
					return fmt.Errorf("processor history changed %s", scope)
				}
			}
			fmt.Printf("unconsumed system run=%s scoped owner=%s scope=%s pid=%d\n", rid, owner, w.Scope, w.PID)
			rid = runs[1]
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
				if owner != "" {
					if a := e.GetWorkflowTaskStartedEventAttributes(); a != nil && a.Identity != owner {
						return fmt.Errorf("wrong workflow owner %q", a.Identity)
					}
					if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil && a.Identity != owner {
						return fmt.Errorf("wrong workflow completion owner %q", a.Identity)
					}
					if a := e.GetActivityTaskStartedEventAttributes(); a != nil && (a.Identity != owner || a.Attempt != 1) {
						return fmt.Errorf("wrong activity owner or attempt %v", a)
					}
				}
				if a := e.GetWorkflowExecutionStartedEventAttributes(); a != nil && a.WorkflowType.GetName() != "temporal-sys-parent-close-policy-workflow" {
					return fmt.Errorf("wrong processor type")
				}
				if a := e.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
					if owner != "" && !proto.Equal(original, a.Input) {
						return fmt.Errorf("changed scoped signal")
					}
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
		if owner != "" && (counts[enum.EVENT_TYPE_WORKFLOW_TASK_STARTED] < 2 || counts[enum.EVENT_TYPE_ACTIVITY_TASK_STARTED] != 1) {
			return fmt.Errorf("missing scoped worker starts")
		}
		fmt.Printf("processor run=%s events=%d one signal and activity targeting three children, eight excluded\n", rid, next-1)
		return nil
	})
}
