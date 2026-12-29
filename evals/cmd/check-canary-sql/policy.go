package main

import (
	"context"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

func policyNames() []string {
	names := []string{"policy-parent", "policy-default", "policy-terminate", "policy-cancel", "policy-abandon"}
	if os.Getenv("CANARY_POLICY_CHILDREN") == "11" {
		for i := 2; i <= 8; i++ {
			names = append(names, fmt.Sprintf("policy-abandon-%d", i))
		}
	}
	return names
}

func verifyPolicyRows(ctx context.Context, tx pgx.Tx, ns, rid string, h *history.History) error {
	type row struct {
		Initiated int64
		Data      []byte
	}
	rows, err := query[row](ctx, tx, `SELECT initiated_id,data FROM child_execution_info_maps
WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id='policy-parent' AND run_id=uuid_send($2::text::uuid)`, ns, rid)
	if err != nil || len(rows) != len(policyNames())-1 {
		return fmt.Errorf("pending policy rows=%d: %v", len(rows), err)
	}
	want := map[string]enum.ParentClosePolicy{
		"policy-default":   enum.PARENT_CLOSE_POLICY_TERMINATE,
		"policy-terminate": enum.PARENT_CLOSE_POLICY_TERMINATE,
		"policy-cancel":    enum.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		"policy-abandon":   enum.PARENT_CLOSE_POLICY_ABANDON,
	}
	for _, id := range policyNames()[5:] {
		want[id] = enum.PARENT_CLOSE_POLICY_ABANDON
	}
	for _, r := range rows {
		var info persistence.ChildExecutionInfo
		if proto.Unmarshal(r.Data, &info) != nil || r.Initiated < 1 || info.StartedEventId <= r.Initiated || info.StartedEventId > int64(len(h.Events)) {
			return fmt.Errorf("invalid pending child at %d", r.Initiated)
		}
		init := h.Events[r.Initiated-1].GetStartChildWorkflowExecutionInitiatedEventAttributes()
		start := h.Events[info.StartedEventId-1].GetChildWorkflowExecutionStartedEventAttributes()
		id := info.StartedWorkflowId
		policy, ok := want[id]
		if !ok || info.ParentClosePolicy != policy || init.GetParentClosePolicy() != policy || init.GetWorkflowId() != id ||
			start.GetInitiatedEventId() != r.Initiated || start.GetWorkflowExecution().GetWorkflowId() != id ||
			info.StartedRunId == "" || start.GetWorkflowExecution().GetRunId() != info.StartedRunId {
			return fmt.Errorf("policy link mismatch %s sql=%v public=%v", id, info.ParentClosePolicy, init.GetParentClosePolicy())
		}
		delete(want, id)
	}
	fmt.Printf("pending policies verified parent=%s rows=%d\n", rid, len(rows))
	return nil
}
