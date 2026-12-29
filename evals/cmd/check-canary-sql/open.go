package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	server "go.temporal.io/server/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

// Only stable fields belong here. Membership changes may rewrite mutable
// state without appending events while the root is waiting for its signal.
type openProof struct {
	Namespace, Workflow, Run, Branch string
	Shard                            int32
	Next                             int64
	HistorySHA256                    string
	Pending                          *pendingProof `json:",omitempty"`
}

func openIdentity(s *snapshot, workflow, id string, sdk *history.History) (openProof, error) {
	var p openProof
	if len(s.Executions) != 1 || len(s.Current) != 1 || len(s.Visibility) != 1 {
		return p, fmt.Errorf("open row counts")
	}
	x, c, v := s.Executions[0], s.Current[0], s.Visibility[0]
	var info persistence.WorkflowExecutionInfo
	var state persistence.WorkflowExecutionState
	const running = enum.WORKFLOW_EXECUTION_STATUS_RUNNING
	kind, queue := "Root", "sdk-canary"
	signals := os.Getenv("CANARY_SIGNAL_HISTORY") == "true"
	if workflow == "reset-signals" {
		kind = "ResetSignals"
	} else if signals {
		kind, queue = "SignalHandoffParent", "sdk-signals"
		if workflow == "signal-child" {
			kind = "SignalChild"
		}
	} else if workflow == "timer-timeout" && os.Getenv("CANARY_TIMER_HANDOFF") == "true" {
		kind = "TimerHandoff"
	} else if workflow == "parallel-retries" && os.Getenv("CANARY_RETRY_HISTORY") == "true" {
		kind = "RetryHandoff"
	} else if workflow == "activity-window" && os.Getenv("CANARY_WINDOW_HISTORY") == "true" {
		kind = "ActivityWindow"
	} else if workflow == "local-42" && os.Getenv("CANARY_LOCAL_HISTORY") == "true" {
		kind, queue = "LocalDecision", "sdk-local"
	} else if os.Getenv("CANARY_CHILD_HISTORY") == "true" {
		kind, queue = "CancelTarget", "sdk-cancel"
		if workflow == "cancel-parent" {
			kind = "CancelHandoffParent"
		}
	} else if os.Getenv("CANARY_POLICY_HISTORY") == "true" {
		kind, queue = "CancelTarget", "sdk-policy"
		if workflow == "policy-parent" {
			kind = "ClosePolicyParent"
			if os.Getenv("CANARY_POLICY_CHILDREN") == "11" {
				kind = "CloseProcessorParent"
			}
		}
	}
	if x.ID != id || x.Workflow != workflow || x.Shard <= 0 || x.Next != int64(len(sdk.Events)+1) ||
		proto.Unmarshal(x.Data, &info) != nil || proto.Unmarshal(x.State, &state) != nil ||
		info.NamespaceId != s.Namespace || info.WorkflowId != workflow || info.WorkflowTypeName != kind || info.TaskQueue != queue || info.CloseTime != nil ||
		state.RunId != id || state.Status != running || state.State != server.WORKFLOW_EXECUTION_STATE_RUNNING {
		return p, fmt.Errorf("open execution")
	}
	if c.Shard != x.Shard || c.Workflow != workflow || c.ID != id || c.Status != int32(running) || c.State != int32(state.State) {
		return p, fmt.Errorf("open current")
	}
	if v.ID != id || v.Workflow != workflow || v.Closed || v.Status != int32(running) || v.Queue != queue || v.Kind != kind {
		return p, fmt.Errorf("open visibility")
	}
	vh := info.VersionHistories
	var branch persistence.HistoryBranch
	if len(vh.GetHistories()) != 1 || vh.CurrentVersionHistoryIndex != 0 || proto.Unmarshal(vh.Histories[0].BranchToken, &branch) != nil || branch.TreeId != id || len(branch.Ancestors) != 0 {
		return p, fmt.Errorf("open branch")
	}
	var stored history.History
	for _, b := range s.Nodes[id] {
		var batch history.History
		if b.Shard != x.Shard || b.Branch != branch.BranchId || b.First != int64(len(stored.Events)+1) || proto.Unmarshal(b.Data, &batch) != nil || len(batch.Events) == 0 {
			return p, fmt.Errorf("open batch")
		}
		stored.Events = append(stored.Events, batch.Events...)
	}
	if len(stored.Events) < 4 || !proto.Equal(&stored, sdk) {
		return p, fmt.Errorf("open history")
	}
	started := 0
	var received []string
	family := kind == "CancelHandoffParent" || kind == "ClosePolicyParent" || kind == "CloseProcessorParent"
	for i, event := range stored.Events {
		if signals && event.EventType == enum.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
			received = append(received, event.GetWorkflowExecutionSignaledEventAttributes().GetSignalName())
		} else if family && event.EventType == enum.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
			if event.GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "started" {
				return p, fmt.Errorf("unexpected child readiness signal")
			}
			started++
		} else if kind != "ResetSignals" && !heldActivity() && event.EventType == enum.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
			return p, fmt.Errorf("open sequence")
		}
		if event.EventId != int64(i+1) {
			return p, fmt.Errorf("open sequence")
		}
	}
	if signals && ((workflow == "signal-parent" && !reflect.DeepEqual(received, []string{"begin", "from-activity"})) ||
		(workflow == "signal-child" && len(received) != 0)) {
		return p, fmt.Errorf("premature or missing signals %v", received)
	}
	if (family && kind != "CloseProcessorParent" && started != 4) || (kind == "CloseProcessorParent" && started != 11) {
		return p, fmt.Errorf("ready children=%d", started)
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(&stored)
	if err != nil {
		return p, err
	}
	return openProof{s.Namespace, workflow, id, branch.BranchId, x.Shard, x.Next, fmt.Sprintf("%x", sha256.Sum256(raw)), nil}, nil
}

func checkOpen(dir, workflow, stage string) error {
	reset := os.Getenv("CANARY_RESET_HANDOFF") == "true"
	valid := workflow == "canary-01" || workflow == "canary-02"
	if reset {
		valid = workflow == "reset-signals"
	} else if os.Getenv("CANARY_SIGNAL_HISTORY") == "true" {
		valid = workflow == "signal-parent" || workflow == "signal-child"
	} else if os.Getenv("CANARY_TIMER_HANDOFF") == "true" {
		valid = workflow == "timer-timeout" && (filepath.Base(filepath.Dir(dir)) == "gggg" || filepath.Base(filepath.Dir(dir)) == "grgg")
	} else if os.Getenv("CANARY_RETRY_HISTORY") == "true" {
		valid = workflow == "parallel-retries"
	} else if os.Getenv("CANARY_WINDOW_HISTORY") == "true" {
		valid = workflow == "activity-window"
	} else if os.Getenv("CANARY_LOCAL_HISTORY") == "true" {
		valid = workflow == "local-42"
	} else if os.Getenv("CANARY_CHILD_HISTORY") == "true" {
		valid = workflow == "cancel-parent" || workflow == "cancel-control" || workflow == "cancel-context" || workflow == "cancel-external" || workflow == "cancel-activity"
	} else if os.Getenv("CANARY_POLICY_HISTORY") == "true" {
		valid = slices.Contains(policyNames(), workflow)
	}
	second := "after"
	if workflow == "activity-window" && os.Getenv("CANARY_WINDOW_SUBMIT") == "true" {
		second = "submitted"
	}
	if workflow == "timer-timeout" && os.Getenv("CANARY_TIMER_EXPIRY") == "true" {
		second = "stopped"
	}
	reaped := workflow == "activity-window" && os.Getenv("CANARY_WINDOW_CRASH") == "true" && stage == "reaped"
	retried := workflow == "activity-window" && os.Getenv("CANARY_WINDOW_LOSS") == "true" && stage == "retried"
	if !valid || (stage != "before" && stage != second && !reaped && !retried) {
		return fmt.Errorf("unexpected open stage")
	}
	arm := filepath.Base(filepath.Dir(dir))
	db, vis := os.Getenv("DBNAME"), os.Getenv("VISIBILITY_DBNAME")
	if db != "canary_"+arm || vis != "canary_visibility_"+arm {
		return fmt.Errorf("open database mismatch")
	}
	var ready []string
	if err := read(dir, workflow+".ready", &ready); err != nil {
		return err
	}
	if len(ready) != 2 || ready[0] != workflow {
		return fmt.Errorf("open ledger")
	}
	id := ready[1]
	if err := uuid.Validate(id); err != nil {
		return err
	}
	var sdk history.History
	if reset {
		if err := read(dir, "committed.json", &sdk); err != nil {
			return err
		}
		if len(sdk.Events) != 12 || sdk.Events[7].GetWorkflowTaskCompletedEventAttributes() == nil ||
			sdk.Events[11].GetWorkflowTaskCompletedEventAttributes() == nil ||
			sdk.Events[4].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "before" ||
			sdk.Events[8].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "after" {
			return fmt.Errorf("wrong reset barrier")
		}
	} else if err := read(filepath.Join(dir, workflow+"-before-open"), id+".json", &sdk); err != nil {
		return err
	}
	var peers map[string]struct{ Namespace string }
	if err := read(filepath.Dir(dir), "before.json", &peers); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s := &snapshot{Nodes: map[string][]node{}}
	batchLimit := 64
	if workflow == "policy-parent" && os.Getenv("CANARY_POLICY_CHILDREN") == "11" {
		// Every accepted batch must contribute at least one public event.
		batchLimit = min(128, len(sdk.Events))
	}
	var activities []activityRow
	var timers []timerRow
	err := inspect(ctx, db, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, "SELECT encode(id,'hex')::uuid::text FROM namespaces WHERE name=$1", peers["frontend"].Namespace).Scan(&s.Namespace); err != nil {
			return err
		}
		var err error
		s.Executions, err = query[execution](ctx, tx, `SELECT shard_id,workflow_id,encode(run_id,'hex')::uuid::text,next_event_id,data,state
FROM executions WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id=$2 LIMIT 2`, s.Namespace, workflow)
		if err != nil {
			return err
		}
		s.Current, err = query[current](ctx, tx, `SELECT shard_id,workflow_id,encode(run_id,'hex')::uuid::text,state,status
FROM current_executions WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id=$2 LIMIT 2`, s.Namespace, workflow)
		if err != nil {
			return err
		}
		if heldActivity() {
			activities, err = query[activityRow](ctx, tx, `SELECT shard_id,schedule_id,data
FROM activity_info_maps WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id=$2
AND run_id=uuid_send($3::text::uuid) LIMIT 2`, s.Namespace, workflow, id)
			if err != nil {
				return err
			}
		}
		if workflow == "parallel-retries" {
			if len(s.Executions) != 1 {
				return fmt.Errorf("missing retry execution")
			}
			if err := retryRows(ctx, tx, dir, stage, s.Namespace, id, s.Executions[0].Shard, &sdk); err != nil {
				return err
			}
		}
		if workflow == "activity-window" {
			activities, err = windowRows(ctx, tx, s.Namespace, id)
			if err != nil {
				return err
			}
		}
		if workflow == "timer-timeout" {
			timers, err = readTimers(ctx, tx, s.Namespace, id)
			if err != nil {
				return err
			}
		}
		if workflow == "policy-parent" && os.Getenv("CANARY_POLICY_HISTORY") == "true" {
			if err := verifyPolicyRows(ctx, tx, s.Namespace, id, &sdk); err != nil {
				return err
			}
		}
		s.Nodes[id], err = query[node](ctx, tx, historyNodesSQL+" LIMIT $2", id, batchLimit+1)
		return err
	})
	if err != nil {
		return err
	}
	if len(s.Nodes[id]) > batchLimit {
		return fmt.Errorf("open history exceeds batch limit")
	}
	// Visibility is asynchronous. The SDK already observed this run open.
	// Sample once without inferring an atomic cross-database read or history length.
	err = inspect(ctx, vis, func(tx pgx.Tx) error {
		var err error
		s.Visibility, err = query[visible](ctx, tx, `SELECT run_id::text,workflow_id,workflow_type_name,task_queue,status,close_time IS NOT NULL,COALESCE(history_length,0)
FROM executions_visibility WHERE namespace_id=$1 AND workflow_id=$2 LIMIT 2`, s.Namespace, workflow)
		return err
	})
	if err != nil {
		return err
	}
	proof, err := openIdentity(s, workflow, id, &sdk)
	if err != nil {
		return err
	}
	if heldActivity() {
		proof.Pending, err = checkPending(dir, &proof, &sdk, activities)
		if err != nil {
			return err
		}
	}
	if workflow == "activity-window" {
		if err := verifyWindow(dir, stage, proof, &sdk, activities); err != nil {
			return err
		}
	}
	if workflow == "timer-timeout" {
		if err := verifyTimers(dir, stage, proof.Shard, &sdk, timers); err != nil {
			return err
		}
	}
	if stage == second || reaped || retried {
		var before openProof
		if err := read(dir, workflow+"-before-sql.json", &before); err != nil {
			return err
		}
		if !reflect.DeepEqual(proof, before) {
			return fmt.Errorf("open SQL identity or history changed")
		}
	}
	for _, tc := range []struct {
		name   string
		change func(*snapshot)
	}{
		{"open execution", func(b *snapshot) { b.Executions[0].Next++ }},
		{"open current", func(b *snapshot) { b.Current[0].ID = "wrong" }},
		{"open visibility", func(b *snapshot) { b.Visibility[0].Closed = true }},
		{"open batch", func(b *snapshot) { b.Nodes[id][0].First++ }},
		{"open history", func(b *snapshot) { delete(b.Nodes, id) }},
	} {
		raw, err := json.Marshal(s)
		if err != nil {
			return err
		}
		var bad snapshot
		if err := json.Unmarshal(raw, &bad); err != nil {
			return err
		}
		tc.change(&bad)
		if _, err := openIdentity(&bad, workflow, id, &sdk); err == nil || err.Error() != tc.name {
			return fmt.Errorf("wrong rejection %s: %v", tc.name, err)
		}
	}
	data, err := json.Marshal(proof)
	if err != nil {
		return err
	}
	fmt.Printf("open SQL %s %s %s run=%s next=%d visibility=running controls=5\n", arm, workflow, stage, id, proof.Next)
	return os.WriteFile(filepath.Join(dir, workflow+"-"+stage+"-sql.json"), data, 0600)
}
