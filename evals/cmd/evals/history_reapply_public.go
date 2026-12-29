package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

// Complete the first task without closing the workflow or polling the fork.
func runningResetBase(ctx context.Context, active *restoreCluster, start *wf.StartWorkflowExecutionRequest) (*common.WorkflowExecution, *history.History, error) {
	resp, err := active.workflow.StartWorkflowExecution(ctx, start)
	if err != nil {
		return nil, nil, err
	}
	base := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: resp.RunId}
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{
		Namespace: start.Namespace, TaskQueue: start.TaskQueue, Identity: start.Identity,
	})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), base) || task.GetStartedEventId() != 3 {
		return nil, nil, fmt.Errorf("base task %v: %v", task, err)
	}
	if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: start.Namespace, TaskToken: task.TaskToken, Identity: start.Identity,
	}); err != nil {
		return nil, nil, err
	}
	h, err := fullLocalHistory(ctx, active.workflow, start.Namespace, base)
	if err != nil || len(h.GetEvents()) != 4 || h.Events[3].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 3 {
		return nil, nil, fmt.Errorf("running base %v: %v", h, err)
	}
	return base, h, nil
}

func publicResetRetry(ctx context.Context, active *restoreCluster, db *workerCluster, name, target string, current bool) error {
	start := smokeStartRequest(name)
	var base *common.WorkflowExecution
	var original *history.History
	var err error
	if current {
		base, original, err = runningResetBase(ctx, active, start)
	} else {
		base, original, err = workflowSmokeRequest(ctx, active.workflow, active.workflow, name, active.httpPort, start)
	}
	if err != nil {
		return err
	}
	mode := os.Getenv("REAPPLY_RESET_ID")
	req := &wf.ResetWorkflowExecutionRequest{
		Namespace: name, WorkflowExecution: base, WorkflowTaskFinishEventId: 4,
		RequestId: uuid.NewString(), Reason: "public reset retry",
	}
	if current {
		req.WorkflowExecution = &common.WorkflowExecution{WorkflowId: start.WorkflowId}
	}
	parent := base.RunId
	var previous string
	var previousHistory *history.History
	var previousRow string
	seen := map[string]bool{base.RunId: true}
	for step := 1; step <= 3; step++ {
		resp, err := active.workflow.ResetWorkflowExecution(ctx, req)
		if err != nil {
			return fmt.Errorf("step %d: %w", step, err)
		}
		run := resp.RunId
		key, err := uuid.Parse(run)
		fresh := step == 1 || mode == "rollback"
		if err != nil || (fresh && seen[run]) || (!fresh && run != previous) {
			return fmt.Errorf("step %d mode=%s run=%s previous=%s", step, mode, run, previous)
		}
		seen[run] = true
		h, err := fullLocalHistory(ctx, active.workflow, name, &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: run})
		if err != nil || len(h.GetEvents()) != 5 || h.Events[4].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("fork history %v: %v", h, err)
		}
		f := h.Events[3].GetWorkflowTaskFailedEventAttributes()
		if current && fresh && previous != "" {
			parent = previous
		}
		if f.GetCause() != enums.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW || f.GetBaseRunId() != parent || f.GetNewRunId() != run || f.GetStartedEventId() != 3 {
			return fmt.Errorf("fork identity %v", f)
		}
		for i := range 3 {
			if !proto.Equal(original.Events[i], h.Events[i]) {
				return fmt.Errorf("changed prefix event %d", i+1)
			}
		}
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,encode(e.state,'hex'),encode(e.data,'hex'),
(SELECT count(*) FROM executions x WHERE x.namespace_id=e.namespace_id AND x.workflow_id=e.workflow_id)
FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex') AND e.next_event_id=6 AND c.status=1`, key[:]))
		if err != nil {
			return err
		}
		var version int64
		var count int
		var raw, info string
		if _, err := fmt.Sscan(strings.ReplaceAll(row, "|", " "), &version, &raw, &info, &count); err != nil || count != len(seen) {
			return fmt.Errorf("step %d SQL count=%d want=%d: %v", step, count, len(seen), err)
		}
		data, err := hex.DecodeString(raw)
		var state persistence.WorkflowExecutionState
		want := req.RequestId
		if mode == "rollback" {
			want = start.RequestId
		}
		if err != nil || proto.Unmarshal(data, &state) != nil || state.RunId != run || state.CreateRequestId != want || len(state.RequestIds) != 1 || state.RequestIds[want].GetEventId() != 1 || state.RequestIds[want].GetEventType() != enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
			return fmt.Errorf("step %d want create=%s state=%v", step, want, &state)
		}
		if !fresh && (row != previousRow || !proto.Equal(h, previousHistory)) {
			return fmt.Errorf("duplicate changed persisted fork at step %d", step)
		}
		if fresh && previous != "" {
			old, err := fullLocalHistory(ctx, active.workflow, name, &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: previous})
			if err != nil || len(old.GetEvents()) != 6 || old.Events[5].GetWorkflowExecutionTerminatedEventAttributes() == nil {
				return fmt.Errorf("superseded history %v: %v", old, err)
			}
		}
		fmt.Printf("public reset mode=%s target=%s step=%d base=%s request=%s run=%s create=%s version=%d runs=%d omitted=%t\n", mode, target, step, parent, req.RequestId, run, want, version, count, current)
		previous, previousHistory, previousRow = run, h, row
		if step == 2 {
			swap := resetSwap{target: target, nextID: 6}
			if err := swap.replace(ctx, active, db, start, run, version); err != nil {
				return err
			}
		}
	}
	after, err := fullLocalHistory(ctx, active.workflow, name, base)
	if current {
		if err != nil || len(after.GetEvents()) != 5 || after.Events[4].GetWorkflowExecutionTerminatedEventAttributes() == nil {
			return fmt.Errorf("running reset termination %v: %v", after, err)
		}
		after.Events = after.Events[:4]
	}
	if err != nil || !proto.Equal(after, original) {
		return fmt.Errorf("changed public reset base: %v", err)
	}
	return nil
}
