package main

import (
	"context"
	"fmt"
	"os"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Always address the original base. A continued run has no completed task
// at event 4, so an omitted run ID would test a different reset point.
func prepareLateReset(ctx context.Context, ns string, clients []wf.WorkflowServiceClient, continued, mixed bool, mode string) (func(int) error, error) {
	first, other := clients[0], clients[0]
	if mixed {
		other = clients[1]
	}
	start := smokeStartRequest(ns)
	base, _, err := runningResetBase(ctx, &restoreCluster{workflow: first}, start)
	if err != nil {
		return nil, err
	}
	original := &wf.ResetWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: base, WorkflowTaskFinishEventId: 4, RequestId: uuid.NewString(), Reason: "late original reset"}
	var observed string
	resp, err := initialReset(ctx, first, original, mode == "lost", &observed)
	if mode == "lost" {
		if status.Code(err) != codes.Unavailable || resp != nil || observed == "" {
			return nil, fmt.Errorf("expected dropped reset success: %v", err)
		}
	} else if err != nil {
		return nil, err
	}
	receipt := resp.GetRunId()
	runs := []string{base.RunId, observed}
	ids := []string{start.RequestId, original.RequestId}
	snapshots := map[string]*history.History{}
	check := func(client wf.WorkflowServiceClient) error {
		db, err := workflowEvalDB(ctx)
		if err != nil {
			return err
		}
		defer db.Close(ctx)
		var current, create string
		var count int
		err = db.QueryRow(ctx, `SELECT encode(c.run_id,'hex'), c.create_request_id,
			(SELECT count(*) FROM executions e WHERE e.workflow_id=c.workflow_id AND e.namespace_id=c.namespace_id)
			FROM current_executions c WHERE workflow_id=$1`, start.WorkflowId).Scan(&current, &create, &count)
		if err != nil || count != len(runs) {
			return fmt.Errorf("late reset count=%d expected=%d: %v", count, len(runs), err)
		}
		for i, run := range runs {
			key, err := uuid.Parse(run)
			if err != nil {
				return err
			}
			var raw []byte
			if err := db.QueryRow(ctx, `SELECT state FROM executions WHERE workflow_id=$1 AND run_id=$2`, start.WorkflowId, key[:]).Scan(&raw); err != nil {
				return err
			}
			var state persistence.WorkflowExecutionState
			if err := proto.Unmarshal(raw, &state); err != nil {
				return err
			}
			if i == 2 && continued && ids[i] == "" {
				if state.CreateRequestId == original.RequestId || state.CreateRequestId == start.RequestId || state.CreateRequestId == "" {
					return fmt.Errorf("continued run inherited creation ID %q", state.CreateRequestId)
				}
				ids[i] = state.CreateRequestId
			}
			if state.RunId != run || state.CreateRequestId != ids[i] || state.RequestIds[ids[i]].GetEventId() != 1 {
				return fmt.Errorf("run %d unexpected creation ID %q expected %q", i, state.CreateRequestId, ids[i])
			}
			h, err := fullLocalHistory(ctx, client, ns, &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: run})
			if err != nil || len(h.GetEvents()) < 2 || (snapshots[run] != nil && !proto.Equal(snapshots[run], h)) {
				return fmt.Errorf("run %d missing or changed snapshot: %v", i, err)
			}
			size := 5
			switch {
			case i == 0:
				size = 4
			case i == 2 && continued:
				size = 2
				if h.Events[0].GetWorkflowExecutionStartedEventAttributes().GetContinuedExecutionRunId() != runs[1] {
					return fmt.Errorf("wrong continuation parent")
				}
			default:
				if len(h.Events) < 5 {
					return fmt.Errorf("short fork history")
				}
				fork := h.Events[3].GetWorkflowTaskFailedEventAttributes()
				if fork.GetBaseRunId() != base.RunId || fork.GetNewRunId() != run || fork.GetCause() != enums.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW {
					return fmt.Errorf("wrong reset fork %d", i)
				}
			}
			last := h.Events[len(h.Events)-1]
			switch {
			case i == len(runs)-1:
				if current != fmt.Sprintf("%x", key[:]) || create != ids[i] || state.Status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING || len(h.Events) != size {
					return fmt.Errorf("unexpected current run %d status=%v events=%d", i, state.Status, len(h.Events))
				}
				if i == 3 {
					snapshots[run] = h // The immediate duplicate must leave this snapshot unchanged.
				}
			case i == 1 && continued:
				if state.Status != enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW || len(h.Events) != 8 || last.GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId() != runs[2] {
					return fmt.Errorf("unexpected continuation close")
				}
				snapshots[run] = h
			default:
				if state.Status != enums.WORKFLOW_EXECUTION_STATUS_TERMINATED || len(h.Events) != size+1 || last.GetWorkflowExecutionTerminatedEventAttributes() == nil {
					return fmt.Errorf("unexpected termination run=%d status=%v events=%d", i, state.Status, len(h.Events))
				}
				snapshots[run] = h
			}
		}
		return nil
	}
	if err := check(first); err != nil {
		return nil, err
	}
	attribute := os.Getenv("EVALS_RESET_ATTRIBUTE") == "true"
	if mode != "stock" && !attribute {
		want := "recorded"
		if mode == "lost" {
			want = "unresolved"
		}
		decision, current, err := reconcileReset(ctx, first, ns, base.WorkflowId, receipt)
		if err != nil || decision != want || current != observed {
			return nil, fmt.Errorf("initial recovery %s current=%s: %v", decision, current, err)
		}
	}
	return func(stage int) error {
		if stage == 0 {
			var next, id string
			if continued {
				task, err := other.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: start.TaskQueue, Identity: start.Identity})
				if err != nil || task.GetWorkflowExecution().GetRunId() != runs[1] {
					return fmt.Errorf("poll tagged successor: %v", err)
				}
				cmd := &command.Command{CommandType: enums.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION, Attributes: &command.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
					ContinueAsNewWorkflowExecutionCommandAttributes: &command.ContinueAsNewWorkflowExecutionCommandAttributes{WorkflowType: start.WorkflowType, TaskQueue: start.TaskQueue, WorkflowTaskTimeout: start.WorkflowTaskTimeout},
				}}
				_, err = other.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, Identity: start.Identity, TaskToken: task.TaskToken, Commands: []*command.Command{cmd}})
				if err != nil {
					return err
				}
				h, err := fullLocalHistory(ctx, other, ns, task.WorkflowExecution)
				if err != nil || len(h.GetEvents()) != 8 {
					return fmt.Errorf("continue history events=%d: %v", len(h.GetEvents()), err)
				}
				next = h.Events[7].GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId()
				// Continue-As-New can delay the first task. Compare the same scheduled
				// state on both owners before replacing History or retrying A.
				if err := awaitRestore(ctx, "late reset continuation scheduled", func(ctx context.Context) error {
					child, err := fullLocalHistory(ctx, other, ns, &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: next})
					if err != nil || len(child.GetEvents()) != 2 || child.Events[1].GetWorkflowTaskScheduledEventAttributes() == nil {
						return fmt.Errorf("continuation events=%d: %v", len(child.GetEvents()), err)
					}
					return nil
				}); err != nil {
					return err
				}
			} else {
				second := proto.CloneOf(original)
				second.RequestId = uuid.NewString()
				r, err := other.ResetWorkflowExecution(ctx, second)
				if err != nil {
					return err
				}
				next, id = r.RunId, second.RequestId
			}
			runs, ids = append(runs, next), append(ids, id)
			if err := check(other); err != nil {
				return err
			}
			if mode != "stock" {
				h, err := fullLocalHistory(ctx, other, ns, &common.WorkflowExecution{WorkflowId: base.WorkflowId, RunId: next})
				if err != nil {
					return err
				}
				snapshots[next] = h
			}
			return nil
		}
		if mode != "stock" {
			want := "superseded"
			if mode == "lost" {
				want = "unresolved"
			}
			for _, reader := range []wf.WorkflowServiceClient{other, first} {
				if attribute {
					if err := checkResetAttribution(ctx, reader, original, observed, continued); err != nil {
						return err
					}
				}
				decision, current, err := reconcileReset(ctx, reader, ns, base.WorkflowId, receipt)
				if err != nil || decision != want || current != runs[2] {
					return fmt.Errorf("late recovery %s current=%s: %v", decision, current, err)
				}
				if err := check(reader); err != nil {
					return err
				}
			}
			fmt.Printf("Withheld reset mixed=%t continued=%t mode=%s decision=%s runs=3\n", mixed, continued, mode, want)
			return nil
		}
		for i, client := range []wf.WorkflowServiceClient{other, first} {
			r, err := client.ResetWorkflowExecution(ctx, proto.CloneOf(original))
			if err != nil {
				return err
			}
			if i == 0 {
				runs, ids = append(runs, r.RunId), append(ids, original.RequestId)
			} else if r.RunId != runs[3] {
				return fmt.Errorf("immediate retry returned another run")
			}
			if err := check(client); err != nil {
				return err
			}
		}
		fmt.Printf("Late reset mixed=%t continued=%t runs=4 original_reused=false duplicate_reused=true\n", mixed, continued)
		return nil
	}, nil
}
