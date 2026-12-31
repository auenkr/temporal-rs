package main

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func lifecycleReplays(ctx context.Context, ns string, lossy, control wf.WorkflowServiceClient, observed *proto.Message) ([]func(wf.WorkflowServiceClient) error, error) {
	var replays []func(wf.WorkflowServiceClient) error
	for _, reset := range []bool{false, true} {
		for _, explicit := range []bool{false, true} {
			base, _, err := runningResetBase(ctx, &restoreCluster{workflow: control}, smokeStartRequest(ns))
			if err != nil {
				return nil, err
			}
			current := &commonpb.WorkflowExecution{WorkflowId: base.WorkflowId}
			target := current
			if explicit {
				target = base
			}
			id := uuid.NewString()
			call := func(api wf.WorkflowServiceClient) (proto.Message, error) {
				if reset {
					return api.ResetWorkflowExecution(ctx, &wf.ResetWorkflowExecutionRequest{
						Namespace: ns, WorkflowExecution: proto.CloneOf(target), WorkflowTaskFinishEventId: 4,
						RequestId: id, Reason: "retry reset",
					})
				}
				return api.RequestCancelWorkflowExecution(ctx, &wf.RequestCancelWorkflowExecutionRequest{
					Namespace: ns, WorkflowExecution: proto.CloneOf(target), RequestId: id, Identity: "retry cancel",
				})
			}
			*observed = nil
			if _, err := call(lossy); status.Code(err) != codes.Unavailable || *observed == nil {
				return nil, fmt.Errorf("reset=%t explicit=%t expected lost success: %v", reset, explicit, err)
			}
			want := *observed
			run := base.RunId
			if reset {
				run = want.(*wf.ResetWorkflowExecutionResponse).RunId
				if run == base.RunId || uuid.Validate(run) != nil {
					return nil, fmt.Errorf("invalid successor %s", run)
				}
			}
			before, err := fullLocalHistory(ctx, control, ns, current)
			if err != nil {
				return nil, err
			}
			cancels, forks := 0, 0
			for _, event := range before.Events {
				if a := event.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
					cancels++
					if a.Identity != "retry cancel" {
						return nil, fmt.Errorf("unexpected cancellation: %v", a)
					}
				}
				if f := event.GetWorkflowTaskFailedEventAttributes(); f != nil {
					forks++
					if f.Cause != enumspb.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW || f.BaseRunId != base.RunId || f.NewRunId != run {
						return nil, fmt.Errorf("unexpected fork: %v", f)
					}
				}
			}
			if cancels+forks != 1 || reset != (forks == 1) {
				return nil, fmt.Errorf("reset=%t cancels=%d forks=%d", reset, cancels, forks)
			}
			check := func() error { return checkLifecycleID(ctx, base.WorkflowId, run, id, reset) }
			if err := check(); err != nil {
				return nil, err
			}
			replays = append(replays, func(api wf.WorkflowServiceClient) error {
				got, err := call(api)
				if err != nil || !proto.Equal(got, want) {
					return fmt.Errorf("reset=%t explicit=%t got=%v want=%v err=%v", reset, explicit, got, want, err)
				}
				after, err := fullLocalHistory(ctx, api, ns, current)
				if err != nil || !proto.Equal(before, after) {
					return fmt.Errorf("changed current history run=%s: %v %v", run, after, err)
				}
				return check()
			})
		}
	}
	return replays, nil
}

func checkLifecycleID(ctx context.Context, workflowID, run, id string, reset bool) error {
	db, err := workflowEvalDB(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	var data, state []byte
	var count int
	err = db.QueryRow(ctx, `SELECT e.data, e.state,
		(SELECT count(*) FROM executions x WHERE x.namespace_id=e.namespace_id AND x.workflow_id=e.workflow_id)
		FROM executions e JOIN current_executions c USING (shard_id, namespace_id, workflow_id, run_id)
		WHERE e.workflow_id=$1 AND e.run_id=uuid_send($2::text::uuid)`, workflowID, run).Scan(&data, &state, &count)
	if err != nil {
		return err
	}
	if reset {
		var execution persistence.WorkflowExecutionState
		if err := proto.Unmarshal(state, &execution); err != nil {
			return err
		}
		if count != 2 || execution.CreateRequestId != id {
			return fmt.Errorf("reset runs=%d create=%q want=%q", count, execution.CreateRequestId, id)
		}
	} else {
		var info persistence.WorkflowExecutionInfo
		if err := proto.Unmarshal(data, &info); err != nil {
			return err
		}
		if count != 1 || !info.CancelRequested || info.CancelRequestId != id {
			return fmt.Errorf("cancel runs=%d request=%q want=%q", count, info.CancelRequestId, id)
		}
	}
	return nil
}
