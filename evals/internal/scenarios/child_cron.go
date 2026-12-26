package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/client"
)

// Each owner publishes a successor that the other must run and terminate.
func ChildCronHandoff(original string) Scenario {
	return Scenario{Name: "child_cron_handoff", Once: true, Run: func(ctx context.Context, e *Env) error {
		for _, next := range []string{cluster.Go, original} {
			if err := cronAcrossOwners(ctx, e, next); err != nil {
				return fmt.Errorf("handoff to %s: %w", next, err)
			}
		}
		return nil
	}}
}

func cronAcrossOwners(ctx context.Context, e *Env, next string) error {
	const schedule = "@every 2s"
	p := resetWorkflow{env: e, id: uuid.NewString(), queue: uuid.NewString()}
	c := resetWorkflow{env: e, id: p.id + "-child", queue: uuid.NewString()}
	parent, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: p.id, TaskQueue: p.queue}, "cronParentRaw")
	if err != nil {
		return err
	}
	pr := parent.GetRunID()
	err = p.sendCommands(ctx, pr, &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION, Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
		WorkflowId: c.id, WorkflowType: &commonpb.WorkflowType{Name: "cronChildRaw"}, TaskQueue: &taskqueuepb.TaskQueue{Name: c.queue}, CronSchedule: schedule, ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_TERMINATE,
	}}})
	if err != nil {
		return err
	}
	if err := p.completeTask(ctx, pr, false); err != nil {
		return fmt.Errorf("accept child start: %w", err)
	}
	events, err := p.history(ctx, pr)
	if err != nil {
		return err
	}
	if len(events) != 9 || events[4].GetStartChildWorkflowExecutionInitiatedEventAttributes().GetCronSchedule() != schedule {
		return fmt.Errorf("unexpected parent start %v", events)
	}
	started := events[5].GetChildWorkflowExecutionStartedEventAttributes()
	first := started.GetWorkflowExecution().GetRunId()
	if first == "" || started.GetInitiatedEventId() != 5 || started.GetWorkflowExecution().GetWorkflowId() != c.id {
		return fmt.Errorf("unexpected child link %v", started)
	}
	if err := c.completeTask(ctx, first, true); err != nil {
		return fmt.Errorf("complete first: %w", err)
	}
	history, err := c.history(ctx, first)
	if err != nil {
		return err
	}
	if len(history) != 5 {
		return fmt.Errorf("first history %v", history)
	}
	second := history[4].GetWorkflowExecutionCompletedEventAttributes().GetNewExecutionRunId()
	if second == "" || second == first {
		return fmt.Errorf("missing successor in %v", history[4])
	}
	if err := e.Cluster.SwapHistory(ctx, next); err != nil {
		return err
	}
	if err := c.completeTask(ctx, second, false); err != nil {
		return fmt.Errorf("second occurrence: %w", err)
	}
	if err := e.Client.TerminateWorkflow(ctx, c.id, second, "stop cron"); err != nil {
		return err
	}
	if err := p.completeTask(ctx, pr, true); err != nil {
		return fmt.Errorf("finish parent: %w", err)
	}
	events, err = p.history(ctx, pr)
	if err != nil {
		return err
	}
	if len(events) != 14 || events[13].GetWorkflowExecutionCompletedEventAttributes() == nil {
		return fmt.Errorf("unexpected parent closure %v", events)
	}
	end := events[9].GetChildWorkflowExecutionTerminatedEventAttributes()
	if end.GetInitiatedEventId() != 5 || end.GetStartedEventId() != 6 || end.GetWorkflowExecution().GetRunId() != second || end.GetWorkflowExecution().GetWorkflowId() != c.id {
		return fmt.Errorf("terminal notification %v", events[9])
	}
	for run, prev := range map[string]string{first: "", second: first} {
		h, err := c.history(ctx, run)
		if err != nil {
			return err
		}
		if len(h) != 5 || h[1].GetWorkflowTaskScheduledEventAttributes() == nil || h[2].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 2 || h[3].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 3 {
			return fmt.Errorf("unexpected child task sequence %s: %v", run, h)
		}
		a := h[0].GetWorkflowExecutionStartedEventAttributes()
		delay := a.GetFirstWorkflowTaskBackoff().AsDuration()
		if a.GetCronSchedule() != schedule || delay <= 0 || delay > 2*time.Second || a.GetInitiator() != enumspb.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE || a.GetFirstExecutionRunId() != first || a.GetContinuedExecutionRunId() != prev || a.GetParentWorkflowExecution().GetRunId() != pr || a.GetParentInitiatedEventId() != 5 {
			return fmt.Errorf("unexpected child %s start %v", run, a)
		}
		if run == first && h[4].GetWorkflowExecutionCompletedEventAttributes().GetNewExecutionRunId() != second {
			return fmt.Errorf("changed first history %v", h)
		}
		if run == second && h[4].GetWorkflowExecutionTerminatedEventAttributes().GetReason() != "stop cron" {
			return fmt.Errorf("unexpected final history %v", h)
		}
	}
	current, err := e.Client.DescribeWorkflowExecution(ctx, c.id, "")
	if err != nil {
		return err
	}
	info := current.GetWorkflowExecutionInfo()
	if info.GetExecution().GetRunId() != second || info.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED {
		return fmt.Errorf("unexpected current child %v", info)
	}
	return nil
}
