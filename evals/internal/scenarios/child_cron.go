package scenarios

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
)

// Each owner publishes a successor that the other must run. Reverse the chain too.
func ChildCronHandoff(original string) Scenario {
	return Scenario{Name: "child_cron_handoff", Once: true, Run: func(ctx context.Context, e *Env) error {
		for _, owners := range [][2]string{{original, cluster.Go}, {cluster.Go, original}} {
			if err := cronAcrossOwners(ctx, e, e, owners[1], owners[0], false); err != nil {
				return fmt.Errorf("handoff %s to %s and back: %w", owners[0], owners[1], err)
			}
			if err := e.Cluster.SwapHistory(ctx, owners[1]); err != nil {
				return err
			}
		}
		return nil
	}}
}

func CrossChild(original, focus string) Scenario {
	return Scenario{Name: focus, Once: true, Run: func(ctx context.Context, e *Env) error {
		target, err := setupNamespace(ctx, e.Cluster, "child-"+uuid.NewString(), false)
		if err != nil {
			return err
		}
		defer target.Close()
		if focus == "child_cross_disabled" {
			return cronAcrossOwners(ctx, e, target, original, "", true)
		}
		for _, next := range []string{cluster.Go, original} {
			if err := cronAcrossOwners(ctx, e, target, next, "", false); err != nil {
				return fmt.Errorf("cross namespace to %s: %w", next, err)
			}
		}
		return nil
	}}
}

func cronAcrossOwners(ctx context.Context, e, target *Env, next, back string, disabled bool) error {
	var name, targetID string
	if target != e {
		name = target.Namespace
		ns, err := e.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: name})
		if err != nil {
			return err
		}
		targetID = ns.GetNamespaceInfo().GetId()
		if targetID == "" {
			return fmt.Errorf("missing target ID")
		}
	}
	const schedule = "@every 2s"
	p := resetWorkflow{env: e, id: uuid.NewString(), queue: uuid.NewString()}
	c := resetWorkflow{env: target, id: p.id + "-child", queue: uuid.NewString()}
	parent, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: p.id, TaskQueue: p.queue}, "cronParentRaw")
	if err != nil {
		return err
	}
	pr := parent.GetRunID()
	err = p.sendCommands(ctx, pr, &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION, Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
		Namespace: name, WorkflowId: c.id, WorkflowType: &commonpb.WorkflowType{Name: "cronChildRaw"}, TaskQueue: &taskqueuepb.TaskQueue{Name: c.queue}, CronSchedule: schedule, ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_TERMINATE,
	}}})
	if disabled {
		var invalid *serviceerror.InvalidArgument
		if !errors.As(err, &invalid) || !strings.Contains(err.Error(), "cross namespace commands are not allowed") {
			return fmt.Errorf("disabled command: %v", err)
		}
		h, err := p.history(ctx, pr)
		if err != nil {
			return err
		}
		if len(h) != 5 || h[3].GetWorkflowTaskFailedEventAttributes().GetCause() != enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_START_CHILD_EXECUTION_ATTRIBUTES || h[4].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("disabled history %v", h)
		}
		var missing *serviceerror.NotFound
		if _, err := target.Client.DescribeWorkflowExecution(ctx, c.id, ""); !errors.As(err, &missing) {
			return fmt.Errorf("disabled child lookup: %v", err)
		}
		return e.Client.TerminateWorkflow(ctx, p.id, pr, "disabled control")
	}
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
	init := events[4].GetStartChildWorkflowExecutionInitiatedEventAttributes()
	if target != e && (init.GetNamespace() != name || init.GetNamespaceId() != targetID || started.GetNamespace() != name || started.GetNamespaceId() != targetID) {
		return fmt.Errorf("target mismatch %v %v", init, started)
	}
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
	if err := c.completeTask(ctx, second, back != ""); err != nil {
		return fmt.Errorf("second occurrence: %w", err)
	}
	runs := []string{first, second}
	if back != "" {
		h, err := c.history(ctx, second)
		if err != nil {
			return err
		}
		if len(h) != 5 {
			return fmt.Errorf("second history %v", h)
		}
		third := h[4].GetWorkflowExecutionCompletedEventAttributes().GetNewExecutionRunId()
		if third == "" || third == first || third == second {
			return fmt.Errorf("invalid third occurrence %v", h[4])
		}
		if err := e.Cluster.SwapHistory(ctx, back); err != nil {
			return err
		}
		if err := c.completeTask(ctx, third, false); err != nil {
			return fmt.Errorf("third occurrence: %w", err)
		}
		runs = append(runs, third)
	}
	last := runs[len(runs)-1]
	if err := target.Client.TerminateWorkflow(ctx, c.id, last, "stop cron"); err != nil {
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
	if target != e && (end.GetNamespace() != name || end.GetNamespaceId() != targetID) {
		return fmt.Errorf("wrong terminal namespace %v", end)
	}
	if end.GetInitiatedEventId() != 5 || end.GetStartedEventId() != 6 || end.GetWorkflowExecution().GetRunId() != last || end.GetWorkflowExecution().GetWorkflowId() != c.id {
		return fmt.Errorf("terminal notification %v", events[9])
	}
	for i, run := range runs {
		prev := ""
		if i > 0 {
			prev = runs[i-1]
		}
		h, err := c.history(ctx, run)
		if err != nil {
			return err
		}
		if len(h) != 5 || h[1].GetWorkflowTaskScheduledEventAttributes() == nil || h[2].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 2 || h[3].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 3 {
			return fmt.Errorf("unexpected child task sequence %s: %v", run, h)
		}
		a := h[0].GetWorkflowExecutionStartedEventAttributes()
		delay := a.GetFirstWorkflowTaskBackoff().AsDuration()
		if a.GetParentWorkflowNamespace() != e.Namespace || a.GetCronSchedule() != schedule || delay <= 0 || delay > 2*time.Second || a.GetInitiator() != enumspb.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE || a.GetFirstExecutionRunId() != first || a.GetContinuedExecutionRunId() != prev || a.GetParentWorkflowExecution().GetRunId() != pr || a.GetParentInitiatedEventId() != 5 {
			return fmt.Errorf("unexpected child %s start %v", run, a)
		}
		if run != last && h[4].GetWorkflowExecutionCompletedEventAttributes().GetNewExecutionRunId() != runs[i+1] {
			return fmt.Errorf("changed successor of %s: %v", run, h)
		}
		if run == last && h[4].GetWorkflowExecutionTerminatedEventAttributes().GetReason() != "stop cron" {
			return fmt.Errorf("unexpected final history %v", h)
		}
	}
	current, err := target.Client.DescribeWorkflowExecution(ctx, c.id, "")
	if err != nil {
		return err
	}
	info := current.GetWorkflowExecutionInfo()
	if info.GetExecution().GetRunId() != last || info.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED {
		return fmt.Errorf("unexpected current child %v", info)
	}
	return nil
}
