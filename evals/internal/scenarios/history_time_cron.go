package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	h "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const childSchedule = "@every 40s"

func cronClockChild(ctx workflow.Context, name string) (string, error) {
	// Keep the second cron tick open until the driver observes its first task.
	if workflow.HasLastCompletionResult(ctx) || (workflow.GetInfo(ctx).Attempt == 1 && workflow.GetLastError(ctx) != nil) {
		workflow.GetSignalChannel(ctx, "hold").Receive(ctx, nil)
	}
	if name == "tickFailure" {
		return "", temporal.NewApplicationError("retry before next tick", "TickFailure")
	}
	return "first tick", nil
}

func cronClockParent(ctx workflow.Context, name string) error {
	opts := workflow.ChildWorkflowOptions{
		WorkflowID: name, CronSchedule: childSchedule, ParentClosePolicy: api.PARENT_CLOSE_POLICY_TERMINATE,
		WorkflowRunTimeout: time.Minute, WorkflowExecutionTimeout: 4 * time.Minute,
	}
	if name == "tickFailure" {
		opts.RetryPolicy = &temporal.RetryPolicy{InitialInterval: 3 * time.Second, BackoffCoefficient: 1, MaximumAttempts: 2}
	}
	return workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, opts), cronClockChild, name).Get(ctx, nil)
}

type clockCron struct {
	parent, first, next *common.WorkflowExecution
	offset              time.Duration
	target              time.Time
}

func (w *HistoryTimeWrites) startClockCron(ctx context.Context, e *Env) error {
	for _, name := range []string{"tickSuccess", "tickFailure", "tickExpiry"} {
		input, err := converter.GetDefaultDataConverter().ToPayloads(name)
		if err != nil {
			return err
		}
		timeout := time.Hour
		if name == "tickExpiry" {
			timeout = 18 * time.Second
		}
		start, err := e.Client.WorkflowService().StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
			Namespace: e.Namespace, WorkflowId: "parent-" + name, RequestId: uuid.NewString(), Input: input,
			WorkflowType: &common.WorkflowType{Name: "cronClockParent"}, TaskQueue: &tq.TaskQueue{Name: taskQueue},
			WorkflowRunTimeout: durationpb.New(timeout), WorkflowTaskTimeout: durationpb.New(5 * time.Second),
			TimeSkippingConfig: &common.TimeSkippingConfig{Enabled: true, FastForwardConfig: &common.FastForwardConfig{
				Id: "tick", Duration: durationpb.New(16 * time.Second), EnableFastForwardPropagation: true}},
		})
		if err != nil {
			return err
		}
		c := &clockCron{parent: &common.WorkflowExecution{WorkflowId: "parent-" + name, RunId: start.RunId}, first: &common.WorkflowExecution{WorkflowId: name}}
		if err := eventually(ctx, 10*time.Second, func() error {
			r, err := deliveryHistory(ctx, e, c.first)
			if err != nil {
				return err
			}
			a := r.Events[0].GetWorkflowExecutionStartedEventAttributes()
			if len(r.Events) != 2 || a.GetCronSchedule() != childSchedule || a.GetInitiator() != api.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE ||
				a.GetFirstWorkflowTaskBackoff().AsDuration() != 40*time.Second || !proto.Equal(a.GetParentWorkflowExecution(), c.parent) {
				return fmt.Errorf("waiting for cron start %s: %v", name, r)
			}
			skip := r.Events[1].GetWorkflowExecutionTimeSkippingTransitionedEventAttributes()
			c.target = a.GetTimeSkippingStatePropagation().GetFastForwardTargetTime().AsTime()
			c.offset = c.target.Sub(r.Events[1].EventTime.AsTime())
			if !skip.GetDisabledAfterFastForward() || !skip.GetTargetTime().AsTime().Equal(c.target) || c.offset <= 0 || a.FirstExecutionRunId == "" {
				return fmt.Errorf("invalid inherited tick target %v", r)
			}
			c.first.RunId = a.FirstExecutionRunId
			return nil
		}); err != nil {
			return err
		}
		w.cron = append(w.cron, c)
	}
	return nil
}

func (w *HistoryTimeWrites) repairClockCron(ctx context.Context, e *Env, ns string, svc h.HistoryServiceClient) error {
	for _, c := range w.cron {
		ex, size := c.first, 2
		if c.next != nil {
			if c.first.WorkflowId == "tickExpiry" {
				continue
			}
			ex, size = c.next, 1
		}
		before, err := deliveryHistory(ctx, e, ex)
		if err != nil || len(before.Events) != size {
			return fmt.Errorf("expected pending cron %v: %v %v", ex, err, before)
		}
		for pass := 0; pass < 2; pass++ {
			if _, err := svc.RebuildMutableState(ctx, &h.RebuildMutableStateRequest{NamespaceId: ns, Execution: ex}); err != nil {
				return fmt.Errorf("repair cron %v: %w", ex, err)
			}
			after, err := deliveryHistory(ctx, e, ex)
			if err != nil || !proto.Equal(before, after) {
				return fmt.Errorf("cron history changed %v: %v %v", ex, err, after)
			}
			row, err := readRepair(ctx, ns, e.Client.GetWorkflow(ctx, ex.WorkflowId, ex.RunId))
			if err != nil {
				return err
			}
			ts := row.info.TimeSkippingInfo
			if row.info.FirstExecutionRunId != c.first.RunId || row.info.ParentRunId != c.parent.RunId || ts.GetSessionSkipCount() != 1 ||
				!ts.GetFastForwardInfo().GetHasReached() || !ts.GetFastForwardInfo().GetTargetTime().AsTime().Equal(c.target) || ts.GetAccumulatedSkippedDuration().AsDuration() != c.offset {
				return fmt.Errorf("cron clock changed %v: %v", ex, ts)
			}
		}
	}
	return nil
}

func (c *clockCron) successor(ctx context.Context, e *Env, prev *common.WorkflowExecution, retry bool) (*common.WorkflowExecution, error) {
	r, err := deliveryHistory(ctx, e, prev)
	if err != nil {
		return nil, err
	}
	start := r.Events[0].GetWorkflowExecutionStartedEventAttributes()
	index := 1
	if prev == c.first {
		index++
	}
	due := r.Events[0].EventTime.AsTime().Add(start.FirstWorkflowTaskBackoff.AsDuration())
	if len(r.Events) != index+4 || r.Events[index].GetWorkflowTaskScheduledEventAttributes() == nil || r.Events[index].EventTime.AsTime().Before(due) {
		return nil, fmt.Errorf("expected one on-time tick %v due %v: %v", prev, due, r)
	}
	last := r.Events[len(r.Events)-1]
	next := &common.WorkflowExecution{WorkflowId: prev.WorkflowId, RunId: last.GetWorkflowExecutionCompletedEventAttributes().GetNewExecutionRunId()}
	if prev.WorkflowId == "tickFailure" {
		failure := last.GetWorkflowExecutionFailedEventAttributes()
		want := api.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED
		if retry {
			want = api.RETRY_STATE_IN_PROGRESS
		}
		if failure.GetRetryState() != want {
			return nil, fmt.Errorf("retry precedence %v", last)
		}
		next.RunId = failure.NewExecutionRunId
	}
	if next.RunId == "" || next.RunId == prev.RunId || next.RunId == c.first.RunId {
		return nil, fmt.Errorf("invalid cron link %v", last)
	}
	s, err := deliveryHistory(ctx, e, next)
	if err != nil {
		return nil, err
	}
	a := s.Events[0].GetWorkflowExecutionStartedEventAttributes()
	p := a.GetTimeSkippingStatePropagation()
	if a.GetFirstExecutionRunId() != c.first.RunId || a.GetContinuedExecutionRunId() != prev.RunId || a.GetCronSchedule() != childSchedule ||
		!proto.Equal(a.GetParentWorkflowExecution(), c.parent) || p.GetInitialSkippedDuration().AsDuration() != c.offset || p.GetInitialSkipCount() != 1 || !p.GetFastForwardTargetTime().AsTime().Equal(c.target) {
		return nil, fmt.Errorf("invalid cron successor %v", a)
	}
	backoff := a.FirstWorkflowTaskBackoff.AsDuration()
	if retry {
		if a.Initiator != api.CONTINUE_AS_NEW_INITIATOR_RETRY || a.Attempt != 2 || backoff != 3*time.Second {
			return nil, fmt.Errorf("expected retry before cron %v", a)
		}
	} else {
		// @every rounds down the previous execution time to a second,
		// then Temporal rounds the delay up to whole seconds.
		delta := s.Events[0].EventTime.AsTime().Add(backoff).Sub(due.Truncate(time.Second).Add(40 * time.Second))
		if a.Initiator != api.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE || a.Attempt != 1 || delta < -time.Millisecond || delta > time.Second+100*time.Millisecond ||
			(prev.WorkflowId == "tickFailure") != (a.ContinuedFailure != nil) || (prev.WorkflowId == "tickSuccess") != (a.LastCompletionResult != nil) {
			return nil, fmt.Errorf("invalid next tick delta=%v %v", delta, a)
		}
	}
	return next, nil
}

func (w *HistoryTimeWrites) verifyClockCron(ctx context.Context, e *Env, ns string) error {
	for _, c := range w.cron {
		name := c.first.WorkflowId
		if c.next == nil {
			if name == "tickExpiry" {
				parent, err := deliveryHistory(ctx, e, c.parent)
				if err != nil || parent.Events[len(parent.Events)-1].GetWorkflowExecutionTimedOutEventAttributes() == nil {
					return fmt.Errorf("expected parent timeout %v %v", parent, err)
				}
				child, err := deliveryHistory(ctx, e, c.first)
				if err != nil || len(child.Events) != 3 || child.Events[2].GetWorkflowExecutionTerminatedEventAttributes() == nil || !child.Events[2].EventTime.AsTime().Before(child.Events[0].EventTime.AsTime().Add(40*time.Second)) {
					return fmt.Errorf("expected termination before first tick %v %v", child, err)
				}
				c.next = c.first
				fmt.Println("TIME_CRON tickExpiry parent=timeout tasks=0")
				continue
			}
			prev := c.first
			var err error
			if name == "tickFailure" {
				prev, err = c.successor(ctx, e, prev, true)
				if err != nil {
					return err
				}
			}
			c.next, err = c.successor(ctx, e, prev, false)
			if err != nil {
				return err
			}
			fmt.Printf("TIME_CRON %s retry=%t next=cron\n", name, prev != c.first)
			continue
		}
		if name == "tickExpiry" {
			continue
		}
		if err := eventually(ctx, 45*time.Second, func() error {
			r, err := deliveryHistory(ctx, e, c.next)
			if err != nil || len(r.Events) != 4 || r.Events[3].GetWorkflowTaskCompletedEventAttributes() == nil {
				return fmt.Errorf("waiting for second tick %v %v", r, err)
			}
			due := r.Events[0].EventTime.AsTime().Add(r.Events[0].GetWorkflowExecutionStartedEventAttributes().FirstWorkflowTaskBackoff.AsDuration())
			if r.Events[1].GetWorkflowTaskScheduledEventAttributes() == nil || r.Events[1].EventTime.AsTime().Before(due) {
				return fmt.Errorf("early second tick %v", r)
			}
			return nil
		}); err != nil {
			return err
		}
		if err := e.Client.TerminateWorkflow(ctx, name, c.next.RunId, "stop bounded cron comparison"); err != nil {
			return err
		}
		if err := eventually(ctx, 10*time.Second, func() error {
			parent, err := deliveryHistory(ctx, e, c.parent)
			if err != nil {
				return err
			}
			started, terminated := 0, 0
			for _, event := range parent.Events {
				if a := event.GetChildWorkflowExecutionStartedEventAttributes(); a != nil && proto.Equal(a.WorkflowExecution, c.first) {
					started++
				}
				if a := event.GetChildWorkflowExecutionTerminatedEventAttributes(); a != nil && proto.Equal(a.WorkflowExecution, c.next) {
					terminated++
				}
			}
			if started != 1 || terminated != 1 || parent.Events[len(parent.Events)-1].GetWorkflowExecutionFailedEventAttributes() == nil {
				return fmt.Errorf("expected terminal notification %v", parent)
			}
			return nil
		}); err != nil {
			return err
		}
		rows, err := repairRows(ctx, ns, e.Client.GetWorkflow(ctx, name, c.next.RunId), `SELECT count(*) FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid'`)
		want := "2"
		if name == "tickFailure" {
			want = "3"
		}
		if err != nil || rows != want {
			return fmt.Errorf("cron execution rows %s %v", rows, err)
		}
		fmt.Printf("TIME_CRON %s runs=%s parent=failed terminations=1\n", name, rows)
	}
	return nil
}
