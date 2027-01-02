package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	h "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const deliveryBackoff = 32 * time.Second

func deliveryChild(ctx workflow.Context) (int32, error) {
	attempt := workflow.GetInfo(ctx).Attempt
	if attempt == 1 {
		return 0, temporal.NewApplicationError("retry once", "TimedRetry")
	}
	return attempt, nil
}

func deliveryParent(ctx workflow.Context, child string) (int32, error) {
	ctx = workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID: child, WorkflowRunTimeout: time.Hour, ParentClosePolicy: api.PARENT_CLOSE_POLICY_TERMINATE,
		RetryPolicy: &temporal.RetryPolicy{InitialInterval: deliveryBackoff, BackoffCoefficient: 1, MaximumAttempts: 2},
	})
	var attempt int32
	err := workflow.ExecuteChildWorkflow(ctx, deliveryChild).Get(ctx, &attempt)
	return attempt, err
}

type retryDelivery struct {
	parent, child *common.WorkflowExecution
	first         string
	due           time.Time
	offset        time.Duration
	expires       bool
	parentHistory *history.History
	childHistory  *history.History
}

func deliveryHistory(ctx context.Context, e *Env, ex *common.WorkflowExecution) (*history.History, error) {
	r, err := e.Client.WorkflowService().GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: e.Namespace, Execution: ex})
	if err != nil || len(r.GetNextPageToken()) != 0 || len(r.GetHistory().GetEvents()) == 0 {
		return nil, fmt.Errorf("reading delivery history %v: %v", ex, err)
	}
	return r.History, nil
}

func (w *HistoryTimeWrites) startRetryDelivery(ctx context.Context, e *Env) error {
	for _, name := range []string{"deliverySuccess", "deliveryExpiry"} {
		input, err := converter.GetDefaultDataConverter().ToPayloads(name)
		if err != nil {
			return err
		}
		timeout := time.Hour
		if name == "deliveryExpiry" {
			timeout = 18 * time.Second
		}
		start, err := e.Client.WorkflowService().StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
			Namespace: e.Namespace, WorkflowId: "parent-" + name, RequestId: uuid.NewString(), Input: input,
			WorkflowType: &common.WorkflowType{Name: "deliveryParent"}, TaskQueue: &tq.TaskQueue{Name: taskQueue},
			WorkflowRunTimeout: durationpb.New(timeout), WorkflowTaskTimeout: durationpb.New(5 * time.Second),
			TimeSkippingConfig: &common.TimeSkippingConfig{Enabled: true, FastForwardConfig: &common.FastForwardConfig{
				Id: "delivery", Duration: durationpb.New(12 * time.Second), EnableFastForwardPropagation: true}},
		})
		if err != nil {
			return err
		}
		d := &retryDelivery{parent: &common.WorkflowExecution{WorkflowId: "parent-" + name, RunId: start.RunId}, child: &common.WorkflowExecution{WorkflowId: name}, expires: name == "deliveryExpiry"}
		if err := eventually(ctx, 10*time.Second, func() error {
			r, err := deliveryHistory(ctx, e, d.child)
			if err != nil {
				return err
			}
			a := r.Events[0].GetWorkflowExecutionStartedEventAttributes()
			prop := a.GetTimeSkippingStatePropagation()
			if len(r.Events) != 1 || a.GetAttempt() != 2 || a.GetInitiator() != api.CONTINUE_AS_NEW_INITIATOR_RETRY ||
				a.GetFirstWorkflowTaskBackoff().AsDuration() != deliveryBackoff || prop.GetInitialSkipCount() != 1 || !proto.Equal(a.GetParentWorkflowExecution(), d.parent) {
				return fmt.Errorf("waiting for pending %s: %v", name, r)
			}
			d.offset = prop.GetInitialSkippedDuration().AsDuration()
			d.due = r.Events[0].EventTime.AsTime().Add(deliveryBackoff - d.offset)
			d.first = a.FirstExecutionRunId
			d.child.RunId = a.OriginalExecutionRunId
			if d.offset <= 0 || d.first == "" || d.child.RunId == "" || d.first != a.ContinuedExecutionRunId || d.first == d.child.RunId {
				return fmt.Errorf("invalid retry ancestry %v", a)
			}
			return nil
		}); err != nil {
			return err
		}
		w.delivery = append(w.delivery, d)
	}
	return nil
}

// The replacement repairs both successors before delivery. The original
// owner subsequently reads the same closed histories after a second swap.
func (w *HistoryTimeWrites) verifyRetryDelivery(ctx context.Context, e *Env, ns string, svc h.HistoryServiceClient) error {
	for _, d := range w.delivery {
		if d.childHistory != nil {
			continue
		}
		for pass := 0; pass < 2; pass++ {
			if _, err := svc.RebuildMutableState(ctx, &h.RebuildMutableStateRequest{NamespaceId: ns, Execution: d.child}); err != nil {
				return fmt.Errorf("repair delivery %v: %w", d.child, err)
			}
			r, err := deliveryHistory(ctx, e, d.child)
			if err != nil || len(r.Events) != 1 || time.Until(d.due) < 5*time.Second {
				return fmt.Errorf("expected pending retry after repair %v due %v: %v %v", d.child, d.due, r, err)
			}
		}
	}
	for _, d := range w.delivery {
		if d.childHistory == nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Until(d.due.Add(2 * time.Second))):
			}
		}
		if err := eventually(ctx, 12*time.Second, func() error { return d.check(ctx, e, ns) }); err != nil {
			return fmt.Errorf("delivery %v: %w", d.child, err)
		}
	}
	return nil
}

func (d *retryDelivery) check(ctx context.Context, e *Env, ns string) error {
	child, err := deliveryHistory(ctx, e, d.child)
	if err != nil {
		return err
	}
	parent, err := deliveryHistory(ctx, e, d.parent)
	if err != nil {
		return err
	}
	if d.childHistory != nil && (!proto.Equal(d.childHistory, child) || !proto.Equal(d.parentHistory, parent)) {
		return fmt.Errorf("closed histories changed after restart")
	}
	initiated, started, completed := 0, 0, 0
	for _, event := range parent.Events {
		if a := event.GetStartChildWorkflowExecutionInitiatedEventAttributes(); a != nil && a.WorkflowId == d.child.WorkflowId {
			initiated++
		}
		if a := event.GetChildWorkflowExecutionStartedEventAttributes(); a != nil && a.WorkflowExecution.GetRunId() == d.first {
			started++
		}
		if a := event.GetChildWorkflowExecutionCompletedEventAttributes(); a != nil && proto.Equal(a.WorkflowExecution, d.child) {
			completed++
		}
	}
	last := parent.Events[len(parent.Events)-1]
	if initiated != 1 || started != 1 {
		return fmt.Errorf("invalid child links %v", parent)
	}
	if d.expires {
		if len(child.Events) != 2 || child.Events[1].GetWorkflowExecutionTerminatedEventAttributes() == nil ||
			!child.Events[1].EventTime.AsTime().Add(-d.offset).Before(d.due) || completed != 0 || last.GetWorkflowExecutionTimedOutEventAttributes() == nil ||
			last.EventTime.AsTime().Before(parent.Events[0].EventTime.AsTime().Add(18*time.Second)) {
			return fmt.Errorf("expected parent timeout during backoff: %v %v", parent, child)
		}
	} else {
		var result int32
		if len(child.Events) != 5 || child.Events[1].GetWorkflowTaskScheduledEventAttributes() == nil ||
			child.Events[1].EventTime.AsTime().Add(-d.offset).Before(d.due) || child.Events[2].GetWorkflowTaskStartedEventAttributes() == nil ||
			child.Events[3].GetWorkflowTaskCompletedEventAttributes() == nil || child.Events[4].GetWorkflowExecutionCompletedEventAttributes() == nil || completed != 1 ||
			converter.GetDefaultDataConverter().FromPayloads(last.GetWorkflowExecutionCompletedEventAttributes().GetResult(), &result) != nil || result != 2 {
			return fmt.Errorf("expected one on-time attempt and parent result 2, due %v: %v %v", d.due, parent, child)
		}
	}
	run := e.Client.GetWorkflow(ctx, d.child.WorkflowId, d.child.RunId)
	rows, err := repairRows(ctx, ns, run, `SELECT count(*) FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid'`)
	if err != nil || rows != "2" {
		return fmt.Errorf("child execution rows %s: %v", rows, err)
	}
	d.childHistory, d.parentHistory = child, parent
	fmt.Printf("TIME_DELIVERY %s events=%d completions=%d parent=%s\n", d.child.WorkflowId, len(child.Events), completed, last.EventType)
	return nil
}
