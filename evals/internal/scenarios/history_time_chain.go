package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func timeChainWorkflow(ctx workflow.Context, kind string, continued bool) (string, error) {
	first := !continued && workflow.GetInfo(ctx).Attempt == 1
	if first && kind == "childRetry" {
		return "", temporal.NewApplicationError("retry child", "TimedRetry")
	}
	delay := 4 * time.Minute
	if first {
		delay = 2 * time.Minute
	}
	if err := workflow.Sleep(ctx, delay); err != nil {
		return "", err
	}
	if first {
		if kind == "retry" {
			return "", temporal.NewApplicationError("retry me", "TimedRetry")
		}
		return "", workflow.NewContinueAsNewError(ctx, timeChainWorkflow, kind, true)
	}
	var result string
	workflow.GetSignalChannel(ctx, finishSignal).Receive(ctx, &result)
	return result, nil
}

func (w *HistoryTimeWrites) chains(ctx context.Context, e *Env, create bool) error {
	svc := e.Client.WorkflowService()
	for _, id := range []string{"continue", "retry"} {
		if create {
			input, err := converter.GetDefaultDataConverter().ToPayloads(id, false)
			if err != nil {
				return err
			}
			req := &wf.StartWorkflowExecutionRequest{Namespace: e.Namespace, WorkflowId: id, RequestId: uuid.NewString(), WorkflowType: &common.WorkflowType{Name: "timeChainWorkflow"}, TaskQueue: &tq.TaskQueue{Name: taskQueue}, WorkflowRunTimeout: durationpb.New(24 * time.Hour), WorkflowTaskTimeout: durationpb.New(10 * time.Second), Input: input, TimeSkippingConfig: &common.TimeSkippingConfig{Enabled: true, FastForwardConfig: &common.FastForwardConfig{Id: "forward", Duration: durationpb.New(30 * time.Minute)}}}
			if id == "retry" {
				req.RetryPolicy = &common.RetryPolicy{MaximumAttempts: 2, InitialInterval: durationpb.New(3 * time.Minute), BackoffCoefficient: 1}
			}
			start, err := svc.StartWorkflowExecution(ctx, req)
			if err != nil {
				return fmt.Errorf("start %s: %w", id, err)
			}
			w.runs[id] = start.RunId
		}
		var target *common.TimeSkippingFastForwardInfo
		if err := eventually(ctx, 20*time.Second, func() error {
			r, err := svc.PollWorkflowExecutionTimeSkipping(ctx, &wf.PollWorkflowExecutionTimeSkippingRequest{Namespace: e.Namespace, WorkflowExecution: &common.WorkflowExecution{WorkflowId: id}, FastForwardId: "forward"})
			if err != nil {
				return err
			}
			target = r.GetFastForwardInfo()
			if !target.GetHasCompleted() || r.GetFastForwardPollingResult() != enums.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED {
				return fmt.Errorf("chain %s poll %v", id, r)
			}
			return nil
		}); err != nil {
			return err
		}
		run := w.runs[id]
		var total time.Duration
		var count int32
		for part := 0; part < 2; part++ {
			if _, err := uuid.Parse(run); err != nil {
				return fmt.Errorf("%s invalid link: %w", id, err)
			}
			row, err := chainSQL(ctx, id, fmt.Sprintf(`SELECT encode(data,'hex') FROM executions WHERE workflow_id=:'wid' AND run_id=uuid_send('%s'::uuid);`, run))
			if err != nil {
				return err
			}
			if !create && row != w.rows[run] {
				return fmt.Errorf("%s row changed after restart", id)
			}
			w.rows[run] = row
			data, err := hex.DecodeString(row)
			if err != nil {
				return err
			}
			var stored persistence.WorkflowExecutionInfo
			if err := proto.Unmarshal(data, &stored); err != nil {
				return err
			}
			ts := stored.GetTimeSkippingInfo()
			desc, err := e.Client.DescribeWorkflowExecution(ctx, id, run)
			if err != nil {
				return err
			}
			view := desc.GetWorkflowExtendedInfo().GetTimeSkippingInfo()
			if !proto.Equal(view.GetEffectiveConfig(), ts.GetConfig()) || !proto.Equal(view.GetFastForwardInfo().GetTargetTime(), target.TargetTime) || view.GetCurrentSessionSkipCount() != ts.GetSessionSkipCount() || ts.GetInitialSkippedDuration().AsDuration() != total || !proto.Equal(ts.GetFastForwardInfo().GetTargetTime(), target.TargetTime) || ts.GetFastForwardInfo().GetHasReached() != (part == 1) || ts.GetConfig().GetEnabled() != (part == 0) {
				return fmt.Errorf("%s part %d state %v describe %v", id, part, ts, view)
			}
			h, err := svc.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: e.Namespace, Execution: &common.WorkflowExecution{WorkflowId: id, RunId: run}})
			if err != nil {
				return err
			}
			events := h.GetHistory().GetEvents()
			if len(events) == 0 {
				return fmt.Errorf("empty %s", id)
			}
			start := events[0].GetWorkflowExecutionStartedEventAttributes()
			prop := start.GetTimeSkippingStatePropagation()
			expectedCount := int32(1)
			if part == 1 {
				expectedCount = 3
				if id == "retry" {
					expectedCount = 4
					if start.GetAttempt() != 2 || start.GetFirstWorkflowTaskBackoff().AsDuration() != 3*time.Minute || len(events) < 2 || !events[1].GetWorkflowExecutionTimeSkippingTransitionedEventAttributes().GetTargetTime().AsTime().Equal(events[0].EventTime.AsTime().Add(3*time.Minute)) {
						return fmt.Errorf("retry backoff %v", events)
					}
				}
			}
			if start.GetFirstExecutionRunId() != w.runs[id] || !start.GetTimeSkippingConfig().GetEnabled() || !proto.Equal(start.GetTimeSkippingConfig().GetFastForwardConfig(), ts.GetConfig().GetFastForwardConfig()) {
				return fmt.Errorf("chain start %v", start)
			}
			if part == 1 && (start.GetContinuedExecutionRunId() != w.runs[id] || prop.GetInitialSkipCount() != count || prop.GetInitialSkippedDuration().AsDuration() != total || !proto.Equal(prop.GetFastForwardTargetTime(), target.TargetTime)) {
				return fmt.Errorf("%s propagation %v", id, start)
			}
			var types []enums.EventType
			var timer int64
			var due time.Time
			fires := 0
			for _, ev := range events {
				types = append(types, ev.EventType)
				if a := ev.GetTimerStartedEventAttributes(); a != nil {
					timer = ev.EventId
					due = ev.EventTime.AsTime().Add(a.GetStartToFireTimeout().AsDuration())
				}
				if a := ev.GetTimerFiredEventAttributes(); a != nil {
					if timer == 0 || a.StartedEventId != timer || ev.EventTime.AsTime().Before(due) {
						return fmt.Errorf("bad timer %v", ev)
					}
					fires++
				}
				if a := ev.GetWorkflowExecutionTimeSkippingTransitionedEventAttributes(); a != nil {
					if timer != 0 && fires == 0 && !a.GetTargetTime().AsTime().Equal(due) {
						return fmt.Errorf("timer skip %v", ev)
					}
					if fires == 1 && (!a.DisabledAfterFastForward || !proto.Equal(a.TargetTime, target.TargetTime)) {
						return fmt.Errorf("final skip %v", ev)
					}
					count++
					total += a.TargetTime.AsTime().Sub(ev.EventTime.AsTime())
				}
			}
			fmt.Println("TIME_CHAIN", id, part, count, types)
			if count != expectedCount || fires != 1 || total != ts.AccumulatedSkippedDuration.AsDuration() || count != ts.SessionSkipCount {
				return fmt.Errorf("%s timer/count/offset mismatch %v", id, ts)
			}
			if part == 0 {
				last := events[len(events)-1]
				run = last.GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId()
				if id == "retry" {
					run = last.GetWorkflowExecutionFailedEventAttributes().GetNewExecutionRunId()
				}
				if run != stored.NewExecutionRunId {
					return fmt.Errorf("bad %s successor", id)
				}
			} else {
				w.runs[id+"-next"] = run
			}
		}
	}
	return nil
}
