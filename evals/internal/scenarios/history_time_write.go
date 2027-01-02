package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type HistoryTimeWrites struct {
	rows     map[string]string
	runs     map[string]string
	delivery []*retryDelivery
	cron     []*clockCron
	calendar []*calendarChain
}

func (w *HistoryTimeWrites) Write(ctx context.Context, e *Env) error {
	w.rows = map[string]string{}
	w.runs = map[string]string{}
	ids := []string{"waitWorkflow", "timerWorkflow"}
	if os.Getenv("TIME_REBUILD") == "true" {
		ids = append(ids, "pendingTimer", "pendingForward")
	}
	for _, id := range ids {
		req := &wf.StartWorkflowExecutionRequest{Namespace: e.Namespace, WorkflowId: id, RequestId: uuid.NewString(), WorkflowType: &common.WorkflowType{Name: id}, TaskQueue: &tq.TaskQueue{Name: taskQueue}, WorkflowRunTimeout: durationpb.New(24 * time.Hour), WorkflowTaskTimeout: durationpb.New(10 * time.Second), TimeSkippingConfig: &common.TimeSkippingConfig{Enabled: true, FastForwardConfig: &common.FastForwardConfig{Id: "forward", Duration: durationpb.New(30 * time.Minute)}}}
		if id == "pendingForward" {
			req.WorkflowType.Name = "waitWorkflow"
			req.TaskQueue.Name = "unpolled-" + uuid.NewString()
		} else if id != "waitWorkflow" {
			duration := 10 * time.Minute
			if id == "pendingTimer" {
				duration = 40 * time.Minute
				req.WorkflowType.Name = "timerWorkflow"
			}
			input, err := converter.GetDefaultDataConverter().ToPayloads(duration)
			if err != nil {
				return err
			}
			req.Input = input
		}
		started, err := e.Client.WorkflowService().StartWorkflowExecution(ctx, req)
		if err != nil {
			return fmt.Errorf("start %s: %w", id, err)
		}
		w.runs[id] = started.RunId
		if id == "pendingForward" {
			continue
		}
		if id == "timerWorkflow" {
			if err := e.Client.GetWorkflow(ctx, id, started.RunId).Get(ctx, nil); err != nil {
				return fmt.Errorf("timer completion: %w", err)
			}
		}
		if err := w.check(ctx, e, id); err != nil {
			return err
		}
	}
	if os.Getenv("TIME_REBUILD") == "true" {
		if err := w.chains(ctx, e, true); err != nil {
			return err
		}
		if err := w.writeClockChildren(ctx, e); err != nil {
			return err
		}
		if os.Getenv("HISTORY_IMPL") == "go" {
			if err := w.writeClockOptions(ctx, e); err != nil {
				return err
			}
		}
		if err := w.startCalendar(ctx, e); err != nil {
			return err
		}
		if err := w.startRetryDelivery(ctx, e); err != nil {
			return err
		}
		return w.startClockCron(ctx, e)
	}
	return w.chains(ctx, e, true)
}

func (w *HistoryTimeWrites) check(ctx context.Context, e *Env, id string) error {
	svc := e.Client.WorkflowService()
	timer := id == "timerWorkflow"
	var info *common.TimeSkippingFastForwardInfo
	if err := eventually(ctx, 20*time.Second, func() error {
		r, err := svc.PollWorkflowExecutionTimeSkipping(ctx, &wf.PollWorkflowExecutionTimeSkippingRequest{Namespace: e.Namespace, WorkflowExecution: &common.WorkflowExecution{WorkflowId: id}, FastForwardId: "forward"})
		if err != nil {
			return err
		}
		info = r.GetFastForwardInfo()
		if (timer && r.GetFailedReason() != "the execution ended before the fast-forward completed") || info == nil || info.HasCompleted == timer || info.FastForwardId != "forward" || info.FastForwardDuration.AsDuration() != 30*time.Minute || (!timer && r.GetFastForwardPollingResult() != enums.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED) || (timer && r.GetFastForwardPollingResult() != enums.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED) {
			return fmt.Errorf("poll %s %v", id, r)
		}
		return nil
	}); err != nil {
		return err
	}
	row, err := timeRow(ctx, id, info)
	if err != nil {
		return err
	}
	if prev, ok := w.rows[id]; ok && prev != row {
		return fmt.Errorf("%s execution changed during readback", id)
	}
	w.rows[id] = row
	data, err := hex.DecodeString(row)
	if err != nil {
		return err
	}
	var stored persistence.WorkflowExecutionInfo
	if err := proto.Unmarshal(data, &stored); err != nil {
		return err
	}
	ts := stored.GetTimeSkippingInfo()
	desc, err := e.Client.DescribeWorkflowExecution(ctx, id, w.runs[id])
	if err != nil {
		return err
	}
	view := desc.GetWorkflowExtendedInfo().GetTimeSkippingInfo()
	if !proto.Equal(view.GetEffectiveConfig(), ts.Config) || !proto.Equal(view.GetFastForwardInfo(), info) || view.GetCurrentSessionSkipCount() != 1 || view.GetCurrentTime().AsTime().Sub(time.Now().Add(ts.AccumulatedSkippedDuration.AsDuration())).Abs() > 5*time.Second {
		return fmt.Errorf("describe %s %v vs %v", id, view, ts)
	}
	h, err := svc.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: e.Namespace, Execution: &common.WorkflowExecution{WorkflowId: id, RunId: w.runs[id]}})
	if err != nil {
		return err
	}
	var events []enums.EventType
	var started int64
	var due time.Time
	var skips, fires int
	for _, ev := range h.GetHistory().GetEvents() {
		events = append(events, ev.EventType)
		if a := ev.GetTimerStartedEventAttributes(); a != nil {
			started = ev.EventId
			due = ev.EventTime.AsTime().Add(10 * time.Minute)
		}
		if a := ev.GetWorkflowExecutionTimeSkippingTransitionedEventAttributes(); a != nil {
			skips++
			target := info.TargetTime.AsTime()
			if timer {
				target = due
			}
			if !ev.WorkerMayIgnore || !a.TargetTime.AsTime().Equal(target) || a.DisabledAfterFastForward == timer || target.Sub(ev.EventTime.AsTime()) != ts.AccumulatedSkippedDuration.AsDuration() || ts.AccumulatedSkippedDuration.AsDuration() < 9*time.Minute {
				return fmt.Errorf("transition %s %v %v", id, ev, ts)
			}
		}
		if a := ev.GetTimerFiredEventAttributes(); a != nil {
			fires++
			if started == 0 || a.StartedEventId != started || ev.EventTime.AsTime().Before(due) {
				return fmt.Errorf("early or unmatched timer %v", ev)
			}
		}
	}
	if skips != 1 || ts.SessionSkipCount != 1 || ts.GetConfig().GetEnabled() != timer || (timer && fires != 1) || (!timer && fires != 0) {
		return fmt.Errorf("unexpected %s %v %v", id, events, ts)
	}
	fmt.Println("TIME_WRITE", id, events)
	return nil
}

func (w *HistoryTimeWrites) ReadBack(ctx context.Context, e *Env) error {
	for _, id := range []string{"waitWorkflow", "timerWorkflow"} {
		if err := w.check(ctx, e, id); err != nil {
			return err
		}
	}
	return w.chains(ctx, e, false)
}

func (w *HistoryTimeWrites) Finish(ctx context.Context, e *Env) error {
	if os.Getenv("TIME_REBUILD") == "true" {
		return e.Client.TerminateWorkflow(ctx, "pendingTimer", w.runs["pendingTimer"], "replay comparison complete")
	}
	for _, id := range []string{"retry", "continue"} {
		run := w.runs[id+"-next"]
		if err := e.Client.SignalWorkflow(ctx, id, run, finishSignal, "done"); err != nil {
			return err
		}
		var got string
		if err := e.Client.GetWorkflow(ctx, id, run).Get(ctx, &got); err != nil || got != "done" {
			return fmt.Errorf("Go finish %s %q %v", id, got, err)
		}
	}
	if err := e.Client.SignalWorkflow(ctx, "waitWorkflow", w.runs["waitWorkflow"], finishSignal, "done"); err != nil {
		return err
	}
	var result string
	if err := e.Client.GetWorkflow(ctx, "waitWorkflow", w.runs["waitWorkflow"]).Get(ctx, &result); err != nil || result != "done" {
		return fmt.Errorf("Go completion %q %v", result, err)
	}
	return nil
}
