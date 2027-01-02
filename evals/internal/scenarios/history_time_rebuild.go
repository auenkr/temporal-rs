package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	workflow "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	sdk "go.temporal.io/sdk/workflow"
	enums "go.temporal.io/server/api/enums/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func clockParent(ctx sdk.Context, child string) error {
	opts := sdk.ChildWorkflowOptions{WorkflowID: child, WorkflowRunTimeout: 24 * time.Hour}
	if child == "clockQueued" {
		opts.TaskQueue = "unpolled-" + child
	} else if err := sdk.Sleep(ctx, time.Minute); err != nil {
		return err
	}
	if strings.HasPrefix(child, "clockRetry") {
		interval := 20 * time.Minute
		if child == "clockRetryElapsed" {
			interval = 3 * time.Second
		} else if child == "clockRetryExpires" {
			// The child skips about 29 minutes before its first task. A
			// 20-minute retry would exceed its remaining execution lifetime.
			opts.WorkflowExecutionTimeout = 40 * time.Minute
			opts.WorkflowRunTimeout = 40 * time.Minute
		}
		opts.RetryPolicy = &temporal.RetryPolicy{InitialInterval: interval, BackoffCoefficient: 1, MaximumAttempts: 2}
		return sdk.ExecuteChildWorkflow(sdk.WithChildOptions(ctx, opts), timeChainWorkflow, "childRetry", false).Get(ctx, nil)
	}
	return sdk.ExecuteChildWorkflow(sdk.WithChildOptions(ctx, opts), timerWorkflow, 40*time.Minute).Get(ctx, nil)
}

// Each writer creates its own parent and child histories. Repair twice
// after replacement and twice more after restoring the original writer.
func (w *HistoryTimeWrites) writeClockChildren(ctx context.Context, e *Env) error {
	svc := e.Client.WorkflowService()
	for _, child := range []string{"clockOverdue", "clockOffset", "clockQueued", "clockRetryPending", "clockRetryElapsed", "clockRetryExpires"} {
		input, err := converter.GetDefaultDataConverter().ToPayloads(child)
		if err != nil {
			return err
		}
		window := 30 * time.Minute
		if child == "clockOverdue" {
			window = time.Minute + 10*time.Second
		}
		parent := "parent-" + child
		start, err := svc.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
			Namespace: e.Namespace, WorkflowId: parent, RequestId: uuid.NewString(), Input: input,
			WorkflowType: &common.WorkflowType{Name: "clockParent"}, TaskQueue: &tq.TaskQueue{Name: taskQueue},
			WorkflowRunTimeout: durationpb.New(24 * time.Hour), WorkflowTaskTimeout: durationpb.New(10 * time.Second),
			TimeSkippingConfig: &common.TimeSkippingConfig{Enabled: true, DisablePropagation: child == "clockOffset",
				FastForwardConfig: &common.FastForwardConfig{Id: "child", Duration: durationpb.New(window), EnableFastForwardPropagation: true}},
		})
		if err != nil {
			return err
		}
		w.runs[parent] = start.RunId
		err = eventually(ctx, 25*time.Second, func() error {
			r, err := svc.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: e.Namespace, Execution: &common.WorkflowExecution{WorkflowId: child}})
			events := r.GetHistory().GetEvents()
			if err != nil || len(events) == 0 || (len(events) < 2 && child != "clockRetryPending") {
				return fmt.Errorf("waiting for %s: %v", child, err)
			}
			first := events[0].GetWorkflowExecutionStartedEventAttributes()
			last := events[len(events)-1]
			switch child {
			case "clockRetryExpires":
				failure := last.GetWorkflowExecutionFailedEventAttributes()
				if failure.GetRetryState() != api.RETRY_STATE_TIMEOUT || failure.GetNewExecutionRunId() != "" || first.GetAttempt() != 1 {
					return fmt.Errorf("waiting for expired retry %v", events)
				}
			case "clockRetryPending", "clockRetryElapsed":
				if first.GetAttempt() != 2 || first.GetInitiator() != api.CONTINUE_AS_NEW_INITIATOR_RETRY ||
					first.GetContinuedExecutionRunId() != first.GetFirstExecutionRunId() ||
					(child == "clockRetryPending" && len(events) != 1) ||
					(child == "clockRetryElapsed" && last.GetTimerStartedEventAttributes() == nil) {
					return fmt.Errorf("waiting for retry %s: %v", child, events)
				}
				prev, err := svc.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: e.Namespace, Execution: &common.WorkflowExecution{WorkflowId: child, RunId: first.FirstExecutionRunId}})
				prior := prev.GetHistory().GetEvents()
				if err != nil || len(prior) < 2 {
					return fmt.Errorf("reading predecessor %s: %v", child, err)
				}
				next := prior[len(prior)-1].GetWorkflowExecutionFailedEventAttributes().GetNewExecutionRunId()
				if next == "" || next != first.GetOriginalExecutionRunId() {
					return fmt.Errorf("missing retry link %s: %v", child, prior)
				}
				w.runs[child+"-next"] = next
			case "clockOverdue":
				prop := first.GetTimeSkippingStatePropagation()
				if !events[1].GetWorkflowExecutionTimeSkippingTransitionedEventAttributes().GetDisabledAfterFastForward() ||
					last.GetTimerStartedEventAttributes() == nil ||
					time.Now().Add(prop.GetInitialSkippedDuration().AsDuration()).Before(prop.GetFastForwardTargetTime().AsTime()) {
					return fmt.Errorf("waiting for inherited deadline %v", events)
				}
			case "clockOffset":
				if last.GetTimerStartedEventAttributes() == nil {
					return fmt.Errorf("waiting for offset timer %v", events)
				}
			case "clockQueued":
				if !events[1].GetWorkflowExecutionTimeSkippingTransitionedEventAttributes().GetDisabledAfterFastForward() ||
					last.GetWorkflowTaskScheduledEventAttributes() == nil {
					return fmt.Errorf("waiting for child schedule %v", events)
				}
			}
			w.runs[child] = first.GetFirstExecutionRunId()
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// Use Go to author real options events. The Rust live options RPC is separate.
func (w *HistoryTimeWrites) writeClockOptions(ctx context.Context, e *Env) error {
	svc := e.Client.WorkflowService()
	for _, wid := range []string{"clockReplace", "clockClear"} {
		start, err := svc.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
			Namespace: e.Namespace, WorkflowId: wid, RequestId: uuid.NewString(),
			WorkflowType: &common.WorkflowType{Name: "waitWorkflow"}, TaskQueue: &tq.TaskQueue{Name: taskQueue},
			WorkflowRunTimeout: durationpb.New(24 * time.Hour), WorkflowTaskTimeout: durationpb.New(10 * time.Second),
		})
		if err != nil {
			return err
		}
		w.runs[wid] = start.RunId
		ex := &common.WorkflowExecution{WorkflowId: wid, RunId: start.RunId}
		if err := eventually(ctx, 15*time.Second, func() error {
			r, err := svc.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: e.Namespace, Execution: ex})
			if err != nil || len(r.GetHistory().GetEvents()) != 4 || r.History.Events[3].GetWorkflowTaskCompletedEventAttributes() == nil {
				return fmt.Errorf("waiting for idle workflow %s: %v", wid, err)
			}
			return nil
		}); err != nil {
			return err
		}
		for _, session := range []string{"first", "second"} {
			config := &common.TimeSkippingConfig{Enabled: true, FastForwardConfig: &common.FastForwardConfig{Id: session, Duration: durationpb.New(5 * time.Minute)}}
			if session == "second" && wid == "clockClear" {
				config = nil
			}
			_, err := svc.UpdateWorkflowExecutionOptions(ctx, &wf.UpdateWorkflowExecutionOptionsRequest{
				Namespace: e.Namespace, WorkflowExecution: ex, Identity: "clock-rebuild",
				UpdateMask:               &fieldmaskpb.FieldMask{Paths: []string{"time_skipping_config"}},
				WorkflowExecutionOptions: &workflow.WorkflowExecutionOptions{TimeSkippingConfig: config},
			})
			if err != nil {
				return fmt.Errorf("config %s %s: %w", wid, session, err)
			}
			if config != nil {
				r, err := svc.PollWorkflowExecutionTimeSkipping(ctx, &wf.PollWorkflowExecutionTimeSkippingRequest{Namespace: e.Namespace, WorkflowExecution: &common.WorkflowExecution{WorkflowId: wid}, FastForwardId: session})
				if err != nil || !r.GetFastForwardInfo().GetHasCompleted() {
					return fmt.Errorf("config %s %s: %v %v", wid, session, r, err)
				}
			}
		}
	}
	return nil
}

func (w *HistoryTimeWrites) Rebuild(ctx context.Context, e *Env) error {
	svc := e.Client.WorkflowService()
	ns, err := svc.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: e.Namespace})
	if err != nil {
		return err
	}
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	id := ns.NamespaceInfo.Id
	if err := w.repairClockCron(ctx, e, id, h.NewHistoryServiceClient(conn)); err != nil {
		return err
	}
	if err := w.verifyRetryDelivery(ctx, e, id, h.NewHistoryServiceClient(conn)); err != nil {
		return err
	}
	if err := w.verifyClockCron(ctx, e, id); err != nil {
		return err
	}
	if err := w.verifyCalendar(ctx, e, id); err != nil {
		return err
	}
	cases := []string{"waitWorkflow", "timerWorkflow", "pendingTimer", "pendingForward", "continue", "continue-next", "retry", "retry-next"}
	cases = append(cases, "clockOverdue", "clockOffset", "clockQueued")
	cases = append(cases, "clockRetryPending", "clockRetryPending-next", "clockRetryElapsed", "clockRetryElapsed-next", "clockRetryExpires")
	if w.runs["clockReplace"] != "" {
		cases = append(cases, "clockReplace", "clockClear")
	}
	for _, key := range cases {
		wid := strings.TrimSuffix(key, "-next")
		inherited := key != wid
		var count int32 = 1
		switch key {
		case "pendingForward", "clockClear", "clockOffset":
			count = 0
		case "continue-next":
			count = 3
		case "retry-next":
			count = 4
		}
		run := e.Client.GetWorkflow(ctx, wid, w.runs[key])
		ex := &common.WorkflowExecution{WorkflowId: wid, RunId: run.GetRunID()}
		req := &wf.GetWorkflowExecutionHistoryRequest{Namespace: e.Namespace, Execution: ex}
		history, err := svc.GetWorkflowExecutionHistory(ctx, req)
		if err != nil || len(history.GetNextPageToken()) != 0 {
			return fmt.Errorf("initial history: %v", err)
		}
		events := history.History.Events
		child := w.runs["parent-"+wid] != ""
		if child {
			first := events[0].GetWorkflowExecutionStartedEventAttributes()
			parent := first.GetParentWorkflowExecution()
			if parent.GetWorkflowId() != "parent-"+wid || parent.GetRunId() != w.runs["parent-"+wid] {
				return fmt.Errorf("wrong parent for %s: %v", wid, parent)
			}
			pr, err := svc.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: e.Namespace, Execution: parent})
			if err != nil || len(pr.GetNextPageToken()) != 0 {
				return fmt.Errorf("parent history %s: %v", wid, err)
			}
			initiated, started := 0, 0
			for _, event := range pr.GetHistory().GetEvents() {
				if a := event.GetStartChildWorkflowExecutionInitiatedEventAttributes(); a != nil {
					initiated++
					if a.WorkflowId != wid || event.EventId != first.ParentInitiatedEventId || (!inherited && !proto.Equal(a.TimeSkippingStatePropagation, first.TimeSkippingStatePropagation)) ||
						!proto.Equal(a.GetTimeSkippingConfig().GetFastForwardConfig(), first.GetTimeSkippingConfig().GetFastForwardConfig()) {
						return fmt.Errorf("child clock changed during transfer %s: %v -> %v", wid, a, first)
					}
				}
				if a := event.GetChildWorkflowExecutionStartedEventAttributes(); a != nil {
					started++
					if a.WorkflowExecution.GetWorkflowId() != wid || a.WorkflowExecution.GetRunId() != w.runs[wid] || a.InitiatedEventId != first.ParentInitiatedEventId {
						return fmt.Errorf("wrong child link %s: %v", wid, a)
					}
				}
			}
			rows, err := repairRows(ctx, id, run, `SELECT count(*) FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid'`)
			wantRows := "1"
			if w.runs[wid+"-next"] != "" {
				wantRows = "2"
			}
			if err != nil || rows != wantRows || initiated != 1 || started != 1 || first.GetTimeSkippingConfig().GetEnabled() {
				return fmt.Errorf("child %s rows=%s initiated=%d started=%d start=%v err=%v", wid, rows, initiated, started, first, err)
			}
			if inherited {
				prior, err := readRepair(ctx, id, e.Client.GetWorkflow(ctx, wid, w.runs[wid]))
				prop := first.GetTimeSkippingStatePropagation()
				if err != nil || prior.info.NewExecutionRunId != ex.RunId || first.GetContinuedExecutionRunId() != w.runs[wid] ||
					!proto.Equal(prop.GetInitialSkippedDuration(), prior.info.TimeSkippingInfo.GetAccumulatedSkippedDuration()) ||
					!proto.Equal(prop.GetFastForwardTargetTime(), prior.info.TimeSkippingInfo.GetFastForwardInfo().GetTargetTime()) ||
					events[0].EventTime.AsTime().Before(prop.GetFastForwardTargetTime().AsTime()) {
					return fmt.Errorf("invalid child retry snapshot %s: %v %v", wid, first, err)
				}
			} else if wid != "clockOffset" && !proto.Equal(events[1].GetWorkflowExecutionTimeSkippingTransitionedEventAttributes().GetTargetTime(), first.GetTimeSkippingStatePropagation().GetFastForwardTargetTime()) {
				return fmt.Errorf("wrong inherited skip target %s", wid)
			}
		}
		if strings.HasPrefix(key, "clock") && !child {
			if len(events) != 7+int(count) || !events[4].GetWorkflowExecutionOptionsUpdatedEventAttributes().GetTimeSkippingConfigUpdated() ||
				events[5].GetWorkflowExecutionTimeSkippingTransitionedEventAttributes() == nil || !events[6].GetWorkflowExecutionOptionsUpdatedEventAttributes().GetTimeSkippingConfigUpdated() ||
				(count == 1 && events[7].GetWorkflowExecutionTimeSkippingTransitionedEventAttributes() == nil) {
				return fmt.Errorf("unexpected clock events %v", events)
			}
			fmt.Printf("TIME_OPTIONS %s first=%v second=%v\n", key, events[4].GetWorkflowExecutionOptionsUpdatedEventAttributes().GetTimeSkippingConfig(), events[6].GetWorkflowExecutionOptionsUpdatedEventAttributes().GetTimeSkippingConfig())
		}
		before, err := readRepair(ctx, id, run)
		if err != nil {
			return err
		}
		for pass := 1; pass <= 2; pass++ {
			maxID, err := chainSQL(ctx, wid, "SELECT coalesce(max(task_id),0) FROM timer_tasks WHERE position(convert_to(:'wid','UTF8') IN data)>0")
			if err != nil {
				return err
			}
			start := time.Now()
			_, err = h.NewHistoryServiceClient(conn).RebuildMutableState(ctx, &h.RebuildMutableStateRequest{NamespaceId: id, Execution: ex})
			if err != nil {
				return fmt.Errorf("rebuild %s: %w", wid, err)
			}
			after, err := readRepair(ctx, id, run)
			if err != nil {
				return err
			}
			a, b := before.info.TimeSkippingInfo, after.info.TimeSkippingInfo
			target := b.GetFastForwardInfo().GetTargetTime().AsTime().Add(-30 * time.Minute)
			valid := !target.Before(start.Add(-time.Second)) && !target.After(time.Now().Add(time.Second))
			if child {
				first := events[0].GetWorkflowExecutionStartedEventAttributes()
				prop := first.GetTimeSkippingStatePropagation()
				valid = after.info.ParentRunId == w.runs["parent-"+wid] && after.info.ParentWorkflowId == "parent-"+wid &&
					after.info.ParentInitiatedId == first.GetParentInitiatedEventId() && after.info.FirstExecutionRunId == w.runs[wid] &&
					prop != nil && ((!inherited && prop.InitialSkipCount == 0) || (inherited && prop.InitialSkipCount == 1 && b.GetFastForwardInfo().GetHasReached())) && proto.Equal(prop.InitialSkippedDuration, b.GetInitialSkippedDuration()) &&
					proto.Equal(prop.FastForwardTargetTime, b.GetFastForwardInfo().GetTargetTime()) &&
					(wid == "clockQueued" || prop.InitialSkippedDuration.AsDuration() > 50*time.Second) &&
					(wid != "clockOffset" || (b.GetConfig() == nil && b.GetFastForwardInfo() == nil))
			} else if inherited {
				first := events[0].GetWorkflowExecutionStartedEventAttributes()
				prop := first.GetTimeSkippingStatePropagation()
				valid = first.GetContinuedExecutionRunId() == w.runs[wid] && after.info.FirstExecutionRunId == w.runs[wid] &&
					proto.Equal(prop.GetInitialSkippedDuration(), b.InitialSkippedDuration) && proto.Equal(prop.GetFastForwardTargetTime(), b.GetFastForwardInfo().GetTargetTime())
			} else if key == "clockClear" {
				valid = b.GetConfig() == nil && b.GetFastForwardInfo() == nil && b.GetAccumulatedSkippedDuration().AsDuration() > 4*time.Minute
			} else if key == "clockReplace" {
				first := events[5].GetWorkflowExecutionTimeSkippingTransitionedEventAttributes()
				offset := first.TargetTime.AsTime().Sub(events[5].EventTime.AsTime())
				base := b.GetFastForwardInfo().GetTargetTime().AsTime().Add(-5 * time.Minute).Add(-offset)
				valid = !base.Before(start.Add(-time.Second)) && !base.After(time.Now().Add(time.Second)) && b.GetAccumulatedSkippedDuration().AsDuration() > 9*time.Minute
			}
			if after.version != before.version+1 || after.next != before.next || !proto.Equal(before.info.VersionHistories, after.info.VersionHistories) ||
				!proto.Equal(a.GetConfig(), b.GetConfig()) || !proto.Equal(a.GetAccumulatedSkippedDuration(), b.GetAccumulatedSkippedDuration()) ||
				a.GetFastForwardInfo().GetHasReached() != b.GetFastForwardInfo().GetHasReached() || b.GetSessionSkipCount() != count ||
				!valid {
				return fmt.Errorf("replay %s next=%d/%d version=%d/%d clock=%v -> %v", wid, before.next, after.next, before.version, after.version, a, b)
			}
			current, err := svc.GetWorkflowExecutionHistory(ctx, req)
			if err != nil || !proto.Equal(history.History, current.GetHistory()) {
				return fmt.Errorf("changed events %s: %v", wid, err)
			}
			rows, err := chainSQL(ctx, wid, "SELECT encode(data,'hex') FROM timer_tasks WHERE task_id>"+maxID+" AND position(convert_to(:'wid','UTF8') IN data)>0")
			if err != nil {
				return err
			}
			var tasks []string
			user, forward, backoff := 0, 0, 0
			for _, raw := range strings.Fields(rows) {
				data, err := hex.DecodeString(raw)
				var task p.TimerTaskInfo
				if err != nil || proto.Unmarshal(data, &task) != nil || task.RunId != ex.RunId {
					return fmt.Errorf("invalid timer task %s", wid)
				}
				tasks = append(tasks, task.TaskType.String())
				if task.TaskType == enums.TASK_TYPE_WORKFLOW_BACKOFF_TIMER {
					backoff++
					due := events[0].EventTime.AsTime().Add(20 * time.Minute).Add(-b.AccumulatedSkippedDuration.AsDuration())
					if task.WorkflowBackoffType != enums.WORKFLOW_BACKOFF_TYPE_RETRY || !task.GetVisibilityTime().AsTime().Equal(due.Add(time.Millisecond).Truncate(time.Millisecond)) {
						return fmt.Errorf("child retry timer %v expected %v", &task, due)
					}
				}
				if task.TaskType == enums.TASK_TYPE_USER_TIMER {
					user++
					if child {
						timer := events[len(events)-1]
						due := timer.EventTime.AsTime().Add(timer.GetTimerStartedEventAttributes().GetStartToFireTimeout().AsDuration()).Add(-b.AccumulatedSkippedDuration.AsDuration())
						if !task.GetVisibilityTime().AsTime().Equal(due.Add(time.Millisecond).Truncate(time.Millisecond)) {
							return fmt.Errorf("child timer %v expected %v", &task, due)
						}
					}
				}
				if task.TaskType == enums.TASK_TYPE_TIMESKIPPING_TIMER {
					forward++
					// The shard key generator adds one persistence tick before truncating.
					due := b.FastForwardInfo.TargetTime.AsTime().Add(time.Millisecond).Truncate(time.Millisecond)
					if !proto.Equal(task.GetVersionedTransition(), b.FastForwardInfoLastUpdateVersionedTransition) || !task.GetVisibilityTime().AsTime().Equal(due) {
						return fmt.Errorf("forward timer disagrees with clock %v %v", &task, b)
					}
				}
			}
			slices.Sort(tasks)
			wantUser := wid == "pendingTimer" || wid == "clockOverdue" || wid == "clockOffset" || key == "clockRetryElapsed-next"
			// Full refresh and timeout restart both regenerate start tasks.
			// Both rows must point at the same run and physical deadline.
			wantBackoff := 0
			if key == "clockRetryPending-next" {
				wantBackoff = 2
			}
			wantForward := wid == "pendingForward"
			if (wantUser && user != 1) || (!wantUser && user != 0) ||
				backoff != wantBackoff ||
				(wantForward && forward != 1) || (!wantForward && forward != 0) {
				return fmt.Errorf("unexpected timers %s %v", wid, tasks)
			}
			fmt.Printf("TIME_REBUILD %s pass=%d next=%d count=%d reached=%t stamp=%v tasks=%v\n", key, pass, after.next, b.SessionSkipCount, b.GetFastForwardInfo().GetHasReached(), b.FastForwardInfoLastUpdateVersionedTransition.GetTransitionCount(), tasks)
			before = after
		}
	}
	return nil
}
