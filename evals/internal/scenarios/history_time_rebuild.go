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
	tq "go.temporal.io/api/taskqueue/v1"
	workflow "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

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
	cases := []string{"waitWorkflow", "timerWorkflow", "pendingTimer", "pendingForward", "continue", "continue-next", "retry", "retry-next"}
	if w.runs["clockReplace"] != "" {
		cases = append(cases, "clockReplace", "clockClear")
	}
	for _, key := range cases {
		wid := strings.TrimSuffix(key, "-next")
		inherited := key != wid
		var count int32 = 1
		switch key {
		case "pendingForward", "clockClear":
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
		if strings.HasPrefix(key, "clock") {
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
			if inherited {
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
			user, forward := 0, 0
			for _, raw := range strings.Fields(rows) {
				data, err := hex.DecodeString(raw)
				var task p.TimerTaskInfo
				if err != nil || proto.Unmarshal(data, &task) != nil || task.RunId != ex.RunId {
					return fmt.Errorf("invalid timer task %s", wid)
				}
				tasks = append(tasks, task.TaskType.String())
				if task.TaskType == enums.TASK_TYPE_USER_TIMER {
					user++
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
			if (wid == "pendingTimer" && user != 1) || (wid != "pendingTimer" && user != 0) ||
				(wid == "pendingForward" && forward != 1) || (wid != "pendingForward" && forward != 0) {
				return fmt.Errorf("unexpected timers %s %v", wid, tasks)
			}
			fmt.Printf("TIME_REBUILD %s pass=%d next=%d count=%d reached=%t stamp=%v tasks=%v\n", key, pass, after.next, b.SessionSkipCount, b.GetFastForwardInfo().GetHasReached(), b.FastForwardInfoLastUpdateVersionedTransition.GetTransitionCount(), tasks)
			before = after
		}
	}
	return nil
}
