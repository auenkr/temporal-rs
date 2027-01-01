package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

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
	for _, wid := range []string{"waitWorkflow", "timerWorkflow", "pendingTimer", "pendingForward"} {
		var count int32 = 1
		if wid == "pendingForward" {
			count = 0
		}
		run := e.Client.GetWorkflow(ctx, wid, w.runs[wid])
		ex := &common.WorkflowExecution{WorkflowId: wid, RunId: run.GetRunID()}
		req := &wf.GetWorkflowExecutionHistoryRequest{Namespace: e.Namespace, Execution: ex}
		history, err := svc.GetWorkflowExecutionHistory(ctx, req)
		if err != nil || len(history.GetNextPageToken()) != 0 {
			return fmt.Errorf("initial history: %v", err)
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
			if after.version != before.version+1 || after.next != before.next || !proto.Equal(before.info.VersionHistories, after.info.VersionHistories) ||
				!proto.Equal(a.GetConfig(), b.GetConfig()) || !proto.Equal(a.GetAccumulatedSkippedDuration(), b.GetAccumulatedSkippedDuration()) ||
				a.GetFastForwardInfo().GetHasReached() != b.GetFastForwardInfo().GetHasReached() || b.GetSessionSkipCount() != count ||
				target.Before(start.Add(-time.Second)) || target.After(time.Now().Add(time.Second)) {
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
			fmt.Printf("TIME_REBUILD %s pass=%d next=%d count=%d reached=%t stamp=%v tasks=%v\n", wid, pass, after.next, b.SessionSkipCount, b.FastForwardInfo.HasReached, b.FastForwardInfoLastUpdateVersionedTransition.GetTransitionCount(), tasks)
			before = after
		}
	}
	return nil
}
