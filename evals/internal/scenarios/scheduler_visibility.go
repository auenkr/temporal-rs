package scenarios

import (
	"context"
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/protobuf/proto"
)

func SchedulerVisibility(original string) Scenario {
	return schedulerScenario(original, "scheduler_visibility")
}
func scheduleUserMemo() *commonpb.Payload {
	return &commonpb.Payload{Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte(`"scheduler-owner"`)}
}

func verifyScheduleList(ctx context.Context, env *Env, id string, inv *schedulerpb.InvokerState, owner string) error {
	running := 0
	byWorkflow := make(map[string]int)
	for i, b := range inv.BufferedStarts {
		if b.Completed == nil {
			running++
		}
		byWorkflow[b.WorkflowId] = i
	}
	query := fmt.Sprintf("ScheduleId = '%s' AND TemporalSchedulePaused = true AND ScheduleRunningWorkflowCount = %d AND ScheduleBufferedStartsCount = 0 AND ScheduleNextActionTime > '2000-01-01T00:00:00Z'", id, running)
	deadline := time.Now().Add(30 * time.Second)
	for {
		resp, err := env.Client.WorkflowService().ListSchedules(ctx, &workflowservice.ListSchedulesRequest{Namespace: env.Namespace, Query: query})
		if err != nil {
			return fmt.Errorf("list schedules %s: %w", query, err)
		}
		if len(resp.Schedules) == 1 {
			entry := resp.Schedules[0]
			info := entry.GetInfo()
			if entry.ScheduleId != id || !proto.Equal(entry.GetMemo().GetFields()["team"], scheduleUserMemo()) || !info.GetPaused() || info.GetNotes() != "keep original" || info.GetWorkflowType().GetName() != "waiting" || len(info.GetSpec().GetInterval()) != 1 || info.Spec.Interval[0].GetInterval().AsDuration() != time.Hour || len(info.GetFutureActionTimes()) != 10 || len(info.GetRecentActions()) != 5 {
				return fmt.Errorf("invalid schedule list projection on %s: %v", owner, entry)
			}
			for j, a := range info.RecentActions {
				key := fmt.Sprintf("target-%d", j+1)
				idx, ok := byWorkflow[key]
				if !ok {
					return fmt.Errorf("missing expected workflow %s", key)
				}
				b := inv.BufferedStarts[idx]
				status := enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
				if b.Completed != nil {
					status = b.Completed.Status
				}
				if a.GetStartWorkflowResult().GetRunId() != b.RunId || a.GetStartWorkflowResult().GetWorkflowId() != key || a.StartWorkflowStatus != status || !proto.Equal(a.ScheduleTime, b.ActualTime) || !proto.Equal(a.ActualTime, b.StartTime) {
					return fmt.Errorf("list action %d on %s: got %v want %v", j, owner, a, b)
				}
			}
			fmt.Printf("scheduler visibility on %s: %d running, five recent actions, user memo intact\n", owner, running)
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("scheduler visibility did not match %s on %s: %v", query, owner, resp)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}
