package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	serverenums "go.temporal.io/server/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm/lib/activity"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func promotedTimeout(ctx context.Context, active, standby *restoreCluster, name, namespaceID string, held *failoverActivity, promote func() error) error {
	const interval = 20 * time.Second
	id := "promote-timeout-" + uuid.NewString()
	start, err := active.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{
		Namespace: name, ActivityId: id, RequestId: uuid.NewString(), Identity: held.poll.Identity,
		ActivityType: &common.ActivityType{Name: "promotion"}, TaskQueue: held.poll.TaskQueue,
		StartToCloseTimeout: durationpb.New(interval), ScheduleToCloseTimeout: durationpb.New(5 * time.Minute),
		RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 1}, RequestEagerExecution: true,
	})
	task := start.GetEagerActivityTask()
	if err != nil || task.GetActivityId() != id || task.GetActivityRunId() != start.GetRunId() || task.GetAttempt() != 1 || task.GetStartedTime() == nil || len(task.GetTaskToken()) == 0 {
		return fmt.Errorf("invalid eager start %v: %v", start, err)
	}
	run := uuid.MustParse(start.RunId)
	due := task.StartedTime.AsTime().Add(interval)
	visibility := due.Add(time.Millisecond).Truncate(time.Millisecond)
	query := &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: start.RunId, IncludeOutcome: true}
	if err := awaitRestore(ctx, "replicated running attempt", func(ctx context.Context) error {
		desc, err := standby.workflow.DescribeActivityExecution(ctx, query)
		info := desc.GetInfo()
		if err != nil || info.GetRunId() != start.RunId || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || !proto.Equal(info.GetLastStartedTime(), task.StartedTime) || desc.GetOutcome() != nil {
			return fmt.Errorf("standby start %v: %v", desc, err)
		}
		return nil
	}); err != nil {
		return err
	}
	db := workerCluster{restoreCluster: standby}
	rows, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM timer_tasks WHERE position(convert_to('%s','UTF8') IN data)>0`, run))
	if err != nil {
		return err
	}
	matched := 0
	for _, row := range strings.Fields(rows) {
		data, err := hex.DecodeString(row)
		if err != nil {
			return err
		}
		var timer persistence.TimerTaskInfo
		if err := proto.Unmarshal(data, &timer); err != nil {
			return err
		}
		fmt.Printf("passive timer %v due=%s\n", &timer, due)
		if timer.TaskType == serverenums.TASK_TYPE_CHASM_PURE && timer.GetChasmTaskInfo().GetArchetypeId() == activity.ArchetypeID && timer.NamespaceId == namespaceID && timer.WorkflowId == id && timer.RunId == start.RunId && timer.VisibilityTime.AsTime().Equal(visibility) {
			matched++
		}
	}
	if matched != 1 {
		return fmt.Errorf("expected one passive pure timer for %s at %s, got %d", run, due, matched)
	}
	overdue := os.Getenv("FAILBACK_OVERDUE") == "true"
	if overdue {
		before := map[*restoreCluster]string{}
		for _, cell := range []*restoreCluster{active, standby} {
			before[cell], err = standaloneRows(ctx, "global_"+cell.name, run)
			if err != nil {
				return err
			}
		}
		if !time.Now().Before(due) {
			return fmt.Errorf("missed passive baseline before %s", due)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(due.Add(5 * time.Second))):
		}
		for cell, previous := range before {
			desc, err := cell.workflow.DescribeActivityExecution(ctx, query)
			info := desc.GetInfo()
			if err != nil || info.GetRunId() != start.RunId || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || info.GetCloseTime() != nil || desc.GetOutcome() != nil {
				return fmt.Errorf("premature close on %s: %v: %v", cell.name, desc, err)
			}
			if current, err := standaloneRows(ctx, "global_"+cell.name, run); err != nil || current != previous {
				return fmt.Errorf("overdue rows changed on %s: %v", cell.name, err)
			}
			fmt.Printf("overdue run=%s cell=%s running unchanged after %s\n", run, cell.name, time.Since(due))
		}
	}
	promotion := time.Now()
	if err := promote(); err != nil {
		return err
	}
	if !overdue && !time.Now().Before(due) {
		return fmt.Errorf("promotion missed deadline %s", due)
	}
	want := &failure.Failure{Message: "activity StartToClose timeout", FailureInfo: &failure.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failure.TimeoutFailureInfo{TimeoutType: enums.TIMEOUT_TYPE_START_TO_CLOSE}}}
	check := func(ctx context.Context) error {
		desc, err := standby.workflow.DescribeActivityExecution(ctx, query)
		info, outcome := desc.GetInfo(), desc.GetOutcome()
		if err != nil || info.GetRunId() != start.RunId || info.GetAttempt() != 1 || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_TIMED_OUT || info.GetCloseTime().AsTime().Before(due) || info.GetCloseTime().AsTime().Before(promotion) || outcome.GetRetryState() != enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || !proto.Equal(outcome.GetFailure(), want) {
			return fmt.Errorf("promoted outcome %v: %v", desc, err)
		}
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(metadata,'hex') FROM chasm_node_maps WHERE run_id=decode('%x','hex') AND chasm_path=convert_to('Outcome','UTF8')`, run[:]))
		if err != nil {
			return err
		}
		data, err := hex.DecodeString(row)
		if err != nil {
			return err
		}
		var metadata persistence.ChasmNodeMetadata
		if err := proto.Unmarshal(data, &metadata); err != nil || metadata.GetLastUpdateVersionedTransition().GetNamespaceFailoverVersion() != 2 || metadata.GetLastUpdateVersionedTransition().GetTransitionCount() != 2 {
			return fmt.Errorf("wrong timeout owner %v: %v", &metadata, err)
		}
		fmt.Printf("promoted timeout run=%s due=%s closed=%s transition=%v retry=%s\n", run, due, info.CloseTime.AsTime(), metadata.LastUpdateVersionedTransition, outcome.RetryState)
		return nil
	}
	if err := awaitRestore(ctx, "promoted StartToClose persisted", check); err != nil || !overdue {
		return err
	}
	closed, err := standaloneRows(ctx, "global_"+standby.name, run)
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(12 * time.Second):
	}
	if err := check(ctx); err != nil {
		return err
	}
	if current, err := standaloneRows(ctx, "global_"+standby.name, run); err != nil || closed != current {
		return fmt.Errorf("duplicate timeout write for %s: %v", run, err)
	}
	fmt.Printf("overdue run=%s single outcome stable for 12s\n", run)
	return nil
}
