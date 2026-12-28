package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	serverenums "go.temporal.io/server/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	activity "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"google.golang.org/protobuf/proto"
)

func checkPickupTimers(ctx context.Context, cell *restoreCluster, query *wf.DescribeActivityExecutionRequest, due time.Time) error {
	db := &workerCluster{restoreCluster: cell}
	run := uuid.MustParse(query.RunId)
	row, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(metadata,'hex') FROM chasm_node_maps WHERE run_id=decode('%x','hex') AND octet_length(chasm_path)=0`, run[:]))
	if err != nil {
		return err
	}
	blob, err := hex.DecodeString(row)
	var root persistence.ChasmNodeMetadata
	if err != nil || len(blob) == 0 || proto.Unmarshal(blob, &root) != nil {
		return fmt.Errorf("missing persisted activity root")
	}
	logical := 0
	for _, task := range root.GetComponentAttributes().GetPureTasks() {
		if task.GetTypeId() != chasm.GenerateTypeID("activity.scheduleToStartTimer") {
			continue
		}
		var timer activity.ScheduleToStartTimeoutTask
		if proto.Unmarshal(task.GetData().GetData(), &timer) != nil || timer.GetStamp() != 1 || !task.GetScheduledTime().AsTime().Equal(due) || task.GetPhysicalTaskStatus() != 1 {
			return fmt.Errorf("wrong persisted pickup stamp, deadline or physical status")
		}
		logical++
	}
	rows, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM timer_tasks WHERE position(convert_to('%s','UTF8') IN data)>0`, run.String()))
	if err != nil {
		return err
	}
	physical := 0
	physicalDue := due.Add(time.Millisecond).Truncate(time.Millisecond)
	for _, row := range strings.Fields(rows) {
		blob, err := hex.DecodeString(row)
		var task persistence.TimerTaskInfo
		if err != nil || proto.Unmarshal(blob, &task) != nil {
			return fmt.Errorf("invalid persisted timer")
		}
		if task.GetTaskType() == serverenums.TASK_TYPE_CHASM_PURE && task.GetRunId() == query.RunId && task.GetWorkflowId() == query.ActivityId && task.GetChasmTaskInfo().GetArchetypeId() == chasm.GenerateTypeID("activity.activity") {
			if !task.GetVisibilityTime().AsTime().Equal(physicalDue) {
				return fmt.Errorf("pickup physical deadline drift=%s", task.GetVisibilityTime().AsTime().Sub(physicalDue))
			}
			physical++
		}
	}
	if logical != 1 || physical != 1 {
		return fmt.Errorf("pickup timers logical=%d physical=%d", logical, physical)
	}
	return nil
}

func swapWaitingActivity(ctx context.Context, cell *restoreCluster, query *wf.DescribeActivityExecutionRequest, due time.Time, window time.Duration) error {
	owner, next := os.Getenv("RESTORE_RUST_PEERS"), "history"
	from, to := os.Getenv("GO_SERVER"), os.Getenv("RUST_SERVER")
	if owner == "history" {
		from, to, next = to, from, "go"
	} else if owner != "go" {
		return fmt.Errorf("unexpected pickup owner %q", owner)
	}
	check := func(binary string) error {
		want, err := os.Stat(binary)
		if err != nil {
			return err
		}
		got, err := os.Stat(fmt.Sprintf("/proc/%d/exe", cell.peers[0].Process.Pid))
		if err != nil || !os.SameFile(got, want) {
			return fmt.Errorf("unexpected pickup History executable: %v", err)
		}
		return nil
	}
	if err := check(from); err != nil {
		return err
	}
	oldPID := cell.peers[0].Process.Pid
	peerPID := cell.peers[1].Process.Pid
	if err := stopRestoreServer(cell.peers[0]); err != nil {
		return err
	}
	cell.peers[0] = nil
	if err := checkPickupTimers(ctx, cell, query, due); err != nil {
		return err
	}
	overdue := os.Getenv("PICKUP_OVERDUE") == "true"
	if overdue {
		run := uuid.MustParse(query.RunId)
		before, err := standaloneRows(ctx, "global_active", run)
		if err != nil || !time.Now().Before(due) {
			return fmt.Errorf("missing pre-expiry stopped snapshot: %v", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(due.Add(pickupOverdueMargin))):
		}
		after, err := standaloneRows(ctx, "global_active", run)
		if err != nil || after != before {
			return fmt.Errorf("waiting activity changed during downtime: %v", err)
		}
		if err := checkPickupTimers(ctx, cell, query, due); err != nil {
			return err
		}
	}
	var err error
	cell.peers[0], err = cell.launch(ctx, to, "pickup-replacement", "history")
	if err != nil {
		return err
	}
	if overdue {
		if err := awaitRestoreFor(ctx, 45*time.Second, "overdue replacement ready", func(call context.Context) error {
			resp, err := cell.workflow.DescribeActivityExecution(call, query)
			if err != nil || resp.GetInfo().GetRunId() != query.RunId {
				return fmt.Errorf("replacement missing original run: %v", err)
			}
			return nil
		}); err != nil {
			return err
		}
		if err := check(to); err != nil {
			return err
		}
		if cell.peers[0].Process.Pid == oldPID || cell.peers[1].Process.Pid != peerPID {
			return fmt.Errorf("unexpected replacement PIDs")
		}
		fmt.Printf("pickup-overdue=%s->%s matching=1 stamp=1 physical=1 rows=unchanged\n", owner, next)
		return nil
	}
	if err := awaitRestoreFor(ctx, time.Until(due), "replacement saw waiting activity", func(call context.Context) error {
		resp, err := cell.workflow.DescribeActivityExecution(call, query)
		info := resp.GetInfo()
		if err != nil || info.GetRunId() != query.RunId || info.GetAttempt() != 1 || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_SCHEDULED || info.GetLastStartedTime() != nil || info.GetScheduleToStartTimeout().AsDuration() != window || !info.GetScheduleTime().AsTime().Add(window).Equal(due) || resp.GetOutcome() != nil {
			return fmt.Errorf("replacement lost waiting activity: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := check(to); err != nil {
		return err
	}
	if err := checkPickupTimers(ctx, cell, query, due); err != nil {
		return err
	}
	if !time.Now().Before(due) {
		return fmt.Errorf("pickup deadline passed before replacement verification")
	}
	fmt.Printf("pickup-swap=%s->%s stamp=1 physical=1 deadline=preserved\n", owner, next)
	return nil
}
