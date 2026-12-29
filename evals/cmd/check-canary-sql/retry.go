package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/jackc/pgx/v5"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	server "go.temporal.io/server/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

func retryRows(ctx context.Context, tx pgx.Tx, dir, stage, ns, run string, shard int32, h *history.History) error {
	rows, err := query[activityRow](ctx, tx, `SELECT shard_id,schedule_id,data FROM activity_info_maps
WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id='parallel-retries'
AND run_id=uuid_send($2::text::uuid) ORDER BY schedule_id LIMIT 4`, ns, run)
	if err != nil || len(rows) != 3 || len(h.Events) != 7 {
		return fmt.Errorf("expected three pending retries, rows=%d: %v", len(rows), err)
	}
	type checkpoint struct {
		ID, Progress             string
		Schedule, Heartbeat, Due int64
		Attempt                  int32
	}
	var saved []checkpoint
	stamped := os.Getenv("CANARY_RETRY_STAMP") == "true"
	tasks := map[int64]int64{}
	for i, lane := range []string{"failure", "timeout", "exhaust"} {
		row := rows[i]
		var a persistence.ActivityInfo
		if err := proto.Unmarshal(row.Data, &a); err != nil {
			return err
		}
		if row.Shard != shard || row.Schedule != int64(5+i) || a.ScheduledEventId != row.Schedule ||
			h.Events[4+i].GetActivityTaskScheduledEventAttributes().GetActivityId() != lane ||
			a.ActivityId != lane || a.ActivityType.GetName() != "RetryProgress" || a.TaskQueue != "sdk-canary" ||
			a.Attempt != 2 || a.StartedEventId != 0 || a.CancelRequested || !a.HasRetryPolicy ||
			!a.ScheduledTime.IsValid() || !a.ScheduledTime.AsTime().After(time.Now()) ||
			!a.LastHeartbeatUpdateTime.IsValid() || a.LastHeartbeatUpdateTime.Seconds <= 0 {
			return fmt.Errorf("wrong retry state %s attempt=%d start=%d due=%v heartbeat=%v", lane, a.Attempt, a.StartedEventId, a.ScheduledTime, a.LastHeartbeatUpdateTime)
		}
		if stamped {
			if a.Stamp != 1 {
				return fmt.Errorf("attempt two stamp=%d", a.Stamp)
			}
			task, err := retryTimer(ctx, tx, shard, ns, run, &a)
			if err != nil {
				return err
			}
			tasks[row.Schedule] = task
		}
		f := a.RetryLastFailure
		if (lane == "failure" && f.GetApplicationFailureInfo().GetType() != "RetryProbe") ||
			(lane != "failure" && f.GetTimeoutFailureInfo().GetTimeoutType() != enum.TIMEOUT_TYPE_HEARTBEAT) {
			return fmt.Errorf("wrong prior failure %s: %v", lane, f)
		}
		var progress string
		values := a.LastHeartbeatDetails.GetPayloads()
		if len(values) != 1 || json.Unmarshal(values[0].Data, &progress) != nil || progress != lane+"/1" {
			return fmt.Errorf("wrong persisted progress %s: %q", lane, progress)
		}
		saved = append(saved, checkpoint{lane, progress, row.Schedule, a.LastHeartbeatUpdateTime.AsTime().UnixNano(), a.ScheduledTime.AsTime().UnixNano(), a.Attempt})
	}
	if stamped {
		data, err := json.Marshal(tasks)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, stage+"-retry-tasks.json"), data, 0600); err != nil {
			return err
		}
	}
	data, err := json.Marshal(saved)
	if err != nil {
		return err
	}
	if stage == "after" {
		before, err := os.ReadFile(filepath.Join(dir, "before-progress.json"))
		if err != nil || string(before) != string(data) {
			return fmt.Errorf("retry progress changed: %v", err)
		}
	}
	fmt.Printf("SQL retry %s %s\n", stage, data)
	return os.WriteFile(filepath.Join(dir, stage+"-progress.json"), data, 0600)
}

func retryTimer(ctx context.Context, tx pgx.Tx, shard int32, ns, run string, a *persistence.ActivityInfo) (int64, error) {
	type row struct {
		ID   int64
		Data []byte
	}
	rows, err := query[row](ctx, tx, `SELECT task_id,data FROM timer_tasks WHERE shard_id=$1 AND position(convert_to($2::text,'UTF8') IN data)>0`, shard, run)
	if err != nil {
		return 0, err
	}
	var found int64
	for _, r := range rows {
		var timer persistence.TimerTaskInfo
		if err := proto.Unmarshal(r.Data, &timer); err != nil {
			return 0, err
		}
		if timer.TaskType != server.TASK_TYPE_ACTIVITY_RETRY_TIMER || timer.EventId != a.ScheduledEventId {
			continue
		}
		if found != 0 || timer.RunId != run || timer.NamespaceId != ns || timer.WorkflowId != "parallel-retries" ||
			timer.TaskId != r.ID || timer.ScheduleAttempt != 2 || timer.Stamp != a.Stamp ||
			timer.VisibilityTime.AsTime().Sub(a.ScheduledTime.AsTime()).Abs() > 2*time.Millisecond {
			return 0, fmt.Errorf("unexpected timer %v", &timer)
		}
		found = r.ID
	}
	if found <= 0 {
		return 0, fmt.Errorf("missing stamped timer %d", a.ScheduledEventId)
	}
	fmt.Printf("retry timer event=%d task=%d stamp=%d\n", a.ScheduledEventId, found, a.Stamp)
	return found, nil
}
