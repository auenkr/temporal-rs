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
