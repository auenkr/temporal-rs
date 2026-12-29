package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

func checkActivities(dir, manifest, workflowID, kind string) error {
	arm := filepath.Base(dir)
	live := os.Getenv("CANARY_WINDOW_HISTORY") == "true"
	alternate := "rrrr"
	if live || kind == "RetryHandoff" {
		alternate = "grgg"
	}
	if (arm != "gggg" && arm != alternate) || os.Getenv("DBNAME") != "canary_"+arm || os.Getenv("VISIBILITY_DBNAME") != "canary_visibility_"+arm {
		return fmt.Errorf("wrong activity database")
	}
	var peers map[string]struct{ Namespace string }
	if err := read(dir, "before.json", &peers); err != nil {
		return err
	}
	var p struct{ Run string }
	if err := read(dir, manifest, &p); err != nil {
		return err
	}
	if err := uuid.Validate(p.Run); err != nil {
		return err
	}
	var h history.History
	if err := read(dir, p.Run+".json", &h); err != nil {
		return err
	}
	l := &ledger{peers["frontend"].Namespace, map[string]run{p.Run: {workflowID, kind, enum.WORKFLOW_EXECUTION_STATUS_COMPLETED, h.Events}}}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s, err := collect(ctx, l)
	if err != nil {
		return err
	}
	validate := func() error {
		return validateClosed(l, s, 1, func(run) string { return "sdk-canary" }, false)
	}
	if err := validate(); err != nil {
		return err
	}
	if live {
		var held openProof
		stage := "after"
		if os.Getenv("CANARY_WINDOW_SUBMIT") == "true" {
			stage = "submitted"
		}
		if err := read(dir, "live/activity-window-"+stage+"-sql.json", &held); err != nil {
			return err
		}
		if held.Run != p.Run || held.Namespace != s.Namespace || held.Shard != s.Current[0].Shard || held.Branch != s.Nodes[p.Run][0].Branch {
			return fmt.Errorf("window branch changed")
		}
		if err := inspect(ctx, os.Getenv("DBNAME"), func(tx pgx.Tx) error {
			rows, err := windowRows(ctx, tx, s.Namespace, p.Run)
			if err != nil || len(rows) != 0 {
				return fmt.Errorf("remaining window activities=%d: %v", len(rows), err)
			}
			return nil
		}); err != nil {
			return err
		}
		fmt.Printf("branch=%s pending=25/25/0\n", held.Branch)
	}
	if kind == "RetryHandoff" {
		var held openProof
		if err := read(dir, "live/parallel-retries-after-sql.json", &held); err != nil {
			return err
		}
		if held.Run != p.Run || held.Namespace != s.Namespace || held.Shard != s.Current[0].Shard || held.Branch != s.Nodes[p.Run][0].Branch {
			return fmt.Errorf("retry branch changed")
		}
	}
	if kind == "ParallelRetries" || kind == "RetryHandoff" {
		if err := inspect(ctx, os.Getenv("DBNAME"), func(tx pgx.Tx) error {
			var count int
			if err := tx.QueryRow(ctx, `SELECT count(*) FROM activity_info_maps WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id=$2 AND run_id=uuid_send($3::text::uuid)`, s.Namespace, workflowID, p.Run).Scan(&count); err != nil {
				return err
			}
			if count != 0 {
				return fmt.Errorf("remaining activities %d", count)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	s.Current[0].ID = uuid.Nil.String()
	if err := validate(); err == nil || err.Error() != "current "+uuid.Nil.String() {
		return fmt.Errorf("stale pointer control: %v", err)
	}
	fmt.Printf("%s SQL run=%s events=%d current=1 visibility=1 stale=rejected\n", arm, p.Run, len(h.Events))
	return nil
}

func windowRows(ctx context.Context, tx pgx.Tx, ns, run string) ([]activityRow, error) {
	return query[activityRow](ctx, tx, `SELECT shard_id,schedule_id,data FROM activity_info_maps
WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id='activity-window'
AND run_id=uuid_send($2::text::uuid) ORDER BY schedule_id LIMIT 26`, ns, run)
}

func verifyWindow(dir, stage string, p openProof, h *history.History, rows []activityRow) error {
	var callbacks map[string]string
	if err := read(dir, "callbacks.json", &callbacks); err != nil {
		return err
	}
	loss := os.Getenv("CANARY_WINDOW_LOSS") == "true"
	length, offset := 29, 0
	if loss {
		length, offset = 35, 1
		if len(h.Events) != length || h.Events[29].GetActivityTaskStartedEventAttributes().GetScheduledEventId() != 5 ||
			h.Events[30].GetActivityTaskCompletedEventAttributes().GetScheduledEventId() != 5 ||
			h.Events[30].GetActivityTaskCompletedEventAttributes().GetStartedEventId() != 30 {
			return fmt.Errorf("missing committed first completion")
		}
	}
	if len(rows) != 25 || len(callbacks) != 25 || len(h.Events) != length || p.Next != int64(length+1) {
		return fmt.Errorf("held window rows=%d callbacks=%d next=%d", len(rows), len(callbacks), p.Next)
	}
	var proof []pendingProof
	for i, row := range rows {
		id := fmt.Sprintf("echo-%03d", i+offset)
		schedule := 5 + i + offset
		if loss && i == 24 {
			schedule = 35
		}
		a := h.Events[schedule-1].GetActivityTaskScheduledEventAttributes()
		var info persistence.ActivityInfo
		if row.Schedule != int64(schedule) || row.Shard != p.Shard || a.GetActivityId() != id || callbacks[id] != p.Run ||
			proto.Unmarshal(row.Data, &info) != nil || info.ScheduledEventId != row.Schedule || info.ActivityId != id ||
			info.ActivityType.GetName() != "WindowEcho" || info.TaskQueue != "sdk-canary" || !info.HasRetryPolicy ||
			info.Attempt != 1 || info.StartedEventId != -124 || !info.StartedTime.IsValid() || info.StartedTime.Seconds <= 0 ||
			info.RequestId == "" || info.StartedIdentity == "" || info.CancelRequested {
			return fmt.Errorf("invalid held start %s schedule=%d started=%d attempt=%d", id, row.Schedule, info.StartedEventId, info.Attempt)
		}
		proof = append(proof, pendingProof{id, info.ActivityType.Name, info.TaskQueue, info.RequestId, info.StartedIdentity,
			row.Schedule, info.StartedEventId, info.StartedTime.AsTime().UnixNano(), info.Attempt})
	}
	data, err := json.Marshal(proof)
	if err != nil {
		return err
	}
	if stage != "before" {
		raw, err := os.ReadFile(filepath.Join(dir, "before-starts.json"))
		if err != nil || string(raw) != string(data) {
			return fmt.Errorf("changed activity starts: %v", err)
		}
	}
	return os.WriteFile(filepath.Join(dir, stage+"-starts.json"), data, 0600)
}
