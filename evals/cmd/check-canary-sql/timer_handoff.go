package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/jackc/pgx/v5"
	history "go.temporal.io/api/history/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

type timerRow struct {
	Shard int32
	ID    string
	Data  []byte
}

func readTimers(ctx context.Context, tx pgx.Tx, ns, run string) ([]timerRow, error) {
	return query[timerRow](ctx, tx, `SELECT shard_id,timer_id,data FROM timer_info_maps
WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id='timer-timeout'
AND run_id=uuid_send($2::text::uuid) LIMIT 3`, ns, run)
}

func verifyTimers(dir, stage string, shard int32, h *history.History, rows []timerRow) error {
	if len(h.Events) != 12 || len(rows) != 2 {
		return fmt.Errorf("expected two pending timers after event 12")
	}
	expiries := map[string]int64{}
	for _, row := range rows {
		var info persistence.TimerInfo
		if row.Shard != shard || row.ID == "" || proto.Unmarshal(row.Data, &info) != nil || info.TimerId != row.ID ||
			info.StartedEventId < 11 || info.StartedEventId > 12 || info.ExpiryTime.CheckValid() != nil {
			return fmt.Errorf("invalid timer row %s", row.ID)
		}
		event := h.Events[info.StartedEventId-1]
		a := event.GetTimerStartedEventAttributes()
		delay := map[int64]time.Duration{11: 3 * time.Minute, 12: time.Minute}[info.StartedEventId]
		due := stage == "stopped" && info.StartedEventId == 12
		if a.GetTimerId() != row.ID || a.GetStartToFireTimeout().AsDuration() != delay ||
			!info.ExpiryTime.AsTime().Equal(event.EventTime.AsTime().Add(delay)) || info.ExpiryTime.AsTime().After(time.Now()) == due {
			return fmt.Errorf("timer %s no longer pending at original deadline", row.ID)
		}
		expiries[row.ID] = info.ExpiryTime.AsTime().UnixNano()
	}
	if len(expiries) != 2 {
		return fmt.Errorf("duplicate pending timer")
	}
	data, err := json.Marshal(expiries)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, stage+"-deadlines.json"), data, 0600)
}

func closedTimers(ctx context.Context, dir, run string, s *snapshot) error {
	var p openProof
	stage := "after"
	if os.Getenv("CANARY_TIMER_EXPIRY") == "true" {
		stage = "stopped"
	}
	if err := read(dir, "live/timer-timeout-"+stage+"-sql.json", &p); err != nil {
		return err
	}
	if p.Run != run || p.Next != 13 || p.Namespace != s.Namespace || p.Shard != s.Current[0].Shard || p.Branch != s.Nodes[run][0].Branch {
		return fmt.Errorf("timer branch changed")
	}
	return inspect(ctx, os.Getenv("DBNAME"), func(tx pgx.Tx) error {
		rows, err := readTimers(ctx, tx, s.Namespace, run)
		if err != nil {
			return err
		}
		if len(rows) != 0 {
			return fmt.Errorf("pending timers after completion")
		}
		fmt.Printf("timer branch=%s next=13 pending=2/2/0\n", p.Branch)
		return nil
	})
}
