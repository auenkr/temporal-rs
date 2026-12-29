package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
)

func checkTimer(dir string) error {
	arm := filepath.Base(dir)
	live := os.Getenv("CANARY_TIMER_HANDOFF") == "true"
	kind, alternate := "TimerTimeout", "rrrr"
	if live {
		kind, alternate = "TimerHandoff", "grgg"
	}
	if (arm != "gggg" && arm != alternate) || os.Getenv("DBNAME") != "canary_"+arm || os.Getenv("VISIBILITY_DBNAME") != "canary_visibility_"+arm {
		return fmt.Errorf("wrong timer database")
	}
	var peers map[string]struct{ Namespace string }
	if err := read(dir, "before.json", &peers); err != nil {
		return err
	}
	var p struct{ Run string }
	if err := read(dir, "timer.json", &p); err != nil {
		return err
	}
	if err := uuid.Validate(p.Run); err != nil {
		return err
	}
	var h history.History
	if err := read(dir, p.Run+".json", &h); err != nil {
		return err
	}
	l := &ledger{peers["frontend"].Namespace, map[string]run{p.Run: {"timer-timeout", kind, enum.WORKFLOW_EXECUTION_STATUS_COMPLETED, h.Events}}}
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
		if err := closedTimers(ctx, dir, p.Run, s); err != nil {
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
