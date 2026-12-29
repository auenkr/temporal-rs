package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// StopService has waited for a clean exit. No start is allowed until the
// original short deadline has passed and the stopped SQL snapshot is saved.
func waitForExpiry(ctx context.Context, c *cluster.Cluster, dir, id string) error {
	stopped := time.Now().UnixNano()
	if id != "timer-timeout" || c.PIDs()["history"] != 0 {
		return fmt.Errorf("expected stopped History")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "before-deadlines.json"))
	if err != nil {
		return err
	}
	var deadlines map[string]int64
	if json.Unmarshal(raw, &deadlines) != nil || len(deadlines) != 2 {
		return fmt.Errorf("missing original timer deadlines")
	}
	var short, long int64
	for _, deadline := range deadlines {
		if short == 0 || deadline < short {
			short = deadline
		}
		if deadline > long {
			long = deadline
		}
	}
	if stopped >= short {
		return fmt.Errorf("short timer already due on exit")
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(time.Unix(0, short).Add(time.Second))):
	}
	sample := time.Now().UnixNano()
	if sample <= short || c.PIDs()["history"] != 0 {
		return fmt.Errorf("deadline did not pass while stopped")
	}
	if err := openSQL(ctx, dir, id, "stopped"); err != nil {
		return err
	}
	checked := time.Now().UnixNano()
	if checked >= long || c.PIDs()["history"] != 0 {
		return fmt.Errorf("long deadline reached or History restarted early")
	}
	proof, err := json.Marshal(map[string]int64{"stopped": stopped, "sample": sample, "checked": checked})
	if err != nil {
		return err
	}
	fmt.Printf("History down stopped=%d short=%d sample=%d checked=%d long=%d\n", stopped, short, sample, checked, long)
	return os.WriteFile(filepath.Join(dir, "outage.json"), proof, 0600)
}
