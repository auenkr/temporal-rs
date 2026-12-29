package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"time"
)

// The SDK is blocked on .resume for both reads. Keep its process and
// environment independent of the SQL checker.
func openSQL(ctx context.Context, dir, id, stage string) error {
	if os.Getenv("CANARY_TIMER_HANDOFF") != "true" && os.Getenv("CANARY_OPEN_SQL") != "true" && os.Getenv("CANARY_RESET_HANDOFF") != "true" && os.Getenv("CANARY_LOCAL_HISTORY") != "true" {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "../bin/check-canary-sql", dir, id, stage)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("open SQL %s %s: %w", id, stage, err)
	}
	return nil
}
