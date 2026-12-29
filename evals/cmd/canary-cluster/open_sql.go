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
	if os.Getenv("CANARY_RETRY_HISTORY") == "true" || os.Getenv("CANARY_WINDOW_HISTORY") == "true" {
		return runOpenSQL(ctx, dir, id, stage)
	}
	if os.Getenv("CANARY_SIGNAL_HISTORY") == "true" {
		for _, name := range []string{"signal-parent", "signal-child"} {
			if err := runOpenSQL(ctx, dir, name, stage); err != nil {
				return err
			}
		}
		return nil
	}
	if os.Getenv("CANARY_POLICY_HISTORY") == "true" {
		names := []string{"policy-parent", "policy-default", "policy-terminate", "policy-cancel", "policy-abandon"}
		if os.Getenv("CANARY_POLICY_CHILDREN") == "11" {
			for i := 2; i <= 8; i++ {
				names = append(names, fmt.Sprintf("policy-abandon-%d", i))
			}
		}
		for _, name := range names {
			if err := runOpenSQL(ctx, dir, name, stage); err != nil {
				return err
			}
		}
		return nil
	}
	if os.Getenv("CANARY_CHILD_HISTORY") == "true" {
		for _, name := range []string{"cancel-parent", "cancel-control", "cancel-context", "cancel-external", "cancel-activity"} {
			if err := runOpenSQL(ctx, dir, name, stage); err != nil {
				return err
			}
		}
		return nil
	}
	if os.Getenv("CANARY_TIMER_HANDOFF") != "true" && os.Getenv("CANARY_OPEN_SQL") != "true" && os.Getenv("CANARY_RESET_HANDOFF") != "true" && os.Getenv("CANARY_LOCAL_HISTORY") != "true" {
		return nil
	}
	return runOpenSQL(ctx, dir, id, stage)
}

func runOpenSQL(ctx context.Context, dir, id, stage string) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "../bin/check-canary-sql", dir, id, stage)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("open SQL %s %s: %w", id, stage, err)
	}
	return nil
}
