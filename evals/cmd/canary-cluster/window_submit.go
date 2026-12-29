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

// Keep the ready ledger intact for SQL. Only this separate marker releases
// the held callbacks before the replacement process is started.
func submitOffline(ctx context.Context, c *cluster.Cluster, dir, id string) error {
	release := time.Now().UnixNano()
	if err := os.Mkdir(filepath.Join(dir, "sent"), 0700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "submit"), nil, 0600); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for {
		files, err := os.ReadDir(filepath.Join(dir, "sent"))
		if err != nil {
			return err
		}
		if len(files) == 25 {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("only %d completion payloads before takeover", len(files))
		case <-time.After(50 * time.Millisecond):
		}
	}
	if err := openSQL(ctx, dir, id, "submitted"); err != nil {
		return err
	}
	checked := time.Now().UnixNano()
	if c.PIDs()["history"] != 0 {
		return fmt.Errorf("History returned before submission barrier")
	}
	raw, err := json.Marshal(map[string]int64{"release": release, "checked": checked})
	if err != nil {
		return err
	}
	fmt.Printf("History absent for 25 completion payloads release=%d checked=%d\n", release, checked)
	return os.WriteFile(filepath.Join(dir, "offline.json"), raw, 0600)
}

// The SDK is still holding the successful response. Only expose the
// synthetic transport error after checking the replacement owner's SQL.
func retryCommitted(ctx context.Context, dir, id string) error {
	if err := os.WriteFile(filepath.Join(dir, "drop"), nil, 0600); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for {
		if _, err := os.Stat(filepath.Join(dir, "retried")); err == nil {
			return openSQL(ctx, dir, id, "retried")
		} else if !os.IsNotExist(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("no committed completion retry observed")
		case <-time.After(50 * time.Millisecond):
		}
	}
}
