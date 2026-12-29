package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

// Each invocation has a new SDK process and no application worker cache.
func coldReplay(ctx context.Context, c client.Client, dir string) error {
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(dir), "canary-01.result"))
	if err != nil {
		return err
	}
	var row []string
	if json.Unmarshal(raw, &row) != nil || len(row) != 6 || row[0] != "canary-01" {
		return fmt.Errorf("invalid cold replay ledger")
	}
	id, run := row[0], row[1]
	if err := historyPages(ctx, c, dir, id, run); err != nil {
		return err
	}
	h, err := collect(ctx, c, dir, id, run)
	if err != nil {
		return err
	}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflow(Root)
	replayer.RegisterWorkflow(Child)
	if err := replayer.ReplayWorkflowHistory(nil, h); err != nil {
		return err
	}
	var result string
	if err := c.GetWorkflow(ctx, id, row[3]).Get(ctx, &result); err != nil {
		return err
	}
	if result != row[5] {
		return fmt.Errorf("wrong cold result %q", result)
	}
	fmt.Printf("cold SDK replay %s events=%d successor=%s result=%s\n", run, len(h.Events), row[3], result)
	return write(dir, "replay.json", []any{id, run, len(h.Events), row[3], result})
}
