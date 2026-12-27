package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
)

func historyPeerProof(ctx context.Context, dir, name, impl, phase string, pids map[string]int) error {
	base := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Join(base, "history-baseline", impl), 0755); err != nil {
		return err
	}
	raw, err := json.Marshal(pids)
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "python3", "scripts/history-baseline.py", phase, impl, string(raw))
	cmd.Env = append(os.Environ(), "RESULTS="+base)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}
