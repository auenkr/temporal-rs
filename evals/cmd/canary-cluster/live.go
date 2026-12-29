package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func replace(ctx context.Context, c *cluster.Cluster, impl map[string]string, role, dir string, cmd *exec.Cmd, check func(string) error) error {
	dir = filepath.Join(dir, "live")
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	cmd.Env = append(cmd.Env, "CANARY_HANDOFF=true")
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	defer cmd.Process.Kill()
	for i, next := range []string{cluster.Rust, cluster.Go} {
		id := fmt.Sprintf("canary-%02d", i+1)
		ready := filepath.Join(dir, id+".ready")
		for {
			if _, err := os.Stat(ready); err == nil {
				break
			} else if !os.IsNotExist(err) {
				return err
			}
			select {
			case err := <-done:
				return fmt.Errorf("SDK exited before %s: %v", id, err)
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
		if err := check("live/" + id + "-before"); err != nil {
			return err
		}
		if os.Getenv("CANARY_CRASH") == "true" {
			if err := openSQL(ctx, dir, id, "before"); err != nil {
				return err
			}
			var open []string
			raw, err := os.ReadFile(ready)
			if err != nil {
				return err
			}
			if json.Unmarshal(raw, &open) != nil || len(open) != 2 || open[0] != id || open[1] == "" {
				return fmt.Errorf("missing open run for %s", id)
			}
			pid, err := c.CrashCanaryService(role)
			if err != nil {
				return err
			}
			proof, err := json.Marshal(map[string]any{
				"role": role, "pid": pid, "signal": "SIGKILL", "workflow": id, "run": open[1],
				"from": impl[role], "to": next,
			})
			if err != nil {
				return err
			}
			fmt.Printf("reaped %s\n", proof)
			if err := os.WriteFile(filepath.Join(dir, id+"-death.json"), proof, 0600); err != nil {
				return err
			}
		} else if err := c.StopService(role); err != nil {
			return err
		}
		// The launcher owns the implementation map passed to cluster.Start.
		impl[role] = next
		if err := c.StartService(ctx, role); err != nil {
			return err
		}
		if err := check("live/" + id + "-after"); err != nil {
			return err
		}
		if os.Getenv("CANARY_CRASH") == "true" {
			if err := openSQL(ctx, dir, id, "after"); err != nil {
				return err
			}
		}
		if err := os.Rename(ready, filepath.Join(dir, id+".resume")); err != nil {
			return err
		}
	}
	return <-done
}
