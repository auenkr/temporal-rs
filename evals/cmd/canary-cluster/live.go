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
	targets := []string{cluster.Rust, cluster.Go}
	reset := os.Getenv("CANARY_RESET_HANDOFF") == "true"
	local := os.Getenv("CANARY_LOCAL_HISTORY") == "true"
	search := os.Getenv("CANARY_SEARCH_SWAP") == "true"
	timer := os.Getenv("CANARY_TIMER_HANDOFF") == "true"
	expiry := os.Getenv("CANARY_TIMER_EXPIRY") == "true"
	children := os.Getenv("CANARY_CHILD_HISTORY") == "true"
	policies := os.Getenv("CANARY_POLICY_HISTORY") == "true"
	signals := os.Getenv("CANARY_SIGNAL_HISTORY") == "true"
	retries := os.Getenv("CANARY_RETRY_HISTORY") == "true"
	window := os.Getenv("CANARY_WINDOW_HISTORY") == "true"
	crashWindow := os.Getenv("CANARY_WINDOW_CRASH") == "true"
	submit := os.Getenv("CANARY_WINDOW_SUBMIT") == "true"
	single := retries || window || timer || signals || reset || local || search || children || policies
	if single {
		targets = []string{cluster.Rust}
		if impl[role] == cluster.Rust || os.Getenv("CANARY_SEARCH_CHANGE") == "control" {
			targets[0] = cluster.Go
		}
	}
	control := os.Getenv("CANARY_RETRY_CONTROL")
	if retries && control == "same" {
		targets[0] = impl[role]
	}
	if os.Getenv("CANARY_REVERSE_APPEND") == "true" {
		targets = []string{cluster.Go, cluster.Rust}
	}
	if os.Getenv("CANARY_CURSOR") == "true" {
		targets = append(targets, cluster.Rust, cluster.Go)
	} else if !retries && !window && !timer && !reset && !search && os.Getenv("CANARY_OPEN_CURSOR") != "true" {
		cmd.Env = append(cmd.Env, "CANARY_HANDOFF=true")
	}
	held := os.Getenv("CANARY_ACTIVITY_CRASH") == "true"
	if held {
		if os.Getenv("CANARY_CRASH") != "true" {
			return fmt.Errorf("activity barrier requires crash mode")
		}
		cmd.Env = append(cmd.Env, "CANARY_ACTIVITY_CRASH=true")
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	defer cmd.Process.Kill()
	for i, next := range targets {
		id := fmt.Sprintf("canary-%02d", i+1)
		if reset {
			id = "reset-signals"
		} else if timer {
			id = "timer-timeout"
		} else if retries {
			id = "parallel-retries"
		} else if window {
			id = "activity-window"
		} else if signals {
			id = "signal-parent"
		} else if local {
			id = "local-42"
		} else if children {
			id = "cancel-parent"
		} else if policies {
			id = "policy-parent"
		}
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
		if err := openSQL(ctx, dir, id, "before"); err != nil {
			return err
		}
		crashCursor := os.Getenv("CANARY_CURSOR_CRASH") == "true"
		if crashCursor {
			raw, err := os.ReadFile(ready)
			if err != nil {
				return err
			}
			var barrier []any
			if json.Unmarshal(raw, &barrier) != nil || len(barrier) != 5 || barrier[0] != "canary-01" ||
				barrier[2] != float64(17) || barrier[3] != float64(2+3*i) {
				return fmt.Errorf("invalid cursor barrier %s", id)
			}
			run, _ := barrier[1].(string)
			token, _ := barrier[4].(string)
			if run == "" || token == "" {
				return fmt.Errorf("invalid cursor identity %s", id)
			}
			var pid int
			if os.Getenv("CANARY_APPEND_FAULT") == "true" {
				pid, err = interruptAppend(ctx, c, dir, id, run, i+1)
			} else {
				pid, err = c.CrashCanaryService(role)
			}
			if err != nil {
				return err
			}
			proof, err := json.Marshal(map[string]any{
				"role": role, "pid": pid, "signal": "SIGKILL", "barrier": barrier,
				"from": impl[role], "to": next,
			})
			if err != nil {
				return err
			}
			fmt.Printf("reaped %s PID %d on cursor page %v\n", role, pid, barrier[3])
			if err := os.WriteFile(filepath.Join(dir, id+"-death.json"), proof, 0600); err != nil {
				return err
			}
		} else if crashWindow || os.Getenv("CANARY_CRASH") == "true" {
			var open []string
			raw, err := os.ReadFile(ready)
			if err != nil {
				return err
			}
			if json.Unmarshal(raw, &open) != nil || len(open) != 2 || open[0] != id || open[1] == "" {
				return fmt.Errorf("missing open run for %s", id)
			}
			if held {
				raw, err := os.ReadFile(filepath.Join(dir, id+"-attempt-2.json"))
				var witness []any
				if err != nil || json.Unmarshal(raw, &witness) != nil || len(witness) != 4 ||
					witness[0] != id || witness[1] != open[1] || witness[2] == "" || witness[3] != float64(2) {
					return fmt.Errorf("invalid activity barrier for %s", id)
				}
				if _, err := os.Stat(filepath.Join(dir, id+"-return.json")); !os.IsNotExist(err) {
					return fmt.Errorf("activity already returned for %s", id)
				}
				fmt.Printf("held activity %s", raw)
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
		} else if retries && control == "none" {
			// Match the approximate five-second membership handoff without stopping History.
			time.Sleep(5 * time.Second)
		} else if err := c.StopService(role); err != nil {
			return err
		}
		if crashWindow {
			if role != "history" || c.PIDs()[role] != 0 {
				return fmt.Errorf("History not reaped")
			}
			if err := openSQL(ctx, dir, id, "reaped"); err != nil {
				return err
			}
			if submit {
				if err := submitOffline(ctx, c, dir, id); err != nil {
					return err
				}
			}
		}
		if expiry {
			if err := waitForExpiry(ctx, c, dir, id); err != nil {
				return err
			}
		}
		if retries && control == "none" {
			fmt.Println("retry control retained History PID", c.PIDs()[role])
		} else if crashCursor || crashWindow {
			if err := c.RecoverHistory(ctx, next); err != nil {
				return err
			}
		} else if role == "history" && (single || os.Getenv("CANARY_SWAP_HISTORY") == "true") {
			// Wait for the old History host to leave the ring before reusing its address.
			if err := c.StartStoppedHistory(ctx, next); err != nil {
				return err
			}
		} else {
			// The launcher owns the implementation map passed to cluster.Start.
			impl[role] = next
			if err := c.StartService(ctx, role); err != nil {
				return err
			}
		}
		if err := check("live/" + id + "-after"); err != nil {
			return err
		}
		if !expiry && !submit {
			if err := openSQL(ctx, dir, id, "after"); err != nil {
				return err
			}
		}
		if retries && os.Getenv("CANARY_RETRY_STAMP") == "true" {
			if err := injectOldTask(ctx, dir); err != nil {
				return err
			}
		}
		if os.Getenv("CANARY_WINDOW_LOSS") == "true" {
			if err := retryCommitted(ctx, dir, id); err != nil {
				return err
			}
		}
		if err := os.Rename(ready, filepath.Join(dir, id+".resume")); err != nil {
			return err
		}
		if os.Getenv("CANARY_APPEND_FAULT") == "true" {
			if err := acceptedAppend(ctx, filepath.Join(dir, id), i+1); err != nil {
				return err
			}
		}
	}
	return <-done
}
