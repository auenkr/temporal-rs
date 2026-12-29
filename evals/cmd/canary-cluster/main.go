// canary-cluster owns process startup only. The SDK executable has no harness imports.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
)

func run() error {
	if len(os.Args) != 2 || os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions PostgreSQL")
	}
	arm := os.Args[1]
	roles := []string{"frontend", "history", "matching", "worker"}
	if len(arm) != len(roles) {
		return fmt.Errorf("unknown arm %q", arm)
	}
	impl := make(map[string]string)
	for i, role := range roles {
		switch arm[i] {
		case 'g':
			impl[role] = cluster.Go
		case 'r':
			impl[role] = cluster.Rust
		default:
			return fmt.Errorf("unknown implementation for %s in %q", role, arm)
		}
	}
	live := os.Getenv("CANARY_LIVE_ROLE")
	batchCancel := os.Getenv("CANARY_BATCH_CANCEL") == "true"
	batchQuery := os.Getenv("CANARY_BATCH_QUERY") == "true"
	capped := os.Getenv("CANARY_BATCH_CAP") == "true"
	chain := os.Getenv("CANARY_BATCH_CHAIN") == "true"
	swap := os.Getenv("CANARY_BATCH_SWAP") == "true"
	if os.Getenv("CANARY_BATCH_RESTART") == "true" && !swap {
		return fmt.Errorf("restart control requires batch handoff")
	}
	aligned := os.Getenv("CANARY_BATCH_ALIGNED") == "true"
	explicit := os.Getenv("CANARY_BATCH_EXPLICIT_SWAP") == "true"
	membership := os.Getenv("CANARY_BATCH_MEMBERSHIP") == "true"
	if membership && (!aligned || explicit) {
		return fmt.Errorf("membership requires gated query handoff")
	}
	if explicit && !aligned {
		return fmt.Errorf("explicit handoff requires a request barrier")
	}
	if aligned && (!swap || os.Getenv("CANARY_BATCH_RESTART") == "true") {
		return fmt.Errorf("aligned control requires cross-language handoff")
	}
	if swap && !chain {
		return fmt.Errorf("handoff requires capped batch chain")
	}
	if chain && !capped {
		return fmt.Errorf("successive continuations require scoped visibility cap")
	}
	if capped && !batchQuery {
		return fmt.Errorf("visibility cap requires a scoped batch query")
	}
	if batchQuery && !batchCancel {
		return fmt.Errorf("query requires scoped cancellation mode")
	}
	if batchCancel && (live != "" || (arm != "gggg" && arm != "gggr") || os.Getenv("CANARY_APP_LOSS") == "true" || os.Getenv("CANARY_CRASH") == "true") {
		return fmt.Errorf("batch cancellation requires a static Worker-only comparison")
	}
	rustWorker := os.Getenv("CANARY_APP_RUST_WORKER") == "true"
	if rustWorker && (os.Getenv("CANARY_APP_LOSS") != "true" || os.Getenv("CANARY_APP_MIXED") != "true") {
		return fmt.Errorf("Rust worker comparison requires mixed application loss")
	}
	if os.Getenv("CANARY_APP_LOSS") == "true" {
		allowed := arm == "gggg" || arm == "rrrr"
		if os.Getenv("CANARY_APP_MIXED") == "true" {
			want := cluster.Go
			if rustWorker {
				want = cluster.Rust
			}
			allowed = impl["worker"] == want && os.Getenv("CANARY_APP_DEFAULTS") == "true"
		}
		if live != "" || !allowed || os.Getenv("CANARY_CRASH") == "true" {
			return fmt.Errorf("invalid static application loss configuration for %s", arm)
		}
	}
	if live != "" {
		if arm != "gggg" || impl[live] != cluster.Go {
			return fmt.Errorf("invalid live replacement %q on %s", live, arm)
		}
		arm = live
	}
	dir := filepath.Join(os.Getenv("RESULTS"), arm)
	ns := "evals-canary-" + uuid.NewString()
	config, err := filepath.Abs("config/dynamicconfig.yaml")
	if err != nil {
		return err
	}
	if capped {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return err
		}
		config = filepath.Join(dir, "visibility-cap.yaml")
		settings := fmt.Sprintf("frontend.visibilityMaxPageSize:\n  - value: 2\n    constraints:\n      namespace: %s\n", ns)
		if chain {
			settings += fmt.Sprintf("worker.batcherConcurrency:\n  - value: 1\n    constraints:\n      namespace: %s\n", ns)
		}
		if err := os.WriteFile(config, []byte(settings), 0600); err != nil {
			return err
		}
	}
	env := []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"),
		"DB=postgres12", "POSTGRES_SEEDS=127.0.0.1", "DB_PORT=5432",
		"POSTGRES_USER=temporal", "POSTGRES_PWD=temporal",
		"DBNAME=canary_" + arm, "VISIBILITY_DBNAME=canary_visibility_" + arm,
		"NUM_HISTORY_SHARDS=4", "BIND_ON_IP=127.0.0.1", "TEMPORAL_BROADCAST_ADDRESS=127.0.0.1",
		"DYNAMIC_CONFIG_FILE_PATH=" + config, "LOG_LEVEL=info",
	}
	if aligned {
		env = append(env, "BATCH_GATE_DIR="+dir, "BATCH_GATE_NS="+ns)
	}
	if impl["worker"] == cluster.Rust || live == "worker" || swap {
		env = append(env, "TEMPORAL_WORKER_BATCH_NAMESPACE="+ns)
		if batchQuery && !capped {
			env = append(env, "TEMPORAL_WORKER_BATCH_PAGE_SIZE=2")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Minute)
	defer cancel()
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	c, err := cluster.Start(ctx, cluster.Config{
		Impl: impl, Binaries: binaries, Env: env, LogDir: dir,
	})
	if err != nil {
		return err
	}
	defer c.Kill()
	check := func(stage string) error {
		pids := c.PIDs()
		rows := map[string]any{}
		for role, implementation := range impl {
			binary := binaries[implementation]
			pid := pids[role]
			base := fmt.Sprintf("/proc/%d", pid)
			path, err := os.Readlink(base + "/exe")
			if err != nil || path != binary {
				return fmt.Errorf("%s PID %d executable %q, want %q: %v", role, pid, path, binary, err)
			}
			cmd, err := os.ReadFile(base + "/cmdline")
			if err != nil || string(cmd) != binary+"\x00--allow-no-auth\x00start\x00--service\x00"+role+"\x00" {
				return fmt.Errorf("wrong %s command %q: %v", role, cmd, err)
			}
			row := map[string]any{"impl": implementation, "pid": pid, "path": path, "namespace": ns}
			if (rustWorker || batchCancel) && role == "worker" && implementation == cluster.Rust {
				// Retain only the canary namespace from our own disposable child.
				raw, err := os.ReadFile(base + "/environ")
				if err != nil {
					return err
				}
				var scopes []string
				for _, entry := range bytes.Split(raw, []byte{0}) {
					if value, ok := bytes.CutPrefix(entry, []byte("TEMPORAL_WORKER_BATCH_NAMESPACE=")); ok {
						scopes = append(scopes, string(value))
					}
				}
				if len(scopes) != 1 || scopes[0] != ns {
					return fmt.Errorf("incorrect Rust worker batch scope")
				}
				row["batch_namespace"] = scopes[0]
			}
			rows[role] = row
		}
		data, err := json.Marshal(rows)
		if err != nil {
			return err
		}
		fmt.Printf("%s %s %s\n", arm, stage, data)
		return os.WriteFile(filepath.Join(dir, stage+".json"), data, 0600)
	}
	if err := check("before"); err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "../bin/sdk-canary", ns, dir)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.Env = []string{"GITHUB_ACTIONS=true"}
	if batchCancel {
		cmd.Env = append(cmd.Env, "CANARY_BATCH_CANCEL=true")
		if batchQuery {
			cmd.Env = append(cmd.Env, "CANARY_BATCH_QUERY=true")
		}
		if chain {
			cmd.Env = append(cmd.Env, "CANARY_BATCH_CHAIN=true")
		}
	}
	if os.Getenv("CANARY_APP_LOSS") == "true" {
		cmd.Env = append(cmd.Env, "CANARY_APP_LOSS=true")
		if os.Getenv("CANARY_APP_DEFAULTS") == "true" {
			cmd.Env = append(cmd.Env, "CANARY_APP_DEFAULTS=true")
		}
	}
	if live != "" {
		if err := replace(ctx, c, impl, live, dir, cmd, check); err != nil {
			return err
		}
		return check("after")
	}
	if aligned {
		cmd.Env = append(cmd.Env, "CANARY_BATCH_ALIGNED=true")
		if membership {
			cmd.Env = append(cmd.Env, "CANARY_BATCH_MEMBERSHIP=true")
		}
		if explicit {
			cmd.Env = append(cmd.Env, "CANARY_BATCH_EXPLICIT_SWAP=true")
		}
	}
	if swap {
		return swapBatch(ctx, c, impl, dir, cmd, check)
	}
	if err := cmd.Run(); err != nil {
		return err
	}
	return check("after")
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func swapBatch(ctx context.Context, c *cluster.Cluster, impl map[string]string, dir string, cmd *exec.Cmd, check func(string) error) error {
	cmd.Env = append(cmd.Env, "CANARY_BATCH_SWAP=true")
	if err := cmd.Start(); err != nil {
		return err
	}
	defer cmd.Process.Kill()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	wait := func(name string) error {
		for {
			if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
				return nil
			} else if !os.IsNotExist(err) {
				return err
			}
			select {
			case err := <-done:
				return fmt.Errorf("SDK exited before %s: %v", name, err)
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	if err := wait("partial.json"); err != nil {
		return err
	}
	pid, err := c.CrashCanaryService("worker")
	if err != nil {
		return err
	}
	fmt.Printf("SIGKILL worker %d reaped\n", pid)
	if err := os.WriteFile(filepath.Join(dir, "reaped.json"), []byte(fmt.Sprint(pid)), 0600); err != nil {
		return err
	}
	if err := wait("stopped.json"); err != nil {
		return err
	}
	next := cluster.Rust
	if impl["worker"] == cluster.Rust {
		next = cluster.Go
	}
	if os.Getenv("CANARY_BATCH_RESTART") == "true" {
		next = impl["worker"]
	}
	impl["worker"] = next
	if err := c.StartService(ctx, "worker"); err != nil {
		return err
	}
	if c.PIDs()["worker"] == pid {
		return fmt.Errorf("reused Worker PID")
	}
	if err := check("replacement"); err != nil {
		return err
	}
	err = <-done
	if after := check("after"); after != nil {
		return after
	}
	return err
}
