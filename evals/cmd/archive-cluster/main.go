// archive-cluster owns process startup only. The SDK executable has no harness imports.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
	if arm[2:] != "gg" || os.Getenv("RUNNER_TEMP") == "" {
		return fmt.Errorf("requires Go Matching and Worker and runner storage")
	}
	ns := "evals-archive-" + uuid.NewString()
	dir := filepath.Join(os.Getenv("RESULTS"), arm)
	config, err := filepath.Abs("config/frontend-archive.yaml")
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	env := []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"),
		"DB=postgres12", "POSTGRES_SEEDS=127.0.0.1", "DB_PORT=5432",
		"POSTGRES_USER=temporal", "POSTGRES_PWD=temporal",
		"DBNAME=canary_" + arm, "VISIBILITY_DBNAME=canary_visibility_" + arm,
		"NUM_HISTORY_SHARDS=4", "BIND_ON_IP=127.0.0.1", "TEMPORAL_BROADCAST_ADDRESS=127.0.0.1",
		"DYNAMIC_CONFIG_FILE_PATH=" + config, "LOG_LEVEL=info",
	}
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
	cmd := exec.CommandContext(ctx, "../bin/sdk-archive", ns, dir)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.Env = []string{"GITHUB_ACTIONS=true", "RUNNER_TEMP=" + os.Getenv("RUNNER_TEMP")}
	if os.Getenv("CANARY_ARCHIVE_HISTORY") == "true" {
		if os.Getenv("CANARY_ARCHIVE_SWAP") != "true" {
			return fmt.Errorf("history transfer requires Frontend replacement")
		}
		cmd.Env = append(cmd.Env, "CANARY_ARCHIVE_HISTORY=true")
	}
	if os.Getenv("CANARY_ARCHIVE_CURSOR") == "true" {
		if os.Getenv("CANARY_ARCHIVE_SWAP") != "true" {
			return fmt.Errorf("cursor transfer requires Frontend replacement")
		}
		cmd.Env = append(cmd.Env, "CANARY_ARCHIVE_CURSOR=true")
	}
	if os.Getenv("CANARY_PREARCHIVE") == "true" {
		if os.Getenv("CANARY_ARCHIVE_SWAP") == "true" {
			return fmt.Errorf("pre-publication swap requires fixed Frontend")
		}
		cmd.Env = append(cmd.Env, "CANARY_PREARCHIVE=true")
		if err := replace(ctx, cmd, c, impl, dir, arm, ns, check); err != nil {
			return err
		}
	} else if os.Getenv("CANARY_ARCHIVE_SWAP") == "true" {
		cmd.Env = append(cmd.Env, "CANARY_ARCHIVE_SWAP=true")
		if err := replace(ctx, cmd, c, impl, dir, arm, ns, check); err != nil {
			return err
		}
	} else if err := cmd.Run(); err != nil {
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

func replace(ctx context.Context, cmd *exec.Cmd, c *cluster.Cluster, impl map[string]string, dir, arm, ns string, check func(string) error) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	defer cmd.Process.Kill()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	for {
		if b, err := os.ReadFile(filepath.Join(dir, "ready")); err == nil && string(b) == ns {
			break
		}
		select {
		case err := <-done:
			return fmt.Errorf("SDK exited before replacement: %v", err)
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	if os.Getenv("CANARY_PREARCHIVE") == "true" {
		if err := replaceWriter(ctx, c, impl, dir, arm, ns, check); err != nil {
			return err
		}
		return <-done
	}
	if err := check("drained-peers"); err != nil {
		return err
	}
	counts := map[string]int{}
	for _, table := range []string{"executions", "current_executions", "executions_visibility"} {
		db := "canary_" + arm
		if table == "executions_visibility" {
			db = "canary_visibility_" + arm
		}
		query := "SELECT count(*) FROM " + table + " WHERE workflow_id IN ('archive-target','archive-control')"
		sql := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", db, "-c", query)
		out, err := sql.Output()
		if err != nil || string(out) != "0\n" {
			return fmt.Errorf("pre-swap %s count %q: %v", table, out, err)
		}
		counts[table] = 0
	}
	proof, err := json.Marshal(counts)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "deleted.json"), proof, 0600); err != nil {
		return err
	}
	old := c.PIDs()["frontend"]
	if err := c.StopService("frontend"); err != nil {
		return err
	}
	if impl["frontend"] == cluster.Go {
		impl["frontend"] = cluster.Rust
	} else {
		impl["frontend"] = cluster.Go
	}
	if err := c.StartService(ctx, "frontend"); err != nil {
		return err
	}
	if c.PIDs()["frontend"] == old {
		return fmt.Errorf("reused frontend PID")
	}
	if err := check("replacement"); err != nil {
		return err
	}
	fmt.Printf("%s deleted=%s frontend=%d->%d\n", arm, proof, old, c.PIDs()["frontend"])
	if err := os.WriteFile(filepath.Join(dir, "resume"), []byte(ns), 0600); err != nil {
		return err
	}
	return <-done
}

func replaceWriter(ctx context.Context, c *cluster.Cluster, impl map[string]string, dir, arm, ns string, check func(string) error) error {
	if err := check("completed-peers"); err != nil {
		return err
	}
	pid, err := c.CrashCanaryService("history")
	if err != nil {
		return err
	}
	// Match category 5 archive tasks by the workflow and run strings in
	// ArchivalTaskInfo. Both application IDs are fixed by the SDK plan.
	for _, visibility := range []bool{false, true} {
		db, name := "canary_"+arm, "pending"
		query := `SELECT e.workflow_id, encode(e.run_id,'hex')::uuid
FROM executions e JOIN current_executions c USING (shard_id, namespace_id, workflow_id, run_id)
JOIN history_scheduled_tasks t ON t.shard_id=e.shard_id AND t.category_id=5
AND position(convert_to(encode(e.run_id,'hex')::uuid::text,'UTF8') in t.data)>0
AND position(convert_to(e.workflow_id,'UTF8') in t.data)>0
WHERE e.workflow_id IN ('archive-target','archive-control') ORDER BY 1`
		if visibility {
			db, name = "canary_visibility_"+arm, "closed"
			query = `SELECT workflow_id,rtrim(run_id::text)::uuid FROM executions_visibility
WHERE workflow_id IN ('archive-target','archive-control')
AND close_time > (now() AT TIME ZONE 'UTC') - interval '60 seconds' ORDER BY 1`
		}
		sql := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", db, "-c", query)
		b, err := sql.CombinedOutput()
		if err != nil || strings.Count(string(b), "\n") != 2 {
			return fmt.Errorf("History down %s rows=%q: %v", name, b, err)
		}
		if err := os.WriteFile(filepath.Join(dir, name+".txt"), b, 0600); err != nil {
			return err
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "reaped"), []byte(ns), 0600); err != nil {
		return err
	}
	for {
		if b, err := os.ReadFile(filepath.Join(dir, "released")); err == nil && string(b) == ns {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	next := cluster.Rust
	if impl["history"] == cluster.Rust {
		next = cluster.Go
	}
	if err := c.RecoverHistory(ctx, next); err != nil {
		return err
	}
	if c.PIDs()["history"] == pid {
		return fmt.Errorf("reused History PID")
	}
	if err := check("replacement"); err != nil {
		return err
	}
	fmt.Printf("%s prearchive history=%d->%d pending=2 closed=2\n", arm, pid, c.PIDs()["history"])
	return os.WriteFile(filepath.Join(dir, "resume"), []byte(ns), 0600)
}
