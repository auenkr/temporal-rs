// canary-cluster owns process startup only. The SDK executable has no harness imports.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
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
	live := os.Getenv("CANARY_LIVE_ROLE")
	mode, err := dedicatedMode(arm, live, os.Environ())
	if err != nil {
		return err
	}
	cold := os.Getenv("CANARY_COLD_READ") == "true"
	if cold && (live != "" || os.Getenv("CANARY_VERIFY_COLD") != "true" || os.Getenv("CANARY_SPLIT_APPEND") != "true" || (arm != "gggg" && arm != "rrrr")) {
		return fmt.Errorf("unexpected cold reader %s", arm)
	}
	swapHistory := os.Getenv("CANARY_SWAP_HISTORY") == "true"
	crashCursor := os.Getenv("CANARY_CURSOR_CRASH") == "true"
	if os.Getenv("CANARY_SPLIT_APPEND") == "true" && (os.Getenv("CANARY_APPEND_FAULT") != "true" || os.Getenv("CANARY_REVERSE_APPEND") == "true") {
		return fmt.Errorf("split requires forward append faults")
	}
	if os.Getenv("CANARY_APPEND_FAULT") == "true" && !crashCursor {
		return fmt.Errorf("append fixture requires cursor crash")
	}
	if crashCursor && !swapHistory {
		return fmt.Errorf("cursor crash requires open History replacement")
	}
	if swapHistory && (os.Getenv("CANARY_OPEN_CURSOR") != "true" || os.Getenv("CANARY_RUST_HISTORY") == "true" ||
		os.Getenv("CANARY_CRASH") == "true" || os.Getenv("CANARY_OPEN_SQL") == "true" ||
		(live != "history" && (live != "" || (arm != "gggg" && !cold)))) {
		return fmt.Errorf("invalid History cursor transfer")
	}
	if os.Getenv("CANARY_OPEN_CURSOR") == "true" && (os.Getenv("CANARY_APP_LOSS") == "true" ||
		os.Getenv("CANARY_SOAK") == "true" || os.Getenv("CANARY_ACTIVITY_CRASH") == "true" || os.Getenv("CANARY_CURSOR") == "true") {
		return fmt.Errorf("open cursor requires a separate graceful traversal")
	}
	batchCancel := os.Getenv("CANARY_BATCH_CANCEL") == "true"
	if batchCancel && (os.Getenv("CANARY_SOAK") == "true" || os.Getenv("CANARY_LONG_HISTORY") == "true" ||
		os.Getenv("CANARY_CURSOR") == "true" || os.Getenv("CANARY_OPEN_CURSOR") == "true" || os.Getenv("CANARY_ACTIVITY_CRASH") == "true") {
		return fmt.Errorf("batch cancellation requires a separate SDK mode")
	}
	batchQuery := os.Getenv("CANARY_BATCH_QUERY") == "true"
	capped := os.Getenv("CANARY_BATCH_CAP") == "true"
	chain := os.Getenv("CANARY_BATCH_CHAIN") == "true"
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
		if live != "" || !allowed || os.Getenv("CANARY_CRASH") == "true" ||
			os.Getenv("CANARY_SOAK") == "true" || os.Getenv("CANARY_LONG_HISTORY") == "true" || os.Getenv("CANARY_CURSOR") == "true" {
			return fmt.Errorf("invalid static application loss configuration for %s", arm)
		}
	}
	if live != "" {
		want := "gggg"
		owner := cluster.Go
		if crashCursor {
			want = "rggg"
		}
		if os.Getenv("CANARY_REVERSE_APPEND") == "true" {
			if want != "rggg" || os.Getenv("CANARY_APPEND_FAULT") != "true" {
				return fmt.Errorf("reverse append requires History cursor faults")
			}
			want, owner = "rrgg", cluster.Rust
		}
		if os.Getenv("CANARY_RUST_HISTORY") == "true" {
			if live != "frontend" || os.Getenv("CANARY_OPEN_CURSOR") != "true" {
				return fmt.Errorf("Rust History transfer requires open Frontend cursor mode")
			}
			want = "grgg"
		}
		if arm != want || impl[live] != owner {
			return fmt.Errorf("invalid live replacement %q on %s", live, arm)
		}
		arm = live
	}
	change := os.Getenv("CANARY_SEARCH_CHANGE")
	if change == "control" {
		arm = "frontend"
	}
	dir := filepath.Join(os.Getenv("RESULTS"), arm)
	ns := "evals-canary-" + uuid.NewString()
	if cold {
		parent := filepath.Join(os.Getenv("RESULTS"), "history")
		raw, err := os.ReadFile(filepath.Join(parent, "after.json"))
		if err != nil {
			return err
		}
		var peers map[string]struct{ Namespace string }
		if err := json.Unmarshal(raw, &peers); err != nil {
			return err
		}
		ns = peers["frontend"].Namespace
		dir = filepath.Join(parent, "cold-"+arm)
		arm = "history"
	}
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
	if impl["worker"] == cluster.Rust || live == "worker" {
		env = append(env, "TEMPORAL_WORKER_BATCH_NAMESPACE="+ns)
		if batchQuery && !capped {
			env = append(env, "TEMPORAL_WORKER_BATCH_PAGE_SIZE=2")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Minute)
	defer cancel()
	if live == "history" && os.Getenv("CANARY_APPEND_FAULT") == "true" {
		listener, err := appendProxy()
		if err != nil {
			return err
		}
		defer listener.Close()
		env = append(env, fmt.Sprintf("DB_PORT=%d", listener.Addr().(*net.TCPAddr).Port))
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
	if mode != "" {
		cmd.Env = append(cmd.Env, mode)
	}
	if mode == localActivity && os.Getenv("CANARY_LOCAL_LOSS") == "true" {
		cmd.Env = append(cmd.Env, localLoss)
	}
	if mode == signalHistory {
		cmd.Env = append(cmd.Env, "CANARY_SIGNAL_CHAIN=true")
		live = "history"
	}
	if mode == retryHistory {
		if os.Getenv("CANARY_RETRY_STAMP") == "true" {
			cmd.Env = append(cmd.Env, "CANARY_RETRY_STAMP=true")
		}
		cmd.Env = append(cmd.Env, "CANARY_RETRY=true")
		live = "history"
	}
	if mode == windowHistory {
		if os.Getenv("CANARY_WINDOW_CRASH") == "true" {
			cmd.Env = append(cmd.Env, windowCrash)
			if os.Getenv("CANARY_WINDOW_LOSS") == "true" {
				cmd.Env = append(cmd.Env, windowLoss)
			}
			if os.Getenv("CANARY_WINDOW_SUBMIT") == "true" {
				cmd.Env = append(cmd.Env, windowSubmit)
			}
		}
		cmd.Env = append(cmd.Env, "CANARY_WINDOW=true")
		live = "history"
	}
	if mode == timerHandoff {
		if os.Getenv("CANARY_TIMER_EXPIRY") == "true" {
			cmd.Env = append(cmd.Env, timerExpiry)
		}
		cmd.Env = append(cmd.Env, "CANARY_TIMER_TIMEOUT=true")
		live = "history"
	}
	if mode == resetHandoff {
		cmd.Env = append(cmd.Env, "CANARY_RESET_SIGNALS=true")
		live = "history"
	}
	if mode == localHistory {
		cmd.Env = append(cmd.Env, localActivity)
		live = "history"
	}
	if mode == childHistory {
		cmd.Env = append(cmd.Env, "CANARY_CHILD_CANCEL=true")
		live = "history"
	}
	if mode == policyHistory {
		if os.Getenv("CANARY_POLICY_CHILDREN") == "11" {
			cmd.Env = append(cmd.Env, "CANARY_POLICY_CHILDREN=11")
		}
		live = "history"
	}
	if os.Getenv("CANARY_SEARCH_SWAP") == "true" {
		cmd.Env = append(cmd.Env, searchSwap)
		live = searchRole(arm, change)
		if os.Getenv("CANARY_SEARCH_PAGES") == "true" {
			cmd.Env = append(cmd.Env, searchPages)
			if change != "" {
				cmd.Env = append(cmd.Env, "CANARY_SEARCH_CHANGE="+change)
			}
		}
	}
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
	if cold {
		cmd.Env = append(cmd.Env, "CANARY_COLD_READ=true")
	} else if os.Getenv("CANARY_OPEN_CURSOR") == "true" {
		target := "frontend"
		if os.Getenv("CANARY_SWAP_HISTORY") == "true" {
			target = "history"
		}
		if (live != target && arm != "gggg") || os.Getenv("CANARY_CRASH") == "true" {
			return fmt.Errorf("unsupported open cursor arm %s", arm)
		}
		cmd.Env = append(cmd.Env, "CANARY_LONG_HISTORY=true", "CANARY_OPEN_CURSOR=true")
		if live == target {
			cmd.Env = append(cmd.Env, "CANARY_CURSOR=true")
			if os.Getenv("CANARY_CURSOR_CRASH") == "true" {
				cmd.Env = append(cmd.Env, "CANARY_CURSOR_CRASH=true")
				if os.Getenv("CANARY_APPEND_FAULT") == "true" {
					cmd.Env = append(cmd.Env, "CANARY_APPEND_FAULT=true")
				}
			}
		}
	} else if os.Getenv("CANARY_CURSOR") == "true" {
		if live != "frontend" || os.Getenv("CANARY_CRASH") == "true" || os.Getenv("CANARY_ACTIVITY_CRASH") == "true" {
			return fmt.Errorf("cursor transfer requires graceful frontend replacement")
		}
		cmd.Env = append(cmd.Env, "CANARY_LONG_HISTORY=true", "CANARY_CURSOR=true")
	} else if os.Getenv("CANARY_LONG_HISTORY") == "true" {
		if live != "" || os.Getenv("CANARY_SOAK") == "true" || (arm != "gggg" && arm != "rrrr") {
			return fmt.Errorf("unsupported history arm %s", arm)
		}
		cmd.Env = append(cmd.Env, "CANARY_LONG_HISTORY=true")
	}
	if os.Getenv("CANARY_SOAK") == "true" {
		if live != "" || (arm != "gggg" && arm != "rrrr") {
			return fmt.Errorf("unsupported soak arm %s", arm)
		}
		cmd.Env = append(cmd.Env, "CANARY_SOAK=true")
	}
	if live != "" {
		if err := replace(ctx, c, impl, live, dir, cmd, check); err != nil {
			return err
		}
		return check("after")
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

const (
	localActivity = "CANARY_LOCAL_ACTIVITY=true"
	localLoss     = "CANARY_LOCAL_LOSS=true"
	localHistory  = "CANARY_LOCAL_HISTORY=true"
	childHistory  = "CANARY_CHILD_HISTORY=true"
	policyHistory = "CANARY_POLICY_HISTORY=true"
	resetHandoff  = "CANARY_RESET_HANDOFF=true"
	timerHandoff  = "CANARY_TIMER_HANDOFF=true"
	retryHistory  = "CANARY_RETRY_HISTORY=true"
	windowHistory = "CANARY_WINDOW_HISTORY=true"
	windowCrash   = "CANARY_WINDOW_CRASH=true"
	windowSubmit  = "CANARY_WINDOW_SUBMIT=true"
	windowLoss    = "CANARY_WINDOW_LOSS=true"
	signalHistory = "CANARY_SIGNAL_HISTORY=true"
	timerExpiry   = "CANARY_TIMER_EXPIRY=true"
	searchSwap    = "CANARY_SEARCH_SWAP=true"
	searchPages   = "CANARY_SEARCH_PAGES=true"
)

func searchRole(arm, change string) string {
	if change != "" {
		return "frontend"
	}
	switch arm {
	case "gggg", "rrgg":
		return "frontend"
	case "grgg", "rggg":
		return "history"
	}
	return ""
}

// dedicatedMode validates isolated probes before any server starts. Other
// scenarios keep their own option combinations and subprocess environment.
func dedicatedMode(arm, live string, env []string) (string, error) {
	const reset = "CANARY_RESET_SIGNALS=true"
	const search = "CANARY_SEARCH_ATTRIBUTES=true"
	var mode string
	var swap, loss, pages, expiry, crashWindow, submit, lostReply, above bool
	var change string
	var control string
	for _, entry := range env {
		if strings.HasPrefix(entry, "CANARY_RETRY_CONTROL=") {
			control = strings.TrimPrefix(entry, "CANARY_RETRY_CONTROL=")
		}
		if strings.HasPrefix(entry, "CANARY_POLICY_CHILDREN=") {
			if entry != "CANARY_POLICY_CHILDREN=11" {
				return "", fmt.Errorf("unsupported policy count")
			}
			above = true
		}
		switch entry {
		case "CANARY_RETRY=true", "CANARY_WINDOW=true", "CANARY_CHILD_CANCEL=true", "CANARY_SIGNAL_CHAIN=true", "CANARY_TIMER_TIMEOUT=true", reset, search, localActivity, resetHandoff, timerHandoff, retryHistory, windowHistory, signalHistory, localHistory, childHistory, policyHistory:
			mode = entry
		case windowLoss:
			lostReply = true
		case windowSubmit:
			submit = true
		case windowCrash:
			crashWindow = true
		case timerExpiry:
			expiry = true
		case searchSwap:
			swap = true
		case searchPages:
			pages = true
		case localLoss:
			loss = true
		}
		if strings.HasPrefix(entry, "CANARY_SEARCH_CHANGE=") {
			change = strings.TrimPrefix(entry, "CANARY_SEARCH_CHANGE=")
		}
	}
	if control != "" && (mode != retryHistory || (control != "same" && control != "none" && control != "swap")) {
		return "", fmt.Errorf("invalid retry control")
	}
	if above && mode != policyHistory {
		return "", fmt.Errorf("policy count requires the dedicated policy handoff")
	}
	if change != "" && (!pages || (change != "control" && change != "swap") ||
		(arm != "gggg" && (change != "swap" || arm != "rggg"))) {
		return "", fmt.Errorf("invalid search membership arm")
	}
	if pages && (!swap || (change == "" && arm != "gggg" && arm != "rrgg")) {
		return "", fmt.Errorf("search pages require Frontend replacement")
	}
	if lostReply && (!crashWindow || submit) {
		return "", fmt.Errorf("lost reply requires isolated window crash")
	}
	if submit && !crashWindow {
		return "", fmt.Errorf("offline submission requires a window crash")
	}
	if crashWindow && mode != windowHistory {
		return "", fmt.Errorf("window crash requires window handoff")
	}
	if expiry && mode != timerHandoff {
		return "", fmt.Errorf("timer expiry requires History handoff")
	}
	if (swap && mode != search) || (loss && mode != localActivity) {
		return "", fmt.Errorf("search swap or local loss missing its dedicated mode")
	}
	if mode == "" {
		return "", nil
	}
	mixed := mode == reset && (arm == "grgg" || arm == "rggg" || arm == "rrgg")
	valid := arm == "gggg" || arm == "rrrr" || mixed
	if mode == resetHandoff || mode == timerHandoff || mode == retryHistory || mode == windowHistory || mode == signalHistory || mode == localHistory || mode == childHistory || mode == policyHistory {
		valid = arm == "gggg" || arm == "grgg"
	}
	if swap {
		valid = searchRole(arm, change) != ""
	}
	if live != "" || !valid {
		return "", fmt.Errorf("unsupported arm %s for %s", arm, mode)
	}
	for _, entry := range env {
		if mode == retryHistory && control == "swap" && entry == "CANARY_RETRY_STAMP=true" {
			continue
		}
		if (lostReply && entry == windowLoss) || (submit && entry == windowSubmit) || (crashWindow && entry == windowCrash) || (expiry && entry == timerExpiry) || (swap && entry == searchSwap) || (loss && entry == localLoss) ||
			(pages && entry == searchPages) || (change != "" && entry == "CANARY_SEARCH_CHANGE="+change) {
			continue
		}
		if entry != mode && strings.HasPrefix(entry, "CANARY_") && (mode == search || strings.HasSuffix(entry, "=true")) {
			return "", fmt.Errorf("%s requires isolated flags", mode)
		}
	}
	return mode, nil
}
