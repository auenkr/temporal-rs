package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const signalRustAddress = "127.0.0.1:9233"

// Keep both Frontends alive, with one History owner at a time.
func mixedWorkflowFrontends(ctx context.Context, c *cluster.Cluster, env []string) (err error) {
	held := os.Getenv("EVALS_MIXED_HELD_UPDATE") == "true"
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" ||
		os.Getenv("DBNAME") != "temporal_business_ids" || os.Getenv("VISIBILITY_DBNAME") != "temporal_visibility_business_ids" ||
		(!held && os.Getenv("EVALS_SWS_CONCURRENT") != "true") {
		return fmt.Errorf("mixed workflow retries require disposable concurrent Actions fixture")
	}
	pids := c.PIDs()
	conn, err := grpc.NewClient("passthrough:///"+cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	api := wf.NewWorkflowServiceClient(conn)
	ns := "sws-" + uuid.NewString()
	reload := held && os.Getenv("EVALS_RESET_RELOAD") == "true"
	if reload || (held && os.Getenv("EVALS_RESET_CONFIG_SWAP") == "true") {
		ns = "reset-export"
	}
	names := []string{ns}
	if reload {
		names = append(names, "reset-control")
	}
	if !held {
		names = append(names, backoffNamespace)
	}
	for _, name := range names {
		if _, err := api.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
			Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		}); err != nil {
			return err
		}
	}
	second := restoreCluster{
		name:   "sws",
		config: filepath.Join("..", "rust", "crates", "temporal-config", "src", "config_template_embedded.yaml"),
		env: append(env[:len(env):len(env)], "FRONTEND_GRPC_PORT=9233", "FRONTEND_MEMBERSHIP_PORT=9933",
			"FRONTEND_HTTP_PORT=9243", "CLUSTER_RPC_ADDRESS="+cluster.FrontendAddress, "CLUSTER_HTTP_ADDRESS=127.0.0.1:7243"),
	}
	cmd, err := second.launch(ctx, os.Getenv("NAMESPACE_FRONTEND"), "rust", "frontend")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, stopRestoreServer(cmd)) }()
	if err := c.ExpectSecondFrontend(ctx, signalRustAddress); err != nil {
		return err
	}
	history := cluster.Go
	if os.Getenv("CHASM_RUST_HISTORY") == "true" {
		history = cluster.Rust
	}
	verify := func() error {
		for role, pid := range map[string]int{"frontend": pids["frontend"], "history": pids["history"]} {
			if c.PIDs()[role] != pid {
				return fmt.Errorf("%s process changed", role)
			}
			if role == "history" && history == cluster.Rust {
				if err := verifyRustProcess(role, pid); err != nil {
					return err
				}
				continue
			}
			binary, err := os.Stat(os.Getenv("GO_SERVER"))
			if err != nil {
				return err
			}
			process, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
			if err != nil || !os.SameFile(binary, process) {
				return fmt.Errorf("expected Go %s pid %d: %v", role, pid, err)
			}
		}
		return verifyRustProcess("frontend", cmd.Process.Pid)
	}
	if err := verify(); err != nil {
		return err
	}
	if held && os.Getenv("EVALS_HANDOFF_SLOW_START") == "true" {
		if err := slowStarts(ctx, ns, api, c, history); err != nil {
			return err
		}
		return verify()
	}
	if running, due, offline := os.Getenv("EVALS_HANDOFF_RUNNING") != "", os.Getenv("EVALS_HANDOFF_DUE") != "", os.Getenv("EVALS_HANDOFF_OFFLINE") != ""; held && (running || due || offline || os.Getenv("EVALS_HANDOFF_HISTORY") == "true") {
		replaced, handoff := 0, plannedHistoryHandoff
		if running {
			handoff = plannedRunningHandoff
		} else if due {
			handoff = plannedDueHandoff
		} else if offline {
			handoff = plannedOfflineHandoff
		}
		if err := handoff(ctx, ns, api, c, history, func(next string) error {
			before := c.PIDs()
			if err := c.SwapHistory(ctx, next); err != nil {
				return err
			}
			after := c.PIDs()
			for role, pid := range before {
				if after[role] == 0 || (role == "history") != (after[role] != pid) {
					return fmt.Errorf("unexpected process change: %v -> %v", before, after)
				}
			}
			pids["history"], history = after["history"], next
			replaced++
			return verify()
		}); err != nil {
			return err
		}
		if err := verify(); err != nil {
			return err
		}
		fmt.Printf("Handoff History replaced=%d owner=%s\n", replaced, history)
		return nil
	}
	if held && os.Getenv("EVALS_PLANNED_HANDOFF") == "true" {
		if err := plannedMatchingHandoff(ctx, ns, api, c); err != nil {
			return err
		}
		if err := verify(); err != nil {
			return err
		}
		fmt.Printf("Handoff History %s unchanged pid=%d\n", history, pids["history"])
		return nil
	}
	if held && os.Getenv("EVALS_FRONTEND_MEMBERS") == "true" {
		if err := pairedFrontendMembers(ctx, conn); err != nil {
			return err
		}
		if os.Getenv("EVALS_MEMBER_PAGES") == "true" {
			restart := func(survivor func(int) error) error {
				old := cmd.Process.Pid
				if err := stopRestoreServer(cmd); err != nil {
					return err
				}
				cmd = nil
				if survivor != nil {
					if err := survivor(0); err != nil {
						return err
					}
				}
				replacement, err := second.launch(ctx, os.Getenv("NAMESPACE_FRONTEND"), "rust-restart", "frontend")
				cmd = replacement
				if err != nil {
					return err
				}
				if old == cmd.Process.Pid {
					return fmt.Errorf("Rust Frontend did not restart")
				}
				if err := c.WaitForFrontendPair(ctx); err != nil {
					return err
				}
				if err := verify(); err != nil {
					return err
				}
				if err := c.StopService("frontend"); err != nil {
					return err
				}
				if survivor != nil {
					if err := survivor(1); err != nil {
						return err
					}
				}
				if err := c.StartService(ctx, "frontend"); err != nil {
					return err
				}
				if pids["frontend"] == c.PIDs()["frontend"] {
					return fmt.Errorf("Go Frontend did not restart")
				}
				pids["frontend"] = c.PIDs()["frontend"]
				return verify()
			}
			if os.Getenv("EVALS_SHUTDOWN_SESSION") == "true" {
				if err := shutdownSessionPair(ctx, ns, api, c, restart); err != nil {
					return err
				}
				return verify()
			}
			if os.Getenv("EVALS_SHUTDOWN_WORKER") == "true" {
				if err := shutdownWorkerPair(ctx, ns, api, restart); err != nil {
					return err
				}
				return verify()
			}
			if os.Getenv("EVALS_SDK_UPDATES") == "true" {
				if err := sdkUpdateHandoff(ctx, ns, api, restart); err != nil {
					return err
				}
				return verify()
			}
			if err := frontendMemberPages(ctx, ns, restart); err != nil {
				return err
			}
			if err := pairedFrontendMembers(ctx, conn); err != nil {
				return err
			}
		}
		return verify()
	}
	if held && os.Getenv("EVALS_DESCRIBE_QUEUE") == "true" {
		if os.Getenv("EVALS_GAP_HISTORY") == "true" {
			matching := os.Getenv("EVALS_FIXED_MATCHING")
			if matching != cluster.Go && matching != cluster.Rust {
				return fmt.Errorf("invalid fixed Matching %q", matching)
			}
			binary := os.Getenv("GO_SERVER")
			if matching == cluster.Rust {
				binary = os.Getenv("NAMESPACE_FRONTEND")
			}
			expected, err := os.Stat(binary)
			if err != nil {
				return err
			}
			actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pids["matching"]))
			if err != nil || !os.SameFile(actual, expected) {
				return fmt.Errorf("unexpected Matching process %v: %v", pids, err)
			}
			rustConn, err := grpc.NewClient("passthrough:///"+signalRustAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
			if err != nil {
				return err
			}
			defer rustConn.Close()
			peer := cluster.Rust
			if history == cluster.Rust {
				peer = cluster.Go
			}
			both := os.Getenv("EVALS_GAP_BOTH") == "true"
			for step, next := range []string{history, peer, peer, history} {
				previous := history
				nextMatching := matching
				if both && previous != next {
					nextMatching = cluster.Rust
					if matching == cluster.Rust {
						nextMatching = cluster.Go
					}
				}
				first, second := "history", "matching"
				if both && (step == 1 || step == 2) {
					first, second = second, first
				}
				replace := func(service string) error {
					var err error
					if service == "history" {
						err = c.SwapHistory(ctx, next)
					} else {
						err = c.SwapMatching(ctx, nextMatching)
					}
					if err != nil {
						return err
					}
					after := c.PIDs()
					for role, pid := range pids {
						if after[role] == 0 || (role == service) != (after[role] != pid) {
							return fmt.Errorf("unexpected process change: %v -> %v", pids, after)
						}
					}
					pids[service] = after[service]
					if service == "history" {
						history = next
					}
					return verify()
				}
				swap := func(midpoint func() error) error {
					if err := replace(first); err != nil {
						return err
					}
					if !both {
						return nil
					}
					if err := midpoint(); err != nil {
						return fmt.Errorf("after %s replacement: %w", first, err)
					}
					return replace(second)
				}
				if err := gapRestart(ctx, c, ns, matching, nextMatching, api, wf.NewWorkflowServiceClient(rustConn), swap); err != nil {
					return fmt.Errorf("History %s to %s: %w", previous, next, err)
				}
				if c.PIDs()["matching"] != pids["matching"] {
					return fmt.Errorf("Matching changed during History handoff")
				}
				if both {
					fmt.Printf("Gap both first=%s history=%s->%s matching=%s->%s rustCompletion=%s\n", first, previous, next, matching, nextMatching, os.Getenv("CHASM_RUST_HISTORY"))
					matching = nextMatching
				} else {
					fmt.Printf("Gap History %s to %s matching=%s pid=%d rustCompletion=%s\n", previous, next, matching, pids["matching"], os.Getenv("CHASM_RUST_HISTORY"))
				}
			}
			return verify()
		}
		if err := describeQueueModes(ctx, ns, api, c); err != nil {
			return err
		}
		return verify()
	}
	if reload || (held && os.Getenv("EVALS_RESET_CONFIG_SWAP") == "true") {
		return resetConfigSwap(ctx, c, ns, history, pids, func(next string) error {
			history = next
			return verify()
		})
	}
	exit := held && os.Getenv("EVALS_SDK_UPDATE_HISTORY") == "true" && os.Getenv("EVALS_SDK_HISTORY_EXIT") == "true"
	control := os.Getenv("EVALS_SDK_GO_CONTROL") == "true"
	var afterReap func() error
	var replace func(context.Context) error
	if held && os.Getenv("EVALS_SWAP_ACCEPTED_HISTORY") == "true" {
		replace = func(ctx context.Context) error {
			previous, next := history, cluster.Rust
			if previous == cluster.Rust {
				next = cluster.Go
			}
			old := pids["history"]
			if exit {
				if err := verify(); err != nil {
					return err
				}
				if control {
					next = cluster.Go
				}
				pid, err := c.CrashCanaryService("history")
				if err != nil || pid != old {
					return fmt.Errorf("History SIGKILL pid=%d expected=%d: %v", pid, old, err)
				}
				fmt.Printf("SDK History reaped pid=%d impl=%s\n", pid, previous)
				if afterReap != nil {
					if err := afterReap(); err != nil {
						return err
					}
				}
				if err := c.StartStoppedHistory(ctx, next); err != nil {
					return err
				}
			} else if err := c.SwapHistory(ctx, next); err != nil {
				return err
			}
			after := c.PIDs()
			for role, pid := range pids {
				if after[role] == 0 || (role == "history") != (after[role] != pid) {
					return fmt.Errorf("unexpected process change: %v -> %v", pids, after)
				}
			}
			pids["history"], history = after["history"], next
			if err := verify(); err != nil {
				return err
			}
			fmt.Printf("Accepted update History replacement %s->%s pid=%d->%d\n", previous, next, old, pids["history"])
			return nil
		}
	}
	if held && os.Getenv("EVALS_SDK_UPDATE_HISTORY") == "true" {
		if replace == nil {
			return fmt.Errorf("SDK History fixture requires sequential replacements")
		}
		if exit {
			if err := sdkHistoryExit(ctx, ns, api, func(hook func() error) error {
				afterReap = hook
				defer func() { afterReap = nil }()
				return replace(ctx)
			}, control); err != nil {
				return err
			}
			return verify()
		}
		if err := sdkUpdateHistory(ctx, ns, api, replace); err != nil {
			return err
		}
		return verify()
	}
	scenario := "SignalWithStart"
	if held {
		scenario = "Update-with-Start"
		creators := []string{cluster.Go, cluster.Rust}
		if os.Getenv("EVALS_DISTINCT_UPDATE_CREATE") == "true" {
			creators = []string{"distinct"}
		} else if os.Getenv("EVALS_RACE_UPDATE_CREATE") == "true" {
			creators = []string{"race"}
		}
		var loss *admissionLoss
		signalLoss := os.Getenv("EVALS_SIGNAL_REPLACEMENT") == "true" || os.Getenv("EVALS_RESET_REPLACEMENT") == "true"
		if signalLoss && (replace != nil || os.Getenv("EVALS_ADMITTED_FRONTEND_LOSS") == "true") {
			return fmt.Errorf("signal replacement requires an isolated Frontend loss")
		}
		if signalLoss || os.Getenv("EVALS_ADMITTED_FRONTEND_LOSS") == "true" {
			if !signalLoss && (replace != nil || os.Getenv("EVALS_CANCEL_UPDATE_START") != "true" || os.Getenv("EVALS_MULTI_WAITS") != "true") {
				return fmt.Errorf("frontend loss requires the isolated multi-wait probe and stable History")
			}
			loss = &admissionLoss{}
			var old int
			loss.crash = func(impl string) error {
				if err := verify(); err != nil {
					return err
				}
				if impl == cluster.Go {
					old = pids["frontend"]
					return c.CrashService("frontend")
				}
				if impl != cluster.Rust {
					return fmt.Errorf("unexpected loss target %q", impl)
				}
				old = cmd.Process.Pid
				if err := cmd.Process.Kill(); err != nil {
					return err
				}
				if err := cmd.Wait(); err == nil || cmd.ProcessState.ExitCode() != -1 {
					return fmt.Errorf("expected killed Rust Frontend: %v", err)
				}
				cmd = nil
				return nil
			}
			loss.restart = func(impl string) error {
				var current int
				if impl == cluster.Go {
					if err := c.StartService(ctx, "frontend"); err != nil {
						return err
					}
					current = c.PIDs()["frontend"]
					pids["frontend"] = current
				} else {
					restarted, err := second.launch(ctx, os.Getenv("NAMESPACE_FRONTEND"), "rust-rejoined", "frontend")
					if err != nil {
						return err
					}
					cmd = restarted
					current = cmd.Process.Pid
					if err := c.WaitForFrontendPair(ctx); err != nil {
						return err
					}
				}
				if current == old {
					return fmt.Errorf("frontend PID unchanged: %d", old)
				}
				if err := verify(); err != nil {
					return err
				}
				fmt.Printf("Frontend loss target=%s pid=%d->%d stable_history=%d\n", impl, old, current, pids["history"])
				return nil
			}
		}
		if os.Getenv("EVALS_ADMITTED_HISTORY_LOSS") == "true" || os.Getenv("EVALS_BEFORE_ADMISSION") == "true" {
			if replace != nil || loss != nil || os.Getenv("EVALS_CANCEL_UPDATE_START") != "true" || os.Getenv("EVALS_MULTI_WAITS") != "true" {
				return fmt.Errorf("history loss requires isolated multi-wait probes and stable Frontends")
			}
			loss = &admissionLoss{history: true}
			loss.crash = func(impl string) error {
				if err := verify(); err != nil {
					return err
				}
				if err := c.CrashService("history"); err != nil {
					return err
				}
				if _, err := os.Stat(fmt.Sprintf("/proc/%d", pids["history"])); !os.IsNotExist(err) {
					return fmt.Errorf("history PID %d still present: %v", pids["history"], err)
				}
				return nil
			}
			loss.restart = func(impl string) error {
				previous, next := history, cluster.Rust
				if previous == cluster.Rust {
					next = cluster.Go
				}
				old := pids["history"]
				if err := c.StartStoppedHistory(ctx, next); err != nil {
					return err
				}
				after := c.PIDs()
				for role, pid := range pids {
					if after[role] == 0 || (role == "history") != (after[role] != pid) {
						return fmt.Errorf("unexpected process change: %v -> %v", pids, after)
					}
				}
				pids["history"], history = after["history"], next
				if err := verify(); err != nil {
					return err
				}
				stage := "Admitted"
				if os.Getenv("EVALS_BEFORE_ADMISSION") == "true" {
					stage = "Pre-admission"
				}
				fmt.Printf("%s History loss frontend=%s %s->%s reaped=%d new=%d\n", stage, impl, previous, next, old, after["history"])
				return nil
			}
		}
		for _, creator := range creators {
			if signalLoss {
				if err := signalReplacement(ctx, ns, creator, loss); err != nil {
					return fmt.Errorf("signal replacement %s: %w", creator, err)
				}
				continue
			}
			if err := runHeldUpdate(ctx, api, ns, creator, true, replace, loss); err != nil {
				return fmt.Errorf("mixed held update creator=%s: %w", creator, err)
			}
		}
	} else if os.Getenv("EVALS_SWS_DISTINCT") == "true" {
		for _, name := range []string{ns, backoffNamespace} {
			if err := distinctSignalCreate(ctx, api, name); err != nil {
				return fmt.Errorf("distinct SignalWithStart namespace=%s: %w", name, err)
			}
		}
	} else if err := createDelayedWithSignal(ctx, api, ns, "mixed"); err != nil {
		return err
	}
	if err := verify(); err != nil {
		return err
	}
	fmt.Printf("Mixed %s verified go=%d rust=%d history=%d rust_history=%s\n",
		scenario, pids["frontend"], cmd.Process.Pid, pids["history"], os.Getenv("CHASM_RUST_HISTORY"))
	return nil
}

// Compare the entire closed history through both listeners, including the
// implicit current run on Rust and the explicit run on Go.
func mixedSignalReadback(ctx context.Context, api wf.WorkflowServiceClient, ns string, run *commonpb.WorkflowExecution, events int) error {
	conn, err := grpc.NewClient("passthrough:///"+signalRustAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	goHistory, err := fullLocalHistory(ctx, api, ns, run)
	if err != nil {
		return err
	}
	rustHistory, err := fullLocalHistory(ctx, wf.NewWorkflowServiceClient(conn), ns, &commonpb.WorkflowExecution{WorkflowId: run.WorkflowId})
	if err != nil || len(goHistory.GetEvents()) != events || !proto.Equal(goHistory, rustHistory) {
		return fmt.Errorf("mixed readback go=%v rust=%v err=%v", goHistory, rustHistory, err)
	}
	return nil
}
