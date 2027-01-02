// Command evals runs scenarios against a Temporal cluster made of Go and Rust services.
//
//	evals run -out result.json            run all scenarios; FRONTEND_IMPL, HISTORY_IMPL,
//	                                      MATCHING_IMPL and WORKER_IMPL select go (default) or rust
//	evals compare baseline.json cand.json print a Markdown comparison
//	evals negative -out-dir dir           check that each unported Rust service makes a run fail
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/report"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
)

const scenarioTimeout = 3 * time.Minute

func main() {
	if len(os.Args) < 2 {
		fatal(errors.New("usage: evals run|compare|negative"))
	}
	var err error
	switch command, args := os.Args[1], os.Args[2:]; command {
	case "raw-relay":
		err = runRawRelay(args)
	case "history-continuity":
		if len(args) != 0 {
			fatal(errors.New("history-continuity takes one JSON array on stdin"))
		}
		err = historyContinuity(os.Stdin, os.Stdout)
	case "reader-readiness":
		err = readerReadinessCommand(args, os.Stdin, os.Stdout, os.Stderr)
	case "session-loss-worker":
		err = sessionLossWorker(args)
	case "timer-effect-worker":
		err = runTimerEffectWorker(args)
	case "global-restore":
		err = globalRestore()
	case "namespace-replication":
		err = namespaceReplication()
	case "namespace-smoke":
		err = namespaceSmoke()
	case "run":
		err = runCommand(args)
	case "compare":
		err = compareCommand(args)
	case "negative":
		err = negativeCommand(args)
	default:
		err = fmt.Errorf("unknown command %q", command)
	}
	if err != nil {
		fatal(err)
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "evals:", err)
	os.Exit(1)
}

func runCommand(args []string) error {
	flags := flag.NewFlagSet("run", flag.ExitOnError)
	out := flags.String("out", "result.json", "result file")
	logs := flags.String("logs", "logs", "directory for server logs")
	label := flags.String("label", "run", "name of this run in comparisons")
	isolated := flags.Bool("isolated-worker", false, "give the Rust Worker a dedicated eval namespace")
	iterations := flags.Int("iterations", 10, "iterations of each repeatable scenario")
	_ = flags.Parse(args)

	impl := map[string]string{}
	for _, service := range cluster.Services {
		name := strings.ToUpper(service) + "_IMPL"
		switch value := getenv(name, cluster.Go); value {
		case cluster.Go, cluster.Rust:
			impl[service] = value
		default:
			return fmt.Errorf("%s must be go or rust, not %q", name, value)
		}
	}
	if *isolated && (impl["worker"] != cluster.Rust || getenv("EVALS_SCENARIO", "all") != "all") {
		return errors.New("-isolated-worker requires a Rust Worker and the full scenario set")
	}
	result, err := run(*label, impl, *logs, *iterations, *isolated)
	if writeErr := result.Write(*out); writeErr != nil {
		return errors.Join(err, writeErr)
	}
	return err
}

// run always returns a result, and an error unless every scenario passed.
func run(label string, impl map[string]string, logs string, iterations int, isolated bool) (*report.Result, error) {
	started := time.Now()
	result := &report.Result{
		SchemaVersion: 1,
		Label:         label,
		Commit:        os.Getenv("GITHUB_SHA"),
		StartedAt:     started.UTC(),
		Status:        report.Failed,
		Services:      map[string]report.Service{},
		Scenarios:     []report.Scenario{},
	}
	for service, name := range impl {
		result.Services[service] = report.Service{Impl: name}
	}
	err := runScenarios(result, impl, logs, iterations, isolated)
	result.DurationMS = report.Milliseconds(time.Since(started))
	if err != nil {
		result.Error = err.Error()
		return result, err
	}
	failed := 0
	for _, s := range result.Scenarios {
		if s.Status != report.Passed {
			failed++
		}
	}
	if failed > 0 {
		return result, fmt.Errorf("%d of %d scenarios failed", failed, len(result.Scenarios))
	}
	result.Status = report.Passed
	fmt.Printf("%s: all %d scenarios passed\n", label, len(result.Scenarios))
	return result, nil
}

func runScenarios(result *report.Result, impl map[string]string, logs string, iterations int, isolated bool) (err error) {
	ctx := context.Background()
	cleanupTLS, err := cluster.PrepareSchedulerTLS()
	if err != nil {
		return err
	}
	defer cleanupTLS()
	if os.Getenv("HISTORY_TRACE") == "true" {
		if err := os.Setenv("HISTORY_PEERS", filepath.Join(os.Getenv("RESULTS"), "history-peers", impl["history"])); err != nil {
			return err
		}
	}
	serverEnv, err := serverEnvironment()
	if err != nil {
		return err
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "matching_cassandra" || focus == "rename_rpc" || (focus == "build_handoff" && os.Getenv("MATCHING_CASSANDRA_CONFIG") != "") {
		config := os.Getenv("MATCHING_CASSANDRA_CONFIG")
		if !filepath.IsAbs(config) {
			return errors.New("matching_cassandra requires an absolute MATCHING_CASSANDRA_CONFIG")
		}
		serverEnv = append(serverEnv, "TEMPORAL_SERVER_CONFIG_FILE_PATH="+config)
	}
	if os.Getenv("EVALS_SCENARIO") == "history_replicate_state" {
		config := filepath.Join(os.Getenv("RUNNER_TEMP"), "state.yaml")
		if os.Getenv("GITHUB_ACTIONS") != "true" || !filepath.IsAbs(config) || os.Getenv("SQL_HOST") != "127.0.0.1" || impl["frontend"] != cluster.Go || impl["worker"] != cluster.Go || impl["matching"] != cluster.Go {
			return errors.New("history replication requires disposable Actions storage and Go peers")
		}
		serverEnv = append(serverEnv, "TEMPORAL_SERVER_CONFIG_FILE_PATH="+config)
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "frontend_s3" || focus == "frontend_gcs" {
		config := os.Getenv("ARCHIVE_S3_CONFIG")
		if focus == "frontend_gcs" {
			config = os.Getenv("ARCHIVE_GCS_CONFIG")
		}
		if os.Getenv("GITHUB_ACTIONS") != "true" || !filepath.IsAbs(config) || os.Getenv("SQL_HOST") != "127.0.0.1" || impl["history"] != cluster.Go || impl["worker"] != cluster.Go || impl["matching"] != cluster.Go {
			return errors.New("cloud archive requires disposable Actions storage and Go peers")
		}
		serverEnv = append(serverEnv, "TEMPORAL_SERVER_CONFIG_FILE_PATH="+config)
		if focus == "frontend_gcs" {
			serverEnv = append(serverEnv, "STORAGE_EMULATOR_HOST=http://127.0.0.1:4443")
		} else {
			serverEnv = append(serverEnv, "AWS_EC2_METADATA_DISABLED=true", "AWS_ACCESS_KEY_ID=archive-fixture", "AWS_SECRET_ACCESS_KEY=archive-fixture-only")
		}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_sync" {
		// The registry negative control launches an unimplemented service in its own DB pair.
		db := os.Getenv("DBNAME")
		if os.Getenv("GITHUB_ACTIONS") != "true" || (db != "temporal_baseline" && db != "temporal_rust_history" && db != "temporal_negative") ||
			os.Getenv("VISIBILITY_DBNAME") != "temporal_visibility_"+strings.TrimPrefix(db, "temporal_") {
			return errors.New("history_sync requires disposable Actions databases")
		}
		template, err := os.ReadFile("../rust/crates/temporal-config/src/config_template_embedded.yaml")
		if err != nil {
			return err
		}
		config := filepath.Join(os.Getenv("RUNNER_TEMP"), "history-sync.yaml")
		if err := os.WriteFile(config, []byte(strings.Replace(string(template), "enableGlobalNamespace: false", "enableGlobalNamespace: true", 1)), 0600); err != nil {
			return err
		}
		serverEnv = append(serverEnv, "TEMPORAL_SERVER_CONFIG_FILE_PATH="+config)
	}
	namespace := "evals-" + uuid.NewString()
	if os.Getenv("EVALS_SCENARIO") == "history_time_write" {
		namespace = "frontend-pause-enabled"
	}
	application := os.Getenv("EVALS_SCENARIO") == "application_worker"
	applicationCandidate := application && os.Getenv("APPLICATION_IMPL") != ""
	rustDriver := applicationCandidate && os.Getenv("APPLICATION_IMPL") == "rust" && os.Getenv("APPLICATION_DRIVER") == "rust"
	if applicationCandidate && !rustDriver {
		for _, service := range cluster.Services {
			if impl[service] != impl["worker"] {
				return errors.New("application comparison requires uniform service implementations")
			}
		}
	}
	if isolated || (applicationCandidate && impl["worker"] == cluster.Rust) {
		serverEnv = append(serverEnv, "TEMPORAL_WORKER_BATCH_NAMESPACE="+namespace)
	}
	replyLog := filepath.Join(logs, "history-start-replies.log")
	if os.Getenv("EVALS_SCENARIO") == "frontend_start" && os.Getenv("EVALS_UNMODIFIED_GO") != "1" {
		serverEnv = append(serverEnv, "EVALS_FRONTEND_REPLY_LOG="+replyLog)
	}
	boot := impl
	if os.Getenv("EVALS_SCENARIO") == "history_time" {
		boot = maps.Clone(impl)
		boot["history"] = cluster.Go
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: map[string]string{
			cluster.Go:   os.Getenv("GO_SERVER"),
			cluster.Rust: os.Getenv("RUST_SERVER"),
		},
		Impl:   boot,
		Env:    serverEnv,
		LogDir: logs,
	})
	if err != nil {
		return fmt.Errorf("start cluster: %w", err)
	}
	defer func() {
		if stopErr := c.Stop(); stopErr != nil {
			err = errors.Join(err, fmt.Errorf("stop cluster: %w", stopErr))
		}
	}()
	var historyTime scenarios.Scenario
	if os.Getenv("EVALS_SCENARIO") == "history_time" {
		historyTime, err = scenarios.SeedHistoryTime(ctx, c, impl["history"])
		if err != nil {
			return err
		}
	}
	for service, pid := range c.PIDs() {
		entry := report.Service{Impl: impl[service], PID: pid}
		if runtime.GOOS == "linux" {
			path, err := verifiedExecutable(pid, impl[service])
			if err != nil {
				return fmt.Errorf("verify %s: %w", service, err)
			}
			entry.Executable = path
		}
		result.Services[service] = entry
	}

	if application && os.Getenv("APPLICATION_IMPL") == "rust" {
		if rustDriver {
			return runRustDriver(ctx, namespace, result, iterations)
		}
		if impl["worker"] != cluster.Rust {
			return errors.New("Rust application requires all Rust services")
		}
		return runRustApplication(ctx, c, namespace, result, iterations)
	}
	env := &scenarios.Env{Cluster: c}
	if focus := os.Getenv("EVALS_SCENARIO"); focus != "frontend_gateway" && focus != "frontend_roles" && focus != "frontend_lifecycle" {
		env, err = scenarios.SetupNamespace(ctx, c, namespace)
		if err != nil {
			return fmt.Errorf("set up scenarios: %w", err)
		}
		defer env.Close()
	}
	var batchOwner string
	if isolated {
		env.BatchOwner = &batchOwner
	}
	selected := scenarios.All
	if os.Getenv("EVALS_SCENARIO") == "history_eager_peers" {
		selected = nil
		for _, scenario := range scenarios.All {
			switch scenario.Name {
			case "workflow_activity", "child_workflow", "cancellation", "visibility_list":
				selected = append(selected, scenario)
			}
		}
		selected = append(selected, scenarios.EagerFallbacks()...)
		selected = append(selected, scenarios.EagerMixed, scenarios.HistoryEagerCancel)
		initial := impl["history"]
		replace := func(ctx context.Context, name string) error {
			dir := os.Getenv("HISTORY_PEERS")
			if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || dir == "" {
				return errors.New("eager replacement requires isolated Actions storage and peer traces")
			}
			window := filepath.Join(dir, "window")
			if err := os.Remove(window); err != nil {
				return err
			}
			if err := historyPeerProof(ctx, dir, name, impl["history"], "after", c.PIDs()); err != nil {
				return err
			}
			next := cluster.Go
			if strings.HasSuffix(name, "-back-replace") {
				next = initial
			}
			if err := c.SwapHistory(ctx, next); err != nil {
				return err
			}
			resumed := name + "-resumed"
			if err := historyPeerProof(ctx, dir, resumed, next, "before", c.PIDs()); err != nil {
				return err
			}
			if err := os.WriteFile(window+".tmp", []byte(resumed), 0600); err != nil {
				return err
			}
			return os.Rename(window+".tmp", window)
		}
		selected = append(selected, scenarios.VersionedEager(replace)...)
	}
	var writes scenarios.HistoryTimeWrites
	var options scenarios.HistoryOptions
	var chain scenarios.OptionsChain
	if os.Getenv("EVALS_SCENARIO") == "history_options_continue" {
		selected = []scenarios.Scenario{{Name: "history_options_continue", Run: chain.Step}}
	}
	var concurrent scenarios.ConcurrentReactivation
	if os.Getenv("EVALS_SCENARIO") == "history_reactivation_concurrent" {
		selected = []scenarios.Scenario{{Name: "history_reactivation_concurrent", Run: concurrent.Write}}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_options" {
		selected = []scenarios.Scenario{{Name: "history_options", Run: options.Write}}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_time_write" {
		selected = []scenarios.Scenario{{Name: "history_time_write", Run: writes.Write}}
	}
	if historyTime.Name != "" {
		selected = []scenarios.Scenario{historyTime}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_replicate_state" {
		selected = []scenarios.Scenario{scenarios.HistoryReplicateState}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_standalone_lost_ack_partitions" {
		selected = []scenarios.Scenario{scenarios.HistoryStandaloneLostAckPartitions(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_standalone_reuse_race" {
		selected = []scenarios.Scenario{scenarios.HistoryStandaloneReuseRace(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_standalone_reuse_token" {
		selected = []scenarios.Scenario{scenarios.HistoryStandaloneReuseToken(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_standalone_wait_swap" {
		selected = []scenarios.Scenario{scenarios.HistoryStandaloneWaitSwap(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_standalone_reuse_swap" {
		selected = []scenarios.Scenario{scenarios.HistoryStandaloneReuseSwap(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_standalone_reuse_terminated" {
		selected = []scenarios.Scenario{scenarios.HistoryStandaloneReuseTerminated(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_standalone_reuse_canceled" {
		selected = []scenarios.Scenario{scenarios.HistoryStandaloneReuseCanceled(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_standalone_lost_ack_cancel" {
		selected = []scenarios.Scenario{scenarios.HistoryStandaloneLostAckCancel(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_standalone_lost_ack" {
		selected = []scenarios.Scenario{scenarios.HistoryStandaloneLostAck(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_standalone_unsent_swap" {
		selected = []scenarios.Scenario{scenarios.HistoryStandaloneUnsentSwap(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_standalone_pending_swap" {
		selected = []scenarios.Scenario{scenarios.HistoryStandalonePendingSwap(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_validity" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityValidity}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_standalone_delete" {
		selected = []scenarios.Scenario{scenarios.HistoryStandaloneDelete}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_poll" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityPoll}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_standalone_policies" {
		selected = []scenarios.Scenario{scenarios.HistoryStandalonePolicies}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_standalone_initial" {
		selected = []scenarios.Scenario{scenarios.HistoryStandaloneInitial}
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "history_eager_lost" || focus == "history_eager_lost_swap" || focus == "history_eager_lost_cancel" || focus == "history_eager_completion_loss" || focus == "history_eager_failure_loss" {
		selected = []scenarios.Scenario{scenarios.HistoryEagerLost(focus, impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_eager_lost_combined" {
		selected = []scenarios.Scenario{
			scenarios.HistoryEagerLost("history_eager_lost", impl["history"]),
			scenarios.HistoryEagerLost("history_eager_lost_swap", impl["history"]),
			scenarios.HistoryEagerLost("history_eager_lost_cancel", impl["history"]),
		}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_inactive" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityInactive}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_metrics" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityMetrics}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_force" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityForce}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_start" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityStart}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_terminal" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityTerminal}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_eager_cancel" {
		selected = []scenarios.Scenario{scenarios.HistoryEagerCancel}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_by_id" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityByID(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_update_close" {
		selected = []scenarios.Scenario{scenarios.UpdateClose}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_namespace_mutation" {
		selected = []scenarios.Scenario{scenarios.HistoryNamespaceMutation}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_terminate_direct" {
		selected = []scenarios.Scenario{scenarios.HistoryTerminateDirect()}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_unbind_session" {
		selected = []scenarios.Scenario{scenarios.HistoryUnbindSession(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_sdk_expiry" {
		selected = []scenarios.Scenario{scenarios.HistoryActivitySDKExpiry}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_sdk_checkpoint_clear" {
		selected = []scenarios.Scenario{scenarios.HistoryActivitySDKCheckpointClear}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_sdk_checkpoint" {
		selected = []scenarios.Scenario{scenarios.HistoryActivitySDKCheckpoint}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_live_reset" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityLiveReset}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_sdk_cause" {
		selected = []scenarios.Scenario{scenarios.HistoryActivitySDKCause}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_reset_token" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityResetToken(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_reset_timer" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityResetTimer}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_shortened" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityShortened}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_duration" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityDuration}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_overdue" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityOverdue(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_expiration" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityExpiration}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_timeout_first" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityTimeoutFirst}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_timeout_retention" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityTimeoutRetention}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_paused_final" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityPausedFinal(false)}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_paused_stamp" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityPausedFinal(true)}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_final_failure" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityFinalFailure}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_failure_limits" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityFailureLimits}
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "history_eager_owner" || focus == "history_eager_heartbeat_cancel" || focus == "history_eager_heartbeat_retry" || focus == "history_eager_retry_backoff" || focus == "history_eager_retry_started" {
		selected = []scenarios.Scenario{scenarios.HistoryEagerOwner(impl["history"], focus)}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_eager_timeouts" {
		selected = []scenarios.Scenario{scenarios.HistoryEagerTimeouts}
	}
	switch os.Getenv("EVALS_SCENARIO") {
	case "history_direct_reset":
		selected = []scenarios.Scenario{scenarios.HistoryDirectReset}
	case "history_workflow_pause":
		selected = []scenarios.Scenario{scenarios.HistoryWorkflowPause(impl["history"])}
	case "history_wft_failure":
		selected = []scenarios.Scenario{scenarios.HistoryWFTFailure()}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_eager_takeover" {
		selected = []scenarios.Scenario{scenarios.HistoryEagerTakeover}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_rejection_effects" {
		selected = []scenarios.Scenario{scenarios.HistoryRejectionEffects}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_rejection_swap" {
		selected = []scenarios.Scenario{scenarios.HistoryRejectionSwap}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_delete" {
		selected = []scenarios.Scenario{scenarios.HistoryDelete}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_shard_admin" {
		selected = []scenarios.Scenario{scenarios.HistoryShardAdmin}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_inspection" {
		selected = []scenarios.Scenario{scenarios.HistoryInspection}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_reverse" {
		selected = []scenarios.Scenario{scenarios.HistoryReverse(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_forward" {
		selected = []scenarios.Scenario{scenarios.HistoryForward(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_close" {
		selected = []scenarios.Scenario{scenarios.HistoryClose(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_mutable_poll" {
		selected = []scenarios.Scenario{scenarios.HistoryMutablePoll}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_sticky_reset" {
		selected = []scenarios.Scenario{scenarios.HistoryStickyReset}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_sticky_loss" {
		selected = []scenarios.Scenario{scenarios.HistoryStickyLoss}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_sticky_roundtrip" {
		selected = []scenarios.Scenario{scenarios.HistoryStickyRoundtrip}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_heartbeat_dispatch" {
		selected = []scenarios.Scenario{scenarios.HistoryHeartbeatDispatch}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_ramp" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityRamp}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_routing" {
		selected = []scenarios.Scenario{scenarios.HistoryActivityRouting}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_wft_routing" {
		selected = []scenarios.Scenario{scenarios.HistoryWFTRouting}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_heartbeat_capability" {
		selected = []scenarios.Scenario{scenarios.HistoryHeartbeatCapability}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_task_refresh" {
		selected = []scenarios.Scenario{scenarios.HistoryTaskRefresh}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_verify_child" {
		selected = []scenarios.Scenario{scenarios.HistoryVerifyChild}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_schedule_task" {
		selected = []scenarios.Scenario{scenarios.HistoryScheduleTask}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_signal_with_start" {
		selected = []scenarios.Scenario{scenarios.HistorySignalWithStart}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_remove_signal" {
		selected = []scenarios.Scenario{scenarios.HistoryRemoveSignal}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_task_validity" {
		selected = []scenarios.Scenario{scenarios.HistoryTaskValidity}
	}
	if name := os.Getenv("EVALS_SCENARIO"); name == "history_completion_pages" || name == "history_completion_disabled" || name == "history_completion_replace" {
		selected = []scenarios.Scenario{scenarios.HistoryCompletionPages(name)}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_completion_order" {
		selected = []scenarios.Scenario{scenarios.HistoryCompletionOrder}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_record_child" {
		selected = []scenarios.Scenario{scenarios.HistoryRecordChild}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_raw_v2" {
		selected = []scenarios.Scenario{scenarios.HistoryRawV2(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_info" {
		selected = []scenarios.Scenario{{Name: "frontend_info", Once: true, Run: frontendInfo}}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_reporting" {
		selected = []scenarios.Scenario{{Name: "frontend_reporting", Once: true, Run: frontendReporting}}
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "frontend_roles" || focus == "frontend_lifecycle" {
		selected = []scenarios.Scenario{{Name: focus, Run: frontendRoles}}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_gateway" {
		selected = []scenarios.Scenario{{Name: "frontend_gateway", Run: func(ctx context.Context, env *scenarios.Env) error {
			return frontendGateway(ctx, env.Cluster, impl["frontend"])
		}}}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_pause_time" {
		selected = []scenarios.Scenario{scenarios.FrontendPauseTime}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_config" {
		selected = []scenarios.Scenario{{Name: "frontend_config", Once: true, Run: frontendConfig}}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_rollout" {
		selected = []scenarios.Scenario{{Name: "frontend_rollout", Once: true, Run: frontendRollout}}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_nexus" {
		nexus := scenarios.FrontendNexus()
		lifecycle := nexus.Run
		nexus.Run = func(ctx context.Context, env *scenarios.Env) error {
			if err := lifecycle(ctx, env); err != nil {
				return err
			}
			responses, err := dispatchHTTP(ctx, env.Client.WorkflowService(), env.Client.OperatorService(), env.Namespace)
			if err != nil {
				return err
			}
			if len(responses) != 10 || responses[4].Status != 400 || responses[5].Status != 503 {
				return errors.New("unexpected Nexus worker failure responses")
			}
			return nil
		}
		selected = []scenarios.Scenario{nexus}
	}
	if os.Getenv("EVALS_SCENARIO") == "matching_force" {
		selected = []scenarios.Scenario{scenarios.MatchingForce()}
	}
	if scenario := os.Getenv("EVALS_SCENARIO"); scenario == "matching_hosts" || scenario == "matching_eviction" || scenario == "matching_cancel_fanout" {
		peerImpl := getenv("MATCHING_PEER", cluster.Go)
		peer, err := c.StartMatchingPeer(peerImpl)
		if err != nil {
			return err
		}
		defer peer.Kill()
		pid := peer.PIDs()["matching"]
		path, err := verifiedExecutable(pid, peerImpl)
		if err != nil {
			return err
		}
		fmt.Printf("Matching primary=%s pid=%d peer=%s pid=%d executable=%s\n", impl["matching"], c.PIDs()["matching"], peerImpl, pid, path)
		selected = []scenarios.Scenario{scenarios.MatchingHosts(peer, scenario)}
		if (scenario == "matching_hosts" || scenario == "matching_eviction") && os.Getenv("MATCHING_POLL_METRICS") == "true" {
			selected = []scenarios.Scenario{scenarios.MatchingPollHosts(peer, impl["matching"]+"-"+peerImpl)}
		}
		if scenario == "matching_hosts" && os.Getenv("MATCHING_DISPATCH_RAW") != "" {
			selected = []scenarios.Scenario{scenarios.MatchingRawHosts(peer)}
		}
		iterations = 1
	}
	if os.Getenv("EVALS_SCENARIO") == "matching_dispatch" {
		selected = []scenarios.Scenario{scenarios.MatchingDispatch}
		if os.Getenv("MATCHING_DISPATCH_RAW") != "" {
			selected = []scenarios.Scenario{scenarios.MatchingRawDispatch}
		}
	}
	if os.Getenv("EVALS_SCENARIO") == "matching_stream" {
		selected = []scenarios.Scenario{scenarios.MatchingStream}
	}
	if os.Getenv("EVALS_SCENARIO") == "matching_recovery" {
		selected = []scenarios.Scenario{scenarios.MatchingRecovery}
	}
	if os.Getenv("EVALS_SCENARIO") == "rename_rpc" {
		selected = []scenarios.Scenario{scenarios.RenameRPC(impl["matching"])}
		if os.Getenv("RPC_QUORUM") == "true" {
			selected = append(selected, scenarios.QuorumRPC(impl["matching"]))
		}
	}
	if application {
		selected = scenarios.ApplicationSubset()
	}
	if os.Getenv("EVALS_SCENARIO") == "child_versioned" {
		selected = []scenarios.Scenario{scenarios.VersionedChild(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "matching_replication" {
		selected = []scenarios.Scenario{scenarios.MatchingReplication(impl["matching"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "matching_query" {
		selected = []scenarios.Scenario{scenarios.MatchingQuery}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_execution" {
		selected = []scenarios.Scenario{scenarios.FrontendExecution(impl["frontend"])}
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "build_handoff" || focus == "build_crash" || focus == "build_ack" || focus == "build_redirect" || focus == "build_forward" || focus == "build_child" || focus == "build_fair" {
		selected = []scenarios.Scenario{scenarios.BuildHandoff(impl["matching"], focus)}
	}
	if os.Getenv("EVALS_SCENARIO") == "matching_polls" {
		selected = []scenarios.Scenario{scenarios.MatchingPolls()}
		if os.Getenv("MATCHING_POLL_METRICS") == "true" {
			selected = []scenarios.Scenario{scenarios.MatchingPollMetrics(impl["matching"])}
		}
	}
	if os.Getenv("EVALS_SCENARIO") == "matching_eager_budget" {
		selected = []scenarios.Scenario{scenarios.MatchingEagerBudget()}
	}
	if os.Getenv("EVALS_SCENARIO") == "matching_poll_restart" {
		selected = []scenarios.Scenario{scenarios.MatchingPollRestart()}
	}
	if os.Getenv("EVALS_SCENARIO") == "matching_nexus" {
		selected = []scenarios.Scenario{scenarios.MatchingNexus()}
	}
	if os.Getenv("EVALS_SCENARIO") == "matching_nexus_hosts" {
		selected = []scenarios.Scenario{scenarios.MatchingNexusHosts(impl["matching"], getenv("MATCHING_PEER", cluster.Go), verifiedExecutable)}
		// The endpoint owner is killed permanently for this process pairing.
		iterations = 1
	}
	if os.Getenv("EVALS_SCENARIO") == "callback_start" {
		selected = []scenarios.Scenario{scenarios.CallbackStart(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_public_trace" {
		selected = []scenarios.Scenario{scenarios.SchedulerPublicTrace(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_public" {
		selected = scenarios.SchedulerPublic(impl["history"])
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_patch" {
		selected = scenarios.SchedulerPatch(impl["history"])
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_timer_allow_all" {
		selected = []scenarios.Scenario{scenarios.SchedulerTimerAllowAll(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_timer_skip" {
		selected = []scenarios.Scenario{scenarios.SchedulerTimerSkip(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_timer_terminate_restart" {
		selected = []scenarios.Scenario{scenarios.SchedulerTimerTerminateRestart(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_timer_terminate" {
		selected = []scenarios.Scenario{scenarios.SchedulerTimerTerminate(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_pending_patch" {
		selected = []scenarios.Scenario{scenarios.SchedulerPendingPatch(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_timer_cancel" {
		selected = []scenarios.Scenario{scenarios.SchedulerTimerCancel(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_timer_cancel_restart" {
		selected = []scenarios.Scenario{scenarios.SchedulerTimerCancelRestart(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_timer_cancel_pending" {
		selected = []scenarios.Scenario{scenarios.SchedulerTimerCancelPending(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_timer_all_mixed" {
		selected = []scenarios.Scenario{scenarios.SchedulerTimerAllMixed(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_timer_all_limited" {
		selected = []scenarios.Scenario{scenarios.SchedulerTimerAllLimited(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_timer_all" {
		selected = []scenarios.Scenario{scenarios.SchedulerTimerAll(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_timer_queued" {
		selected = []scenarios.Scenario{scenarios.SchedulerTimerQueued(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_timer_full" {
		selected = []scenarios.Scenario{scenarios.SchedulerTimerFull(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_timer_overlap" {
		selected = []scenarios.Scenario{scenarios.SchedulerTimerOverlap(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_timer_restart" {
		selected = []scenarios.Scenario{scenarios.SchedulerTimerRestart(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_pending_timers" {
		selected = []scenarios.Scenario{scenarios.SchedulerPendingTimers(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_pending_hourly" {
		selected = []scenarios.Scenario{scenarios.SchedulerPendingHourly(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_pending_due" {
		selected = []scenarios.Scenario{scenarios.SchedulerPendingDue(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_pending_budget" {
		selected = []scenarios.Scenario{scenarios.SchedulerPendingBudget(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_mixed" {
		selected = scenarios.SchedulerMixed(impl["history"])
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_buffer_one" {
		selected = scenarios.SchedulerBufferOne(impl["history"])
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_concurrent" {
		selected = []scenarios.Scenario{scenarios.SchedulerConcurrent(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_ownership" {
		selected = []scenarios.Scenario{scenarios.SchedulerOwnership(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_early" {
		selected = []scenarios.Scenario{scenarios.SchedulerEarly(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_transfer_limit" {
		selected = []scenarios.Scenario{scenarios.SchedulerTransferLimit(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_closed_target" {
		selected = []scenarios.Scenario{scenarios.SchedulerClosedTarget(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_missing_target" {
		selected = []scenarios.Scenario{scenarios.SchedulerMissingTarget(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_permit_handoff" {
		selected = []scenarios.Scenario{scenarios.SchedulerPermitHandoff(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_permit_recovery" {
		selected = []scenarios.Scenario{scenarios.SchedulerPermitRecovery(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_handoff_ready" {
		selected = []scenarios.Scenario{scenarios.SchedulerHandoffReady(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_transfer_retry" {
		selected = []scenarios.Scenario{scenarios.SchedulerTransferRetry(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_predispatch" {
		selected = []scenarios.Scenario{scenarios.SchedulerPredispatch(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_reverse" {
		selected = []scenarios.Scenario{scenarios.SchedulerReverse(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_chain" {
		selected = []scenarios.Scenario{scenarios.SchedulerChain(impl["history"])}
	}
	if name := os.Getenv("EVALS_SCENARIO"); name == "scheduler_delivery_retry" || name == "scheduler_delivery_lost_ack" || name == "scheduler_delivery_terminal" || name == "scheduler_delivery_repeated" {
		selected = []scenarios.Scenario{scenarios.SchedulerDeliveryRetry(impl["history"], name)}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_delivery" {
		selected = []scenarios.Scenario{scenarios.SchedulerDelivery(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_active" {
		selected = []scenarios.Scenario{scenarios.SchedulerActive(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_migration" {
		selected = []scenarios.Scenario{scenarios.SchedulerMigration(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_visibility" {
		selected = []scenarios.Scenario{scenarios.SchedulerVisibility(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_completion" {
		selected = []scenarios.Scenario{scenarios.SchedulerCompletion(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_invoker" {
		selected = []scenarios.Scenario{scenarios.SchedulerInvoker(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_generator" {
		selected = []scenarios.Scenario{scenarios.SchedulerGenerator(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_public_id_reuse" {
		selected = []scenarios.Scenario{scenarios.SchedulerPublicIDReuse(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_to_workflow_drain" {
		selected = []scenarios.Scenario{scenarios.SchedulerToWorkflowDrain(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_to_workflow_active" {
		selected = []scenarios.Scenario{scenarios.SchedulerToWorkflowActive(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_to_workflow_cross" {
		selected = []scenarios.Scenario{scenarios.SchedulerToWorkflowCross(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_to_workflow" {
		selected = []scenarios.Scenario{scenarios.SchedulerToWorkflow(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_update_handoff" {
		selected = append([]scenarios.Scenario{scenarios.SchedulerUpdateHandoff(impl["history"])}, scenarios.SchedulerRetryHandoff(impl["history"])...)
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_update_times" {
		selected = []scenarios.Scenario{scenarios.SchedulerUpdateTimes(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_id_reuse" {
		selected = []scenarios.Scenario{scenarios.SchedulerIDReuse(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_delete_guards" {
		selected = []scenarios.Scenario{scenarios.SchedulerDeleteGuards(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_sentinel" {
		selected = []scenarios.Scenario{scenarios.SchedulerSentinel(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "concurrency_slots" {
		selected = []scenarios.Scenario{scenarios.ConcurrencySlots(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "callback_multi" {
		selected = []scenarios.Scenario{scenarios.CallbackMulti(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "callback_timer" {
		selected = []scenarios.Scenario{scenarios.CallbackTimer(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "callback_retry" {
		selected = []scenarios.Scenario{scenarios.CallbackRetry(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "signal_timers" {
		selected = []scenarios.Scenario{}
		for _, scenario := range scenarios.All {
			switch scenario.Name {
			case "signal", "timer", "cancellation":
				selected = append(selected, scenario)
			}
		}
		selected = append(selected, scenarios.TimeoutVisibility)
	}
	if os.Getenv("EVALS_SCENARIO") == "workflow_timeout_visibility" {
		selected = []scenarios.Scenario{scenarios.TimeoutVisibility}
	}
	if os.Getenv("EVALS_SCENARIO") == "retention" {
		selected = []scenarios.Scenario{scenarios.Retention}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_archive" {
		selected = []scenarios.Scenario{scenarios.FrontendArchive}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_throttle" {
		selected = []scenarios.Scenario{scenarios.FrontendThrottle}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_history" {
		selected = []scenarios.Scenario{scenarios.FrontendHistory}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_activity" {
		selected = []scenarios.Scenario{scenarios.FrontendActivity}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_s3" {
		selected = []scenarios.Scenario{scenarios.FrontendS3}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_gcs" {
		selected = []scenarios.Scenario{scenarios.FrontendGCS}
	}
	if os.Getenv("EVALS_SCENARIO") == "callback_handoff" {
		selected = []scenarios.Scenario{scenarios.CallbackHandoff(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "dlq_handoff" {
		selected = []scenarios.Scenario{scenarios.DLQHandoff(impl["history"])}
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "limiter_dispatch" || focus == "limiter_redrive" {
		selected = []scenarios.Scenario{scenarios.LimiterDispatch(impl["frontend"], impl["history"], focus == "limiter_redrive")}
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "history_handoff" || focus == "history_sync" {
		selected = []scenarios.Scenario{scenarios.All[0], scenarios.HistoryHandoff(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "nexus_operation_close" {
		selected = []scenarios.Scenario{scenarios.NexusOperationClose(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "nexus_deadlines" {
		selected = []scenarios.Scenario{scenarios.NexusDeadlines()}
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "nexus_inbound" || focus == "nexus_tls_successor" {
		selected = []scenarios.Scenario{scenarios.NexusInbound(impl["history"], focus)}
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "nexus_cancel_swap" || focus == "nexus_cross_namespace" || focus == "nexus_external" || focus == "nexus_external_tls" {
		selected = []scenarios.Scenario{scenarios.NexusCancelSwap(impl["history"], focus)}
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "nexus_backoff" || focus == "nexus_overdue" || focus == "nexus_cancel_pending" {
		selected = []scenarios.Scenario{scenarios.NexusBackoff(impl["history"], focus)}
	}
	if os.Getenv("EVALS_SCENARIO") == "nexus_delivery" {
		selected = []scenarios.Scenario{scenarios.NexusDelivery(impl["frontend"], impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "nexus_visibility" {
		selected = []scenarios.Scenario{scenarios.NexusVisibility(impl["frontend"], impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "nexus_standalone" {
		selected = []scenarios.Scenario{scenarios.NexusStandalone(impl["frontend"], impl["history"])}
		if os.Getenv("HISTORY_TRACE") == "true" {
			selected = []scenarios.Scenario{scenarios.NexusDirect()}
		}
	}
	if os.Getenv("EVALS_SCENARIO") == "nexus_chasm" {
		selected = []scenarios.Scenario{scenarios.NexusChasm(impl["frontend"], impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "nexus_completion" {
		selected = []scenarios.Scenario{scenarios.NexusCompletion(impl["frontend"], impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "reset_nexus" {
		selected = []scenarios.Scenario{scenarios.ResetNexus(impl["frontend"], impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_start" {
		selected = []scenarios.Scenario{scenarios.FrontendStart()}
		// Lost replies require a separate Go server build with the fault overlay.
		if os.Getenv("EVALS_UNMODIFIED_GO") != "1" {
			selected = append(selected, scenarios.FrontendStartLost(replyLog))
		}
	}
	if os.Getenv("EVALS_SCENARIO") == "operator_lifecycle" {
		selected = []scenarios.Scenario{scenarios.OperatorLifecycle}
	}
	if os.Getenv("EVALS_SCENARIO") == "official_sdk" {
		selected = []scenarios.Scenario{scenarios.OfficialSDK()}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_updates" {
		selected = []scenarios.Scenario{scenarios.FrontendUpdates(impl["frontend"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_batch" {
		selected = []scenarios.Scenario{scenarios.FrontendBatch(impl["frontend"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "reset_legacy" {
		selected = []scenarios.Scenario{scenarios.ResetLegacy(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "reset_reactivation" {
		selected = []scenarios.Scenario{scenarios.ResetReactivation(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "reset_overrides" {
		selected = []scenarios.Scenario{scenarios.ResetOverrides(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "reset_options" {
		selected = []scenarios.Scenario{scenarios.ResetOptions(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "auto_reset" {
		selected = []scenarios.Scenario{scenarios.AutoReset(impl["frontend"], impl["history"])}
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "child_cross" || focus == "child_cross_disabled" {
		selected = []scenarios.Scenario{scenarios.CrossChild(impl["history"], focus)}
	}
	if os.Getenv("EVALS_SCENARIO") == "child_cron_handoff" {
		selected = []scenarios.Scenario{scenarios.ChildCronHandoff(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "reset_handoff" {
		selected = []scenarios.Scenario{scenarios.ResetHandoff(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_admin" {
		selected = []scenarios.Scenario{scenarios.ActivityAdmin(impl["history"])}
	}
	if os.Getenv("EVALS_SCENARIO") == "pause_handoff" {
		selected = []scenarios.Scenario{scenarios.PauseHandoff(impl["history"])}
	}
	if name := os.Getenv("EVALS_SCENARIO"); name == "scheduler_once" || name == "scheduler_recurring" || name == "scheduler_unlimited" || name == "scheduler_catchup" {
		selected = scenarios.SchedulerOnce(name)
		iterations = 1
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_create" || os.Getenv("EVALS_SCENARIO") == "scheduler_restart" {
		selected = scenarios.SchedulerCreate(os.Getenv("EVALS_SCENARIO") == "scheduler_restart")
		iterations = 1
	}
	for _, scenario := range selected {
		if os.Getenv("EVALS_SCENARIO") == "history_peer_sidecars" && scenario.Name != "queue_executors" && scenario.Name != "child_workflow" {
			continue
		}
		if scenario.Name == "scheduler_catchup_replay" || scenario.Name == "scheduler_unlimited_replay" || scenario.Name == "scheduler_recurring_replay" || scenario.Name == "scheduler_once_replay" || scenario.Name == "scheduler_replay" || strings.HasPrefix(scenario.Name, "scheduler_probe_") {
			started := time.Now()
			if err := c.SwapHistory(ctx, impl["history"]); err != nil {
				return err
			}
			fmt.Printf("%s serving and membership ready after %s\n", scenario.Name, time.Since(started))
			if strings.Contains(scenario.Name, "settled") {
				time.Sleep(3 * time.Second)
			}
		}
		if os.Getenv("EVALS_SCENARIO") == "matching_cassandra" && scenario.Name != "workflow_complete" && scenario.Name != "workflow_activity" && scenario.Name != "restart_matching" && scenario.Name != "restart_matching_with_backlog" {
			continue
		}
		if os.Getenv("EVALS_SCENARIO") == "restarts" && !strings.HasPrefix(scenario.Name, "restart_") {
			continue
		}
		if os.Getenv("EVALS_SCENARIO") == "signal_cancel" && scenario.Name != "signal" && scenario.Name != "cancellation" {
			continue
		}
		if os.Getenv("EVALS_SCENARIO") == "matching_tasks" && scenario.Name != "workflow_complete" && scenario.Name != "workflow_activity" {
			continue
		}
		if focus := os.Getenv("EVALS_SCENARIO"); (focus == "workflow_complete" || focus == "workflow_activity" || focus == "child_workflow" || focus == "query" || focus == "update" || focus == "continue_as_new" || focus == "restart_frontend" || focus == "queue_executors" || focus == "transfer_dispatch") && scenario.Name != focus {
			continue
		}
		n := iterations
		// A restart that is chosen alone repeats, to find failures that depend on timing.
		if scenario.Once && os.Getenv("EVALS_SCENARIO") != scenario.Name {
			n = 1
		}
		// Publish the window atomically to concurrent Matching clients, including restarted peers.
		dir := os.Getenv("MATCHING_TRACE_DIR")
		historyDir := os.Getenv("HISTORY_PEERS")
		if historyDir != "" && !strings.HasPrefix(scenario.Name, "restart_") && scenario.Name != "lose_frontend_while_polling" {
			dir = historyDir
			if err := historyPeerProof(ctx, dir, scenario.Name, impl["history"], "before", c.PIDs()); err != nil {
				return err
			}
		}
		window := filepath.Join(dir, "window")
		if dir != "" {
			if err := os.WriteFile(window+".tmp", []byte(scenario.Name), 0600); err != nil {
				return err
			}
			if err := os.Rename(window+".tmp", window); err != nil {
				return err
			}
		}
		s := runScenario(ctx, env, scenario, n)
		if dir != "" {
			if err := os.Remove(window); err != nil {
				return err
			}
			if historyDir != "" {
				proofName := scenario.Name
				if os.Getenv("EVALS_SCENARIO") == "history_eager_peers" && strings.HasSuffix(proofName, "-replace") {
					proofName += "-resumed"
				}
				if err := historyPeerProof(ctx, dir, proofName, impl["history"], "after", c.PIDs()); err != nil {
					return err
				}
				if scenario.Name == "child_workflow" && s.Status == report.Passed && scenarios.HistorySidecars() {
					if err := env.WriteChildEvents(ctx, dir, n); err != nil {
						return err
					}
				}
			}
		}
		fmt.Printf("%-24s %-6s iterations=%d p50=%.1fms p95=%.1fms %s\n", s.Name, s.Status, len(s.LatenciesMS), s.P50MS, s.P95MS, s.Error)
		result.Scenarios = append(result.Scenarios, s)
		if scenario.Name == "scheduler_unlimited_replay" && s.Status == report.Passed && os.Getenv("SCHEDULER_CLEANUP_OBSERVE") == "true" {
			scenario.ObserveScheduler()
		}
		if scenario.Name == "scheduler_unlimited_replay" && s.Status != report.Passed && os.Getenv("SCHEDULER_TIMING") == "1" {
			// The verdict and cleanup attempt are final. Leave processes alive
			// to observe a late automatic dial without issuing another RPC.
			deadline := time.Now().Add(12 * time.Second)
			observe := scenario.ObserveScheduler != nil && os.Getenv("SCHEDULER_DURABLE") == "true"
			if observe {
				scenario.ObserveScheduler()
			}
			time.Sleep(time.Until(deadline))
			if observe {
				scenario.ObserveScheduler()
				if os.Getenv("SCHEDULER_CLEANUP_OBSERVE") == "true" {
					time.Sleep(time.Until(deadline.Add(20 * time.Second)))
					scenario.ObserveScheduler()
				}
			}
		}
		if (s.Name == "history_time_write" || s.Name == "history_options" || s.Name == "history_reactivation_concurrent" || s.Name == "history_options_continue") && s.Status == report.Passed {
			readBack := writes.ReadBack
			readers := []string{impl["history"], cluster.Go}
			if s.Name == "history_time_write" && os.Getenv("TIME_REBUILD") == "true" {
				readers = []string{cluster.Rust, cluster.Go}
				if impl["history"] == cluster.Rust {
					readers = []string{cluster.Go, cluster.Rust}
				}
				readBack = writes.Rebuild
			}
			if s.Name == "history_options_continue" {
				readBack = chain.Step
				if os.Getenv("OPTIONS_SWAP") == "true" {
					readers = []string{cluster.Rust, cluster.Go}
					if impl["history"] == cluster.Rust {
						readers = []string{cluster.Go, cluster.Rust}
					}
				}
			}
			if s.Name == "history_options" {
				readBack = options.ReadBack
			}
			if s.Name == "history_reactivation_concurrent" {
				readBack = concurrent.Wave
			}
			readCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
			defer cancel()
			for _, reader := range readers {
				before := c.PIDs()["history"]
				if err := c.SwapHistory(readCtx, reader); err != nil {
					return err
				}
				pid := c.PIDs()["history"]
				if pid == before {
					return errors.New("history did not restart")
				}
				if _, err := verifiedExecutable(pid, reader); err != nil {
					return err
				}
				if err := readBack(readCtx, env); err != nil {
					return fmt.Errorf("%s history readback: %w", reader, err)
				}
				fmt.Printf("verified %s History restart %d -> %d\n", reader, before, pid)
			}
			if s.Name == "history_time_write" {
				if err := writes.Finish(readCtx, env); err != nil {
					return err
				}
			}
		}
	}
	if isolated {
		service := result.Services["worker"]
		pid := c.PIDs()["worker"]
		if pid <= 0 || pid == service.PID {
			return fmt.Errorf("expected a replacement Rust Worker, initial PID %d, current PID %d", service.PID, pid)
		}
		if _, err := verifiedExecutable(pid, cluster.Rust); err != nil {
			return fmt.Errorf("replacement Rust Worker: %w", err)
		}
		want := fmt.Sprintf("temporal-system@rust-worker-%d@%s", pid, namespace)
		if batchOwner != want {
			return fmt.Errorf("restart batch owner %q, expected %q", batchOwner, want)
		}
		service.ReplacementPID = pid
		service.BatchOwner = batchOwner
		result.Services["worker"] = service
		fmt.Printf("Rust Worker PID %d replaced by %d, batch workflow and activity owner %s\n", service.PID, pid, batchOwner)
	}
	return nil
}

func runScenario(ctx context.Context, env *scenarios.Env, scenario scenarios.Scenario, iterations int) report.Scenario {
	var latencies []time.Duration
	timeout := scenarioTimeout
	if scenario.Name == "scheduler_transfer_retry" && strings.HasPrefix(os.Getenv("SCHEDULER_RECEIPT_OUTCOME"), "timeout") {
		timeout = 5 * time.Minute
		if strings.HasPrefix(os.Getenv("SCHEDULER_RECEIPT_OUTCOME"), "timeout_retry_timeout-") {
			timeout = 7 * time.Minute
		}
	}
	if scenario.Name == "scheduler_closed_target" || scenario.Name == "scheduler_handoff_ready" || scenario.Name == "scheduler_missing_target" || scenario.Name == "scheduler_permit_handoff" {
		timeout = 12 * time.Minute
	}
	if scenario.Name == "scheduler_permit_recovery" {
		timeout = 15 * time.Minute
	}
	if scenario.Name == "matching_eviction" && os.Getenv("MATCHING_LATE_OVERLOAD") == "true" {
		// A second default checkpoint interval and graceful replacement.
		timeout += 2 * time.Minute
	}
	if scenario.Name == "scheduler_transfer_limit" || scenario.Name == "scheduler_timer_queued" || scenario.Name == "scheduler_timer_all" || scenario.Name == "scheduler_timer_all_mixed" || scenario.Name == "scheduler_timer_allow_all" || scenario.Name == "scheduler_delivery_retry" || scenario.Name == "scheduler_delivery_lost_ack" || scenario.Name == "scheduler_delivery_terminal" || scenario.Name == "scheduler_delivery_repeated" {
		timeout = 5 * time.Minute
	}
	for range iterations {
		iterationCtx, cancel := context.WithTimeout(ctx, timeout)
		started := time.Now()
		err := scenario.Run(iterationCtx, env)
		cancel()
		if err != nil {
			return report.NewScenario(scenario.Name, latencies, err)
		}
		latencies = append(latencies, time.Since(started))
		time.Sleep(scenario.Pause)
	}
	return report.NewScenario(scenario.Name, latencies, nil)
}

// serverEnvironment is the whole environment of the servers, so that nothing leaks in from the
// caller. Both implementations read the configuration template embedded in the Go server.
func serverEnvironment() ([]string, error) {
	dynamicConfig, err := filepath.Abs(getenv("DYNAMIC_CONFIG", "config/dynamicconfig.yaml"))
	if os.Getenv("EVALS_SCENARIO") == "matching_dispatch" {
		dynamicConfig, err = filepath.Abs("config/matching-dispatch.yaml")
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "matching_dispatch" || focus == "matching_hosts" {
		switch os.Getenv("MATCHING_DISPATCH_RAW") {
		case "legacy":
			dynamicConfig, err = filepath.Abs("config/matching-raw-legacy.yaml")
		case "bytes":
			dynamicConfig, err = filepath.Abs("config/matching-raw-bytes.yaml")
		}
	}
	if os.Getenv("EVALS_SCENARIO") == "matching_stream" || os.Getenv("EVALS_SCENARIO") == "matching_recovery" {
		dynamicConfig, err = filepath.Abs("config/matching-stream.yaml")
	}
	if os.Getenv("EVALS_SCENARIO") == "build_fair" {
		dynamicConfig, err = filepath.Abs("config/build-fair.yaml")
	}
	if os.Getenv("EVALS_SCENARIO") == "build_child" {
		dynamicConfig, err = filepath.Abs("config/build-child.yaml")
	}
	if os.Getenv("EVALS_SCENARIO") == "build_forward" {
		dynamicConfig, err = filepath.Abs("config/build-forward.yaml")
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "child_versioned" || focus == "build_handoff" || focus == "build_crash" || focus == "build_ack" || focus == "build_redirect" || focus == "matching_replication" {
		dynamicConfig, err = filepath.Abs("config/build-handoff.yaml")
	}
	if os.Getenv("EVALS_SCENARIO") == "matching_nexus_hosts" {
		dynamicConfig, err = filepath.Abs("config/matching-nexus-hosts.yaml")
	}
	if os.Getenv("EVALS_SCENARIO") == "nexus_delivery" {
		dynamicConfig, err = filepath.Abs("config/nexus-delivery.yaml")
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "nexus_backoff" || focus == "nexus_overdue" || focus == "nexus_cancel_pending" {
		dynamicConfig, err = filepath.Abs("config/nexus-backoff.yaml")
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "history_rejection_effects" || focus == "history_rejection_swap" {
		dynamicConfig, err = filepath.Abs("config/nexus-direct.yaml")
	}
	if os.Getenv("EVALS_SCENARIO") == "nexus_standalone" {
		dynamicConfig, err = filepath.Abs("config/nexus-standalone.yaml")
		if os.Getenv("HISTORY_TRACE") == "true" {
			dynamicConfig, err = filepath.Abs("config/nexus-direct.yaml")
		}
	}
	if os.Getenv("EVALS_SCENARIO") == "nexus_chasm" {
		dynamicConfig, err = filepath.Abs("config/nexus-chasm.yaml")
	}
	if os.Getenv("EVALS_SCENARIO") == "callback_timer" {
		dynamicConfig, err = filepath.Abs("config/callback-timer.yaml")
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_start" || os.Getenv("EVALS_SCENARIO") == "callback_start" || os.Getenv("EVALS_SCENARIO") == "callback_retry" || os.Getenv("EVALS_SCENARIO") == "callback_multi" {
		dynamicConfig, err = filepath.Abs("config/callback-retry.yaml")
	}
	if os.Getenv("EVALS_SCENARIO") == "callback_handoff" {
		dynamicConfig, err = filepath.Abs("config/callback-handoff.yaml")
	}
	if os.Getenv("EVALS_SCENARIO") == "history_handoff" && os.Getenv("LEGACY_DLQ_CONFIG") == "" {
		dynamicConfig, err = filepath.Abs("config/history-multi.yaml")
	}
	if os.Getenv("EVALS_SCENARIO") == "history_forward" {
		dynamicConfig, err = filepath.Abs("config/history-forward.yaml")
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "pause_handoff" || focus == "history_activity_admin" {
		dynamicConfig, err = filepath.Abs("config/pause.yaml")
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_update_handoff" {
		dynamicConfig, err = filepath.Abs("config/scheduler-update.yaml")
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_catchup" {
		dynamicConfig, err = filepath.Abs("config/scheduler-catchup.yaml")
	}
	if os.Getenv("EVALS_SCENARIO") == "retention" {
		dynamicConfig, err = filepath.Abs("config/retention.yaml")
	}
	if focus := os.Getenv("EVALS_SCENARIO"); focus == "frontend_archive" || focus == "frontend_s3" || focus == "frontend_gcs" {
		dynamicConfig, err = filepath.Abs("config/frontend-archive.yaml")
	}
	if err != nil {
		return nil, err
	}
	db, prefix := "postgres12", "POSTGRES"
	if os.Getenv("MIGRATION_MYSQL") == "true" {
		if os.Getenv("MIGRATION_FRONTEND") != "true" || os.Getenv("GITHUB_ACTIONS") != "true" ||
			os.Getenv("CHILD_MYSQL") == "1" || os.Getenv("REVERSE_MYSQL") == "1" ||
			os.Getenv("DBNAME") != "temporal_business_ids" || os.Getenv("VISIBILITY_DBNAME") != "temporal_visibility_business_ids" ||
			os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "33306" || os.Getenv("SQL_USER") != "root" {
			return nil, errors.New("migration MySQL requires disposable Actions databases")
		}
		db, prefix = "mysql8", "MYSQL"
	}
	if os.Getenv("REVERSE_MYSQL") == "1" {
		name := os.Getenv("DBNAME")
		if os.Getenv("EVALS_SCENARIO") != "history_reverse" || (name != "temporal_baseline" && name != "temporal_rust_history") ||
			os.Getenv("VISIBILITY_DBNAME") != strings.Replace(name, "temporal_", "temporal_visibility_", 1) || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "33306" || os.Getenv("GITHUB_ACTIONS") != "true" {
			return nil, errors.New("reverse History MySQL requires disposable Actions databases")
		}
		db, prefix = "mysql8", "MYSQL"
	} else if os.Getenv("CHILD_MYSQL") == "1" {
		focus, name := os.Getenv("EVALS_SCENARIO"), os.Getenv("DBNAME")
		if (focus != "build_child" && focus != "build_fair") || (name != "temporal_baseline" && name != "temporal_rust_matching" && name != "temporal_negative") ||
			os.Getenv("VISIBILITY_DBNAME") != strings.Replace(name, "temporal_", "temporal_visibility_", 1) || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "33306" || os.Getenv("GITHUB_ACTIONS") != "true" {
			return nil, errors.New("child MySQL requires disposable Actions databases")
		}
		db, prefix = "mysql8", "MYSQL"
	}
	return []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + os.Getenv("HOME"),
		"DB=" + db,
		prefix + "_SEEDS=" + getenv("SQL_HOST", "127.0.0.1"),
		"DB_PORT=" + getenv("SQL_PORT", "5432"),
		prefix + "_USER=" + getenv("SQL_USER", "temporal"),
		prefix + "_PWD=" + getenv("SQL_PASSWORD", "temporal"),
		"DBNAME=" + getenv("DBNAME", "temporal"),
		"VISIBILITY_DBNAME=" + getenv("VISIBILITY_DBNAME", "temporal_visibility"),
		"NUM_HISTORY_SHARDS=4",
		"BIND_ON_IP=127.0.0.1",
		"TEMPORAL_BROADCAST_ADDRESS=127.0.0.1",
		"DYNAMIC_CONFIG_FILE_PATH=" + dynamicConfig,
		"LOG_LEVEL=" + getenv("EVALS_LOG_LEVEL", "info"),
	}, nil
}

func compareCommand(args []string) error {
	if len(args) != 2 {
		return errors.New("usage: evals compare baseline.json candidate.json")
	}
	baseline, err := report.Read(args[0])
	if err != nil {
		return err
	}
	candidate, err := report.Read(args[1])
	if err != nil {
		return err
	}
	markdown, ok := report.Compare(baseline, candidate)
	fmt.Print(markdown)
	if !ok {
		return errors.New("the runs did not both pass the same scenarios")
	}
	return nil
}

// negativeCommand proves that the harness detects a broken service, and that it is broken for the
// expected reason. Remove a service from -services once it is ported.
func negativeCommand(args []string) error {
	flags := flag.NewFlagSet("negative", flag.ExitOnError)
	outDir := flags.String("out-dir", "negative", "directory for results and server logs")
	services := flags.String("services", strings.Join(cluster.Services, ","), "services without a Rust implementation")
	_ = flags.Parse(args)

	for _, service := range strings.Split(*services, ",") {
		impl := map[string]string{}
		for _, name := range cluster.Services {
			impl[name] = cluster.Go
		}
		impl[service] = cluster.Rust
		dir := filepath.Join(*outDir, service)
		result, err := run("rust-"+service, impl, filepath.Join(dir, "logs"), 1, false)
		if writeErr := result.Write(filepath.Join(dir, "result.json")); writeErr != nil {
			return errors.Join(err, writeErr)
		}
		if err := checkNotImplemented(service, result, err); err != nil {
			return fmt.Errorf("%s=rust: %w", service, err)
		}
		fmt.Printf("%s=rust failed as expected: not implemented\n", service)
	}
	return nil
}

func checkNotImplemented(service string, result *report.Result, err error) error {
	if err == nil || result.Status != report.Failed {
		return errors.New("the run passed but should have failed")
	}
	var exit *cluster.ExitError
	if !errors.As(err, &exit) {
		return fmt.Errorf("failed for another reason: %w", err)
	}
	want := "not implemented in the Rust server: " + service
	if exit.Service != service || exit.Impl != cluster.Rust || exit.ExitCode != 1 || !strings.Contains(exit.Output, want) {
		return fmt.Errorf("want exit code 1 with %q, got: %w", want, err)
	}
	return nil
}

func getenv(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

// On Actions, verify the live process after readiness, before any restarts.
func verifiedExecutable(pid int, impl string) (string, error) {
	return verifyBinary(pid, os.Getenv(strings.ToUpper(impl)+"_SERVER"))
}

func verifyBinary(pid int, expected string) (string, error) {
	path := fmt.Sprintf("/proc/%d/exe", pid)
	actual, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	binary, err := os.Stat(expected)
	if err != nil {
		return "", err
	}
	if !os.SameFile(actual, binary) {
		return "", fmt.Errorf("pid %d is not running %s", pid, expected)
	}
	return os.Readlink(path)
}
