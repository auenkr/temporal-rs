package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/report"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
)

// Only supervise processes in this arm. The driver registers the namespace
// and performs every application RPC before emitting its evidence.
func runRustDriver(ctx context.Context, namespace string, result *report.Result, iterations int) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	binary := os.Getenv("RUST_APPLICATION")
	env := append(os.Environ(), "TEMPORAL_NAMESPACE="+namespace, "TEMPORAL_ADDRESS=http://"+cluster.FrontendAddress, "TASK_QUEUE=evals", fmt.Sprintf("ITERATIONS=%d", iterations))
	driver := exec.CommandContext(ctx, binary, "--driver")
	driver.Env, driver.Stderr = env, os.Stderr
	input, err := driver.StdinPipe()
	if err != nil {
		return err
	}
	defer input.Close()
	output, err := driver.StdoutPipe()
	if err != nil {
		return err
	}
	if err := driver.Start(); err != nil {
		return err
	}
	defer func() {
		if driver.ProcessState == nil {
			_ = driver.Process.Kill()
			_ = driver.Wait()
		}
	}()
	path, err := verifyBinary(driver.Process.Pid, binary)
	if err != nil {
		return err
	}
	reader := bufio.NewReader(output)
	line, err := reader.ReadString('\n')
	if err != nil || line != "ready\n" {
		return fmt.Errorf("Rust client registration: %q %v", line, err)
	}
	worker := exec.CommandContext(ctx, binary)
	worker.Env, worker.Stdout, worker.Stderr = env, os.Stdout, os.Stderr
	if err := worker.Start(); err != nil {
		return err
	}
	defer func() { _ = worker.Process.Kill(); _ = worker.Wait() }()
	workerPath, err := verifyBinary(worker.Process.Pid, binary)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintln(input, worker.Process.Pid); err != nil {
		return err
	}
	var evidence struct {
		Visibility                           report.VisibilityTiming
		Identity, Worker                     string
		Runs, Workflows, Activities, Signals int
		Timings                              map[string][]int64
	}
	if err := json.NewDecoder(reader).Decode(&evidence); err != nil {
		return fmt.Errorf("Rust client evidence: %w", err)
	}
	if err := driver.Wait(); err != nil {
		return err
	}
	if _, err := verifyBinary(worker.Process.Pid, binary); err != nil {
		return err
	}
	v := evidence.Visibility
	if v.ListCalls+v.CountCalls != v.Calls || v.ListThrottles+v.CountThrottles != v.Throttles || v.Polls < iterations || len(v.Probes) != 3 {
		return fmt.Errorf("inconsistent visibility accounting: %+v", v)
	}
	for _, probe := range v.Probes {
		if len(probe.Outcomes) != 20 || probe.ElapsedUS <= 0 {
			return fmt.Errorf("incomplete visibility probe: %+v", probe)
		}
	}
	if evidence.Visibility.Calls < 3*iterations || evidence.Visibility.RPCUS <= 0 || evidence.Identity != fmt.Sprintf("rust-client-%d@%s", driver.Process.Pid, namespace) || evidence.Worker != fmt.Sprintf("rust-sdk-%d@%s", worker.Process.Pid, namespace) || iterations < 1 || evidence.Runs != 10*iterations || evidence.Signals != 2*iterations || evidence.Workflows < evidence.Runs || evidence.Activities != 7*iterations {
		return fmt.Errorf("invalid Rust SDK evidence: %+v", evidence)
	}
	result.Driver = &report.ApplicationDriver{Visibility: evidence.Visibility, PID: driver.Process.Pid, Executable: path, Identity: evidence.Identity, Runs: evidence.Runs, Signals: evidence.Signals}
	result.Application = &report.ApplicationWorker{PID: worker.Process.Pid, Executable: workerPath, Identity: evidence.Worker, WorkflowTasks: evidence.Workflows, ActivityTasks: evidence.Activities}
	for _, scenario := range scenarios.ApplicationSubset() {
		samples := evidence.Timings[scenario.Name]
		if len(samples) != iterations {
			return fmt.Errorf("wrong sample count for %s", scenario.Name)
		}
		var durations []time.Duration
		for _, sample := range samples {
			durations = append(durations, time.Duration(sample)*time.Microsecond)
		}
		result.Scenarios = append(result.Scenarios, report.NewScenario(scenario.Name, durations, nil))
	}
	fmt.Printf("verified %s: %d starts, %d signals; %s: %d workflow and %d activity starts\n", evidence.Identity, evidence.Runs, evidence.Signals, evidence.Worker, evidence.Workflows, evidence.Activities)
	return nil
}
