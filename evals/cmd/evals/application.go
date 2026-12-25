package main

import (
	"context"
	"fmt"
	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/report"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"os"
	"os/exec"
)

func runRustApplication(ctx context.Context, c *cluster.Cluster, namespace string, result *report.Result, iterations int) error {
	env, queue, err := scenarios.SetupExternalApplication(ctx, c, namespace)
	if err != nil {
		return err
	}
	defer env.Close()
	binary := os.Getenv("RUST_APPLICATION")
	child := exec.CommandContext(ctx, binary)
	child.Env = append(os.Environ(), "TEMPORAL_NAMESPACE="+namespace, "TEMPORAL_ADDRESS=http://"+cluster.FrontendAddress, "TASK_QUEUE="+queue)
	child.Stdout, child.Stderr = os.Stdout, os.Stderr
	if err := child.Start(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	exited := make(chan error, 1)
	go func() { exited <- child.Wait(); cancel() }()
	defer func() { _ = child.Process.Kill(); <-exited; cancel() }()
	pid := child.Process.Pid
	path, err := verifyBinary(pid, binary)
	if err != nil {
		return err
	}
	identity := fmt.Sprintf("rust-sdk-%d@%s", pid, namespace)
	for _, scenario := range scenarios.ApplicationSubset() {
		s := runScenario(ctx, env, scenario, iterations)
		result.Scenarios = append(result.Scenarios, s)
		fmt.Printf("%s %s iterations=%d %s\n", s.Name, s.Status, len(s.LatenciesMS), s.Error)
		if s.Status != report.Passed {
			return fmt.Errorf("Rust application %s: %s", s.Name, s.Error)
		}
	}
	w, a, err := env.VerifyApplication(ctx, identity, iterations)
	if err != nil {
		return err
	}
	if _, err := verifyBinary(pid, binary); err != nil {
		return err
	}
	result.Application = &report.ApplicationWorker{PID: pid, Executable: path, Identity: identity, WorkflowTasks: w, ActivityTasks: a}
	fmt.Printf("verified %s at %s: %d workflow and %d activity starts\n", identity, path, w, a)
	return nil
}
