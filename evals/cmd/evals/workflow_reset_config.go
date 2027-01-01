package main

import (
	"context"
	"fmt"
	"os"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func resetConfigSwap(ctx context.Context, c *cluster.Cluster, ns, owner string, pids map[string]int, verify func(string) error) error {
	var clients []wf.WorkflowServiceClient
	for _, address := range []string{cluster.FrontendAddress, signalRustAddress} {
		conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			return err
		}
		defer conn.Close()
		clients = append(clients, wf.NewWorkflowServiceClient(conn))
	}
	if os.Getenv("EVALS_RESET_INDEX_DELAY") == "true" {
		return resetIndexDelay(ctx, ns, owner, clients)
	}
	if os.Getenv("EVALS_RESET_RELOAD") == "true" {
		return resetReload(ctx, ns, owner, clients, func() error { return verify(owner) })
	}
	late := os.Getenv("EVALS_RESET_LATE") == "true"
	chain := os.Getenv("EVALS_RESET_CHAIN") == "true"
	enabled := chain
	exports := []string{
		"config/dynamicconfig.yaml", "config/dynamicconfig.yaml",
		"config/reset-ns-off.yaml", "config/reset-ns-on.yaml",
		"config/reset-retry-disabled.yaml", "config/reset-retry-disabled.yaml",
	}
	if chain {
		exports = []string{"config/reset-ns-off.yaml", "config/reset-ns-on.yaml"}
	}
	var delayed []func(int) error
	if late {
		exports = []string{"config/dynamicconfig.yaml", "config/dynamicconfig.yaml"}
		modes := []string{"stock"}
		if os.Getenv("EVALS_RESET_WITHHOLD") == "true" {
			modes = append(modes, "receipt", "lost")
		}
		if os.Getenv("EVALS_RESET_ATTRIBUTE") == "true" {
			modes = []string{"lost"}
		}
		for _, mixed := range []bool{false, true} {
			for _, mode := range modes {
				for _, continueRun := range []bool{false, true} {
					step, err := prepareLateReset(ctx, ns, clients, continueRun, mixed, mode)
					if err != nil {
						return err
					}
					if mixed {
						delayed = append(delayed, step)
						continue
					}
					for stage := range 2 {
						if err := step(stage); err != nil {
							return err
						}
					}
				}
			}
		}
	}
	var retries []func(resetSetting) error
	for stage, export := range exports {
		setting, err := readResetExport(export, ns)
		if err != nil {
			return fmt.Errorf("replacement=%s export=%s: %w", setting, export, err)
		}
		nextEnabled := setting == resetEnabled
		// Chain mode carries the original request and both histories across both swaps.
		if !late && (!chain || len(retries) == 0) {
			retries = nil
			for i := range clients {
				for _, explicit := range []bool{false, true} {
					retry, err := prepareResetConfig(ctx, ns, clients[i], clients[1-i], explicit, enabled)
					if err != nil {
						return fmt.Errorf("prepare owner=%s enabled=%t client=%d explicit=%t: %w", owner, enabled, i, explicit, err)
					}
					retries = append(retries, retry)
				}
			}
		}
		next := cluster.Rust
		if owner == cluster.Rust {
			next = cluster.Go
		}
		if err := c.SwapResetHistory(ctx, next, export); err != nil {
			return err
		}
		after := c.PIDs()
		for role, pid := range pids {
			if after[role] == 0 || (role == "history") != (after[role] != pid) {
				return fmt.Errorf("unexpected process change: %v -> %v", pids, after)
			}
		}
		pids["history"] = after["history"]
		if err := verify(next); err != nil {
			return err
		}
		if late {
			for _, step := range delayed {
				if err := step(stage); err != nil {
					return fmt.Errorf("late reset owner=%s stage=%d: %w", next, stage, err)
				}
			}
			owner = next
			continue
		}
		if chain {
			applied, err := appliedResetSetting(ctx, clients[0], ns)
			if err != nil || applied != setting {
				return fmt.Errorf("chain control owner=%s applied=%s want=%s: %v", next, applied, setting, err)
			}
		}
		for i, retry := range retries {
			if err := retry(setting); err != nil {
				return fmt.Errorf("reset %s/%t -> %s/%t case=%d: %w", owner, enabled, next, nextEnabled, i, err)
			}
		}
		fmt.Printf("Reset config %s/%t -> %s/%t workflows=4 retries=8 export=%s\n", owner, enabled, next, nextEnabled, export)
		owner, enabled = next, nextEnabled
	}
	return nil
}

func prepareResetConfig(ctx context.Context, ns string, first, other wf.WorkflowServiceClient, explicit, enabled bool) (func(resetSetting) error, error) {
	start := smokeStartRequest(ns)
	base, _, err := runningResetBase(ctx, &restoreCluster{workflow: first}, start)
	if err != nil {
		return nil, err
	}
	current := &commonpb.WorkflowExecution{WorkflowId: start.WorkflowId}
	req := &wf.ResetWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: current, WorkflowTaskFinishEventId: 4,
		RequestId: uuid.NewString(), Reason: "reset configuration handoff",
	}
	if explicit {
		req.WorkflowExecution = base
	}
	previous, parent, stored := base.RunId, base.RunId, start.RequestId
	seen := map[string]bool{previous: true}
	var last, terminatedBase *historypb.History
	attempt := func(client wf.WorkflowServiceClient, setting bool) error {
		resp, err := client.ResetWorkflowExecution(ctx, proto.CloneOf(req))
		if err != nil {
			return err
		}
		run := resp.RunId
		fresh := stored != req.RequestId
		if uuid.Validate(run) != nil || (fresh && seen[run]) || (!fresh && run != previous) {
			return fmt.Errorf("fresh=%t previous=%s got=%s", fresh, previous, run)
		}
		if fresh {
			seen[run] = true
			if !explicit {
				parent = previous
			}
			if setting {
				stored = req.RequestId
			}
			if last != nil {
				old, err := fullLocalHistory(ctx, client, ns, &commonpb.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: previous})
				if err != nil || len(old.GetEvents()) != 6 || old.Events[5].GetWorkflowExecutionTerminatedEventAttributes() == nil {
					return fmt.Errorf("expected terminated predecessor: %v %v", old, err)
				}
			}
		}
		closed, err := fullLocalHistory(ctx, client, ns, base)
		if err != nil || len(closed.GetEvents()) != 5 || closed.Events[4].GetWorkflowExecutionTerminatedEventAttributes() == nil ||
			(terminatedBase != nil && !proto.Equal(terminatedBase, closed)) {
			return fmt.Errorf("unexpected reset base termination: %v %v", closed, err)
		}
		terminatedBase = closed
		h, err := fullLocalHistory(ctx, client, ns, current)
		if err != nil || len(h.GetEvents()) != 5 || (!fresh && !proto.Equal(last, h)) {
			return fmt.Errorf("unexpected current history: %v %v", h, err)
		}
		fork := h.Events[3].GetWorkflowTaskFailedEventAttributes()
		if fork.GetCause() != enumspb.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW || fork.GetBaseRunId() != parent || fork.GetNewRunId() != run {
			return fmt.Errorf("wrong fork parent=%s run=%s: %v", parent, run, fork)
		}
		db, err := workflowEvalDB(ctx)
		if err != nil {
			return err
		}
		defer db.Close(ctx)
		var raw []byte
		var count int
		err = db.QueryRow(ctx, `SELECT e.state, (SELECT count(*) FROM executions x WHERE x.namespace_id=e.namespace_id AND x.workflow_id=e.workflow_id)
			FROM executions e JOIN current_executions c USING (shard_id, namespace_id, workflow_id, run_id)
			WHERE e.workflow_id=$1 AND e.run_id=uuid_send($2::text::uuid) AND c.create_request_id=$3`, start.WorkflowId, run, stored).Scan(&raw, &count)
		if err != nil {
			return fmt.Errorf("current run=%s expected create=%s: %w", run, stored, err)
		}
		var state persistence.WorkflowExecutionState
		if err := proto.Unmarshal(raw, &state); err != nil || count != len(seen) || state.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING || state.CreateRequestId != stored || state.RequestIds[stored].GetEventId() != 1 {
			return fmt.Errorf("expected runs=%d create=%s got=%d state=%v: %v", len(seen), stored, count, &state, err)
		}
		last, previous = h, run
		return nil
	}
	if err := attempt(first, enabled); err != nil {
		return nil, err
	}
	return func(setting resetSetting) error {
		next := setting == resetEnabled
		warnings, err := diagnoseReset(ctx, start.WorkflowId, previous, req.RequestId, setting)
		if err != nil {
			return err
		}
		if warnings.missingEvidence != !enabled {
			return fmt.Errorf("unexpected reset warnings: %+v", warnings)
		}
		fmt.Printf("Reset diagnostic missing_evidence=%t writes_disabled=%t replacement=%s\n", warnings.missingEvidence, warnings.replacement == resetDisabled, warnings.replacement)
		if err := attempt(other, next); err != nil {
			return err
		}
		if err := attempt(first, next); err != nil {
			return err
		}
		fmt.Printf("Reset outcome initial=%t replacement=%t explicit=%t successors=%d\n", enabled, next, explicit, len(seen)-1)
		return nil
	}, nil
}
