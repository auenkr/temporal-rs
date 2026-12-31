package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Use three distinct executions with the same business ID. A missing division
// predicate must be observable even if the frontend returns only one page.
func liveBusinessIDs(ctx context.Context, c *cluster.Cluster) error {
	writer := os.Getenv("CHASM_ASYNC_WRITER")
	orders := []string{""}
	if os.Getenv("CHASM_ORDERED_CANCEL") == "true" {
		orders = []string{"ack-first", "callback-first"}
	}
	for i, order := range orders {
		for _, failed := range []bool{false, true} {
			// Each case starts on Go. Rust writers already ended on Go.
			if (i > 0 || failed) && writer == cluster.Go {
				if err := c.SwapNamespaceFrontend(ctx, cluster.Go); err != nil {
					return err
				}
			}
			if err := businessIDCase(ctx, c, writer, failed, order); err != nil {
				return err
			}
			if writer == "" {
				return nil
			}
		}
	}
	return nil
}

func businessIDCase(ctx context.Context, c *cluster.Cluster, writer string, failed bool, order string) error {
	rustHistory := os.Getenv("CHASM_RUST_HISTORY") == "true"
	historyPID := c.PIDs()["history"]
	if rustHistory {
		if err := verifyRustProcess("history", historyPID); err != nil {
			return err
		}
	}
	ns := "business-" + uuid.NewString()
	// Stay below the default namespace visibility quota on both frontends,
	// including while waiting for the workflow control to become visible.
	ticks := time.NewTicker(200 * time.Millisecond)
	defer ticks.Stop()
	pace := grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticks.C:
			if timing, ok := ctx.Value(startTimingKey{}).(*startTiming); ok {
				select {
				case <-timing.httpReady:
					close(timing.rpcReady)
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return invoke(ctx, method, req, reply, cc, opts...)
		}
	})
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), pace, grpc.WithStatsHandler(startTimingHandler{}))
	if err != nil {
		return err
	}
	defer conn.Close()
	goAPI := wf.NewWorkflowServiceClient(conn)
	if os.Getenv("EVALS_SWS_BACKOFF") == "true" || os.Getenv("EVALS_SWS_CREATE") == "true" {
		if _, err := goAPI.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
			Namespace: backoffNamespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		}); err != nil {
			return err
		}
	}
	if _, err := goAPI.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
		Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
	}); err != nil {
		return err
	}
	targets := standaloneTargets{
		failedNexus:     failed,
		raceCallbacks:   os.Getenv("CHASM_RACE") == "true",
		cancelOrder:     order,
		membershipProbe: os.Getenv("CHASM_MEMBERSHIP") == "true",
		cancelAckRace:   order != "" || os.Getenv("CHASM_CONCURRENT_CANCEL") == "true",
		concurrentStart: os.Getenv("CHASM_CONCURRENT_START") == "true",
		earlyCallback:   os.Getenv("CHASM_EARLY") == "true",
	}
	completed := os.Getenv("CHASM_COMPLETED") == "true"
	if completed {
		targets.completionQueue = "complete-" + uuid.NewString()
	}
	if err := targets.start(ctx, conn, goAPI, ns); err != nil {
		return fmt.Errorf("prepare standalone targets: %w", err)
	}
	if order != "" {
		d, err := goAPI.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
		if err != nil || d.GetNamespaceInfo().GetId() == "" {
			return fmt.Errorf("resolve cancellation namespace: %v", err)
		}
		targets.namespaceID = d.NamespaceInfo.Id
	}
	workflow, err := goAPI.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: "target-0", RequestId: uuid.NewString(),
		WorkflowType:             &commonpb.WorkflowType{Name: "BusinessIDControl"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: "unpolled-" + uuid.NewString()},
		WorkflowExecutionTimeout: durationpb.New(10 * time.Minute),
	})
	if err != nil {
		return fmt.Errorf("start ordinary workflow: %w", err)
	}
	run := workflow.GetRunId()
	if run == "" || run == targets.activity[0] || run == targets.nexus[0] || targets.activity[0] == targets.nexus[0] {
		return fmt.Errorf("expected three distinct run IDs")
	}
	first, second := cluster.Go, cluster.Rust
	firstAPI := goAPI
	swap := func(impl string) (*grpc.ClientConn, error) {
		before := c.PIDs()
		if err := c.SwapNamespaceFrontend(ctx, impl); err != nil {
			return nil, err
		}
		after := c.PIDs()
		for service, pid := range before {
			if (service == "frontend") != (pid != after[service]) {
				return nil, fmt.Errorf("unexpected replacement: before=%v after=%v", before, after)
			}
		}
		if impl == cluster.Rust {
			if err := verifyRustProcess("frontend", after["frontend"]); err != nil {
				return nil, err
			}
		}
		return grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), pace, grpc.WithStatsHandler(startTimingHandler{}))
	}
	var terminal *terminalProjection
	if completed || os.Getenv("CHASM_TERMINAL") == "true" {
		if completed {
			var writerConn *grpc.ClientConn
			err := targets.completePair(ctx, goAPI, ns, writer, func() (wf.WorkflowServiceClient, error) {
				var err error
				writerConn, err = swap(writer)
				if err != nil {
					return nil, err
				}
				if writer == cluster.Rust {
					first, second = cluster.Rust, cluster.Go
				}
				firstAPI = wf.NewWorkflowServiceClient(writerConn)
				if targets.membershipProbe {
					fmt.Printf("membership %d replacement-ready writer=%s pid=%d order=%s busy=%t\n", time.Now().UnixNano(), writer, c.PIDs()["frontend"], order, failed)
					if failed {
						// Exercise the replacement before canceling, without
						// checking or waiting on the History resolver.
						if err := checkBusinessIDs(ctx, firstAPI, ns, run, targets); err != nil {
							return nil, err
						}
					}
				}
				return firstAPI, nil
			})
			if writerConn != nil {
				defer writerConn.Close()
			}
			if err != nil {
				return err
			}
		} else if err := targets.terminatePair(ctx, goAPI, ns); err != nil {
			return err
		}
		if err := retryStandalone(ctx, func() error {
			var err error
			terminal, err = targets.closedPair(ctx, firstAPI, ns, run, completed)
			return err
		}); err != nil {
			return fmt.Errorf("%s terminal visibility: %w", first, err)
		}
		if err := terminal.checkSignedDuration(ctx, firstAPI, ns, first); err != nil {
			return err
		}
		if writer != "" {
			if targets.raceCallbacks {
				loser := targets
				loser.failedNexus = !targets.failedNexus
				if err := loser.deliverCallback(ctx, ns, true); err != nil {
					return fmt.Errorf("loser replay: %w", err)
				}
			}
			if err := targets.deliverCallback(ctx, ns, true); err != nil {
				return err
			}
			afterReplay, err := targets.closedPair(ctx, firstAPI, ns, run, completed)
			if err != nil {
				return fmt.Errorf("%s visibility after duplicate: %w", first, err)
			}
			if err := terminal.compare(afterReplay); err != nil {
				return fmt.Errorf("duplicate changed visibility: %w", err)
			}
		}
	}
	if err := retryStandalone(ctx, func() error {
		return checkBusinessIDs(ctx, firstAPI, ns, run, targets)
	}); err != nil {
		return fmt.Errorf("%s frontend: %w", first, err)
	}
	if terminal == nil && !rustHistory {
		if err := targets.checkNexusHeaderCase(ctx, firstAPI, ns, first); err != nil {
			return err
		}
	}
	checkOutcome := func(reader wf.WorkflowServiceClient) error {
		desc, err := reader.DescribeNexusOperationExecution(ctx, &wf.DescribeNexusOperationExecutionRequest{
			Namespace: ns, OperationId: "target-0", RunId: targets.nexus[0], IncludeOutcome: true,
		})
		if err != nil || desc.GetRunId() != targets.nexus[0] {
			return fmt.Errorf("Go describe after duplicate: %v %v", desc, err)
		}
		if targets.cancelAckRace {
			info := desc.GetInfo().GetCancellationInfo()
			if info.GetReason() != visibilityCancelReason {
				return fmt.Errorf("missing durable cancellation request: %v", info)
			}
			if order != "" {
				want := enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SCHEDULED
				if order == "ack-first" {
					want = enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED
				}
				if info.GetAttempt() != targets.cancelAttempt || info.GetState() != want {
					return fmt.Errorf("%s changed cancellation after replay: %v", order, info)
				}
				fmt.Printf("Ordered cancellation verified order=%s failed=%t state=%s attempt=%d\n", order, failed, want, info.GetAttempt())
			}
			fmt.Printf("Cancellation after callback failed=%t state=%s attempt=%d\n", targets.failedNexus, info.GetState(), info.GetAttempt())
		}
		if targets.failedNexus {
			if desc.GetInfo().GetStatus() != enumspb.NEXUS_OPERATION_EXECUTION_STATUS_FAILED || desc.GetFailure().GetMessage() != "visibility failure" || desc.GetResult() != nil {
				return fmt.Errorf("wrong failed outcome: %v", desc)
			}
		} else if desc.GetInfo().GetStatus() != enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED || string(desc.GetResult().GetData()) != `"done"` || desc.GetFailure() != nil {
			return fmt.Errorf("wrong completed outcome: %v", desc)
		}
		return nil
	}
	if writer != "" && first == cluster.Go {
		if err := checkOutcome(firstAPI); err != nil {
			return err
		}
	}
	if os.Getenv("EVALS_DELAYED_REQUESTS") == "true" {
		if err := delayedRequests(ctx, firstAPI, ns, first); err != nil {
			return err
		}
	}
	if os.Getenv("EVALS_HELD_UPDATE") == "true" {
		if err := heldUpdateRetries(ctx, firstAPI, ns, first); err != nil {
			return err
		}
	}
	if os.Getenv("EVALS_POLICY_CALLERS") == "true" {
		if err := policyCallers(ctx, firstAPI, ns, first); err != nil {
			return err
		}
	}
	if os.Getenv("EVALS_WORKFLOW_POLICIES") == "true" {
		if err := workflowPolicies(ctx, firstAPI, ns, first); err != nil {
			return err
		}
	}
	if os.Getenv("EVALS_SWS_CREATE") == "true" {
		if err := createDelayedWithSignal(ctx, firstAPI, ns, first); err != nil {
			return err
		}
	}
	var delayed *commonpb.WorkflowExecution
	if os.Getenv("EVALS_WORKFLOW_DURATION") == "true" {
		delayed, err = closeBeforeExecution(ctx, firstAPI, ns)
		if err != nil {
			return err
		}
		if err := checkWorkflowDuration(ctx, firstAPI, ns, first, delayed, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED); err != nil {
			return err
		}
	}
	before := c.PIDs()
	fmt.Printf("%s frontend verified shared ID target-0: workflow=%s activity=%s nexus=%s\n", first, run, targets.activity[0], targets.nexus[0])
	secondConn, err := swap(second)
	if err != nil {
		return err
	}
	defer secondConn.Close()
	after := c.PIDs()
	secondAPI := wf.NewWorkflowServiceClient(secondConn)
	if os.Getenv("EVALS_HELD_UPDATE") == "true" {
		if err := heldUpdateRetries(ctx, secondAPI, ns, second); err != nil {
			return err
		}
	}
	if os.Getenv("EVALS_POLICY_CALLERS") == "true" {
		if err := policyCallers(ctx, secondAPI, ns, second); err != nil {
			return err
		}
	}
	if os.Getenv("EVALS_WORKFLOW_POLICIES") == "true" {
		if err := workflowPolicies(ctx, secondAPI, ns, second); err != nil {
			return err
		}
	}
	if os.Getenv("EVALS_SWS_CREATE") == "true" {
		if err := createDelayedWithSignal(ctx, secondAPI, ns, second); err != nil {
			return err
		}
	}
	if os.Getenv("EVALS_DELAYED_REQUESTS") == "true" {
		if err := delayedRequests(ctx, secondAPI, ns, second); err != nil {
			return err
		}
	}
	if delayed != nil {
		if err := checkWorkflowDuration(ctx, secondAPI, ns, second, delayed, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED); err != nil {
			return err
		}
	}
	if err := checkBusinessIDs(ctx, secondAPI, ns, run, targets); err != nil {
		return fmt.Errorf("%s frontend: %w", second, err)
	}
	if terminal == nil && !rustHistory {
		if err := targets.checkNexusHeaderCase(ctx, secondAPI, ns, second); err != nil {
			return err
		}
	}
	if writer != "" && second == cluster.Go {
		if err := checkOutcome(secondAPI); err != nil {
			return err
		}
	}
	if terminal != nil {
		got, err := targets.closedPair(ctx, secondAPI, ns, run, completed)
		if err != nil {
			return fmt.Errorf("%s terminal visibility: %w", second, err)
		}
		if err := terminal.compare(got); err != nil {
			return err
		}
		if err := got.checkSignedDuration(ctx, secondAPI, ns, second); err != nil {
			return err
		}
		if targets.raceCallbacks {
			fmt.Println("Conflicting callback outcome verified through both frontends")
		} else if targets.failedNexus {
			fmt.Println("Failed Nexus projections match through both frontends after duplicate")
		} else if completed {
			fmt.Println("Completed projections match through both frontends")
		} else {
			fmt.Println("Terminal projections match through both frontends")
		}
	}
	if rustHistory {
		if historyPID != after["history"] {
			return fmt.Errorf("History changed while creating visibility records")
		}
		if err := verifyRustProcess("history", historyPID); err != nil {
			return err
		}
		fmt.Printf("Rust History producer verified across frontend replacement, pid %d\n", historyPID)
	}
	fmt.Printf("Rust frontend verified same run IDs and division isolation, frontend pid %d -> %d\n", before["frontend"], after["frontend"])
	if os.Getenv("EVALS_NEXUS_H2") == "true" {
		return checkNexusH2(ctx, c, ns)
	}
	return nil
}

// The focused Linux runner uses the production temporal-server binary for both roles.
func verifyRustProcess(role string, pid int) error {
	binary, err := os.Stat(os.Getenv("NAMESPACE_FRONTEND"))
	if err != nil {
		return err
	}
	process, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil {
		return err
	}
	if !os.SameFile(binary, process) {
		return fmt.Errorf("%s pid %d is not the production Rust server", role, pid)
	}
	return nil
}

func checkBusinessIDs(ctx context.Context, api wf.WorkflowServiceClient, ns, run string, targets standaloneTargets) error {
	const control = "WorkflowId = 'target-0'"
	w, err := api.ListWorkflowExecutions(ctx, &wf.ListWorkflowExecutionsRequest{Namespace: ns, Query: control, PageSize: 5})
	if err != nil || len(w.GetExecutions()) != 1 || w.Executions[0].GetExecution().GetRunId() != run {
		return fmt.Errorf("workflow list: %v, %v", w, err)
	}
	wc, err := api.CountWorkflowExecutions(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: ns, Query: control})
	if err != nil || wc.GetCount() != 1 {
		return fmt.Errorf("workflow count: %v, %v", wc, err)
	}
	for i := range targets.activity {
		id := fmt.Sprintf("target-%d", i)
		for _, prefix := range []string{"", "Temporal"} {
			aq := fmt.Sprintf("%sActivityId = '%s'", prefix, id)
			a, err := api.ListActivityExecutions(ctx, &wf.ListActivityExecutionsRequest{Namespace: ns, Query: aq, PageSize: 5})
			if err != nil || len(a.GetExecutions()) != 1 || a.Executions[0].ActivityId != id || a.Executions[0].RunId != targets.activity[i] {
				return fmt.Errorf("%s list: %v, %v", aq, a, err)
			}
			ac, err := api.CountActivityExecutions(ctx, &wf.CountActivityExecutionsRequest{Namespace: ns, Query: aq})
			if err != nil || ac.GetCount() != 1 {
				return fmt.Errorf("%s count: %v, %v", aq, ac, err)
			}
			nq := fmt.Sprintf("%sOperationId = '%s'", prefix, id)
			n, err := api.ListNexusOperationExecutions(ctx, &wf.ListNexusOperationExecutionsRequest{Namespace: ns, Query: nq, PageSize: 5})
			if err != nil || len(n.GetOperations()) != 1 || n.Operations[0].OperationId != id || n.Operations[0].RunId != targets.nexus[i] {
				return fmt.Errorf("%s list: %v, %v", nq, n, err)
			}
			nc, err := api.CountNexusOperationExecutions(ctx, &wf.CountNexusOperationExecutionsRequest{Namespace: ns, Query: nq})
			if err != nil || nc.GetCount() != 1 {
				return fmt.Errorf("%s count: %v, %v", nq, nc, err)
			}
		}
	}
	return nil
}
