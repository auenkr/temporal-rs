package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

var FrontendRejoin = Scenario{Name: "frontend_rejoin", Once: true, Run: frontendTransition((*cluster.Cluster).ExitFrontendPeer)}
var FrontendCrash = Scenario{Name: "frontend_crash", Once: true, Run: frontendTransition((*cluster.Cluster).CrashFrontendPeer)}

func frontendTransition(exit func(*cluster.Cluster, context.Context, *cluster.Cluster) error) func(context.Context, *Env) error {
	return func(ctx context.Context, e *Env) error {
		peer, err := e.Cluster.StartFrontendPeer(ctx)
		if err != nil {
			return err
		}
		defer peer.Kill()
		env, err := setupNamespace(ctx, e.Cluster, "rejoin-"+uuid.NewString(), false)
		if err != nil {
			return err
		}
		defer env.Close()
		old := peer.PIDs()["frontend"]
		for _, phase := range []string{"pair", "solo", "rejoined"} {
			switch phase {
			case "solo":
				if err := exit(e.Cluster, ctx, peer); err != nil {
					return fmt.Errorf("exit: %w", err)
				}
			case "rejoined":
				if err := peer.RejoinFrontendPeer(ctx); err != nil {
					return fmt.Errorf("rejoin: %w", err)
				}
				if peer.PIDs()["frontend"] == old {
					return fmt.Errorf("peer PID did not change")
				}
			}
			if err := rejoinPhase(ctx, phase, env); err != nil {
				return fmt.Errorf("%s: %w", phase, err)
			}
			if phase != "solo" {
				if err := peer.CheckFrontendPair(ctx); err != nil {
					return err
				}
			}
		}
		return nil
	}
}

func rejoinPhase(ctx context.Context, phase string, env *Env) error {
	addresses := []string{cluster.FrontendAddress, cluster.FrontendPeer}
	if phase == "solo" {
		addresses = addresses[:1]
	}
	fmt.Printf("REJOIN phase=%s members=%d\n", phase, len(addresses))
	var hosts []wf.WorkflowServiceClient
	for _, addr := range addresses {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			return err
		}
		defer conn.Close()
		api := wf.NewWorkflowServiceClient(conn)
		if err := eventually(ctx, 30*time.Second, func() error {
			_, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
			return err
		}); err != nil {
			return err
		}
		hosts = append(hosts, api)
	}
	// Concurrency uses the current member count on every admission. Hold two
	// distinct queues on the surviving host while it owns both slots.
	pollers := hosts
	if len(hosts) == 1 {
		pollers = []wf.WorkflowServiceClient{hosts[0], hosts[0]}
	}
	if err := quotaPolls(ctx, pollers, env); err != nil {
		return err
	}
	if phase != "pair" {
		// The cached bucket refreshes on the first call after a minute. A
		// capacity increase alone does not fill the additional tokens.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(61 * time.Second):
		}
		if _, err := hosts[0].ScanWorkflowExecutions(ctx, &wf.ScanWorkflowExecutionsRequest{Namespace: env.Namespace}); err != nil {
			return fmt.Errorf("refresh: %w", err)
		}
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2200 * time.Millisecond):
	}
	burst, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
	defer cancel()
	capacity := 4 / len(hosts)
	for i, api := range hosts {
		if err := quotaReads(burst, api, env.Namespace, capacity); err != nil {
			return fmt.Errorf("host %d: %w", i, err)
		}
		fmt.Printf("REJOIN phase=%s host=%d visibility=%d registration=2\n", phase, i, capacity)
	}
	return nil
}
