package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// Interrupt two drains while activities are queued, started, canceling and in
// retry backoff. Replace both services one at a time, in the chosen order.
func plannedRunningHandoff(ctx context.Context, ns string, api wf.WorkflowServiceClient, c *cluster.Cluster, history string, swapHistory func(string) error) error {
	order := os.Getenv("EVALS_HANDOFF_RUNNING")
	if order != "matching" && order != "history" {
		return fmt.Errorf("invalid first replacement %q", order)
	}
	db, err := memberFixtureDB()
	if err != nil {
		return err
	}
	defer db.Close()
	desc, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
	if err != nil {
		return err
	}
	nsID := uuid.MustParse(desc.GetNamespaceInfo().GetId())
	dial := func(addr string) (*grpc.ClientConn, error) {
		return grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	}
	mc, err := dial("127.0.0.1:7235")
	if err != nil {
		return err
	}
	defer mc.Close()
	rc, err := dial(signalRustAddress)
	if err != nil {
		return err
	}
	defer rc.Close()
	mq := matching.NewMatchingServiceClient(mc)
	listeners := []wf.WorkflowServiceClient{api, wf.NewWorkflowServiceClient(rc)}
	opposite := map[string]string{cluster.Go: cluster.Rust, cluster.Rust: cluster.Go}
	owner, control := os.Getenv("EVALS_FIXED_MATCHING"), os.Getenv("EVALS_SHUTDOWN_CONTROL") == "true"
	if opposite[owner] == "" || opposite[history] == "" || control && (owner != cluster.Go || history != cluster.Go) {
		return fmt.Errorf("invalid owners matching=%q history=%q control=%t", owner, history, control)
	}
	side, other := 0, 1
	if owner == cluster.Rust {
		side, other = 1, 0
	}
	nextMatching, nextHistory := opposite[owner], opposite[history]
	if control {
		other, nextMatching, nextHistory = 0, cluster.Go, cluster.Go
	}
	first, peer := listeners[side], listeners[other]
	apis := []wf.WorkflowServiceClient{first, peer}
	p := handoffProbe{db, nsID, peer, mq, handoffInventory{
		complete: true, allocations: make(map[string]int), receipts: make(map[string]map[string]string), requests: make(map[string]*wf.ShutdownWorkerRequest),
	}}
	groups := []*runningGroup{{}, {handoffActivityGroup: handoffActivityGroup{worker: &deployment.WorkerDeploymentOptions{
		DeploymentName: "running-" + uuid.NewString(), BuildId: "one", WorkerVersioningMode: enums.WORKER_VERSIONING_MODE_VERSIONED,
	}}}}
	saved := map[string][]byte{}
	for _, g := range groups {
		if err := g.prepare(ctx, ns, nsID, first, peer, mq, 16); err != nil {
			return fmt.Errorf("prepare versioned=%t: %w", g.worker != nil, err)
		}
		if err := p.inventory.record(&g.drainGroup, 16); err != nil {
			return err
		}
		if err := g.heartbeat(ctx, first, peer); err != nil {
			return err
		}
		if saved[g.key], err = (proto.MarshalOptions{Deterministic: true}).Marshal(g.req); err != nil {
			return err
		}
	}
	// Once the executed transfer tasks are deleted, a new History owner has
	// nothing to push again, so only a drain can release these runs.
	if err := awaitRestoreFor(ctx, 2*time.Minute, "Handoff running transfer tasks settled", func(call context.Context) error {
		for _, g := range groups {
			if n, err := g.transferTasks(call, db); err != nil || n != 0 {
				return fmt.Errorf("stored transfer tasks=%d: %v", n, err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for _, g := range groups {
		s, err := p.read(ctx, &g.drainGroup, false)
		if err != nil || !s.registered || s.bound != len(g.runs) || s.loaded != 2 {
			return fmt.Errorf("expected live worker %s %+v: %v", g.key, s, err)
		}
		if err := g.beat(ctx, ns, "before shutdown", apis); err != nil {
			return err
		}
	}
	for _, g := range groups {
		if err := loseShutdown(ctx, other, g.req); err != nil {
			return err
		}
	}
	bound := func(call context.Context) ([]int, error) {
		var counts []int
		for _, g := range groups {
			s, err := p.read(call, &g.drainGroup, false)
			if err != nil || s.registered {
				return nil, fmt.Errorf("read drain versioned=%t %+v: %v", g.worker != nil, s, err)
			}
			counts = append(counts, s.bound)
		}
		return counts, nil
	}
	var partial []int
	if err := awaitRestoreFor(ctx, 12*time.Second, "Handoff running drains partial", func(call context.Context) error {
		var err error
		partial, err = bound(call)
		if err != nil || slices.Min(partial) == 0 || slices.Max(partial) >= 16 {
			return fmt.Errorf("expected partial drains %v: %v", partial, err)
		}
		return nil
	}); err != nil {
		return err
	}
	// Each replacement must keep every activity exactly as it was.
	counts := [][]int{partial}
	replaced := func(service string) error {
		now, err := bound(ctx)
		if err != nil {
			return err
		}
		for i, n := range now {
			if n > counts[len(counts)-1][i] {
				return fmt.Errorf("bindings grew after %s %v -> %v", service, counts, now)
			}
		}
		counts = append(counts, now)
		return nil
	}
	swapMatching := func() error {
		if err := c.SwapMatching(ctx, nextMatching); err != nil {
			return err
		}
		for _, listener := range apis {
			if err := waitForQueuePeer(ctx, ns, listener); err != nil {
				return err
			}
		}
		return replaced("Matching")
	}
	swap := func() error {
		if err := swapHistory(nextHistory); err != nil {
			return err
		}
		return replaced("History")
	}
	steps := []func() error{swapMatching, swap}
	if order == "history" {
		// The live Matching owner keeps draining between the two replacements.
		// Stop it before any other check, while bindings remain.
		steps = []func() error{swap, swapMatching}
	}
	for _, step := range steps {
		if err := step(); err != nil {
			return err
		}
	}
	stranded := counts[2]
	if slices.Min(stranded) == 0 || order == "matching" && !slices.Equal(counts[1], stranded) {
		return fmt.Errorf("bindings not stranded as expected first=%s %v", order, counts)
	}
	if err := awaitRestoreFor(ctx, 45*time.Second, "Handoff running activities unchanged", func(call context.Context) error {
		for _, g := range groups {
			s, err := p.read(call, &g.drainGroup, false)
			if err != nil || s.loaded != 0 {
				return fmt.Errorf("expected unloaded sticky queues %+v: %v", s, err)
			}
			if err := g.check(call, ns, g.views, g.tokens, apis); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for _, g := range groups {
		if err := g.refuse(ctx, p, ns, saved[g.key], apis); err != nil {
			return err
		}
		if err := g.beat(ctx, ns, "stranded", apis); err != nil {
			return err
		}
		if err := g.settle(ctx, ns, runActivePlain, apis); err != nil {
			return err
		}
	}
	// Neither time nor activity progress may release a run or stand in for the
	// explicit replay.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(5 * time.Second):
	}
	left, err := bound(ctx)
	if err != nil || !slices.Equal(left, stranded) {
		return fmt.Errorf("stranded bindings changed without a replay %v -> %v: %v", stranded, left, err)
	}
	fmt.Printf("Handoff running stranded first=%s matching=%s->%s history=%s->%s bound[unversioned versioned] partial=%v first=%v second=%v before_replay=%v\n", order, owner, nextMatching, history, nextHistory, counts[0], counts[1], counts[2], left)
	for _, listener := range apis {
		for _, g := range groups {
			if err := g.replay(ctx, p, ns, g.views, g.tokens, saved[g.key], apis, func(req *wf.ShutdownWorkerRequest) error {
				return shutdownOK(ctx, listener, req)
			}); err != nil {
				return err
			}
		}
	}
	for _, g := range groups {
		if err := p.ready(ctx, &g.drainGroup); err != nil {
			return err
		}
	}
	for _, g := range groups {
		if err := g.check(ctx, ns, g.views, g.tokens, apis); err != nil {
			return fmt.Errorf("release changed an activity: %w", err)
		}
		if err := g.beat(ctx, ns, "released", apis); err != nil {
			return err
		}
		for _, id := range []string{runActiveSession, runCanceling} {
			if err := g.settle(ctx, ns, id, apis); err != nil {
				return err
			}
		}
	}
	// Both groups' retries fall due at about the same time, so each needs its own
	// worker waiting. The workers use separate queues and keys.
	done := make(chan error, len(groups))
	wait, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, g := range groups {
		go func() {
			err := g.finish(wait, ns, first, peer)
			if err == nil {
				_, err = g.persisted(wait, db, nsID, true)
			}
			if err != nil {
				err = fmt.Errorf("finish versioned=%t: %w", g.worker != nil, err)
			}
			done <- err
		}()
	}
	for range groups {
		if err := <-done; err != nil {
			return err
		}
	}
	fmt.Printf("Handoff running sequential verified first=%s runs=32 activities=256 matching=%s->%s history=%s->%s\n", order, owner, nextMatching, history, nextHistory)
	return nil
}
