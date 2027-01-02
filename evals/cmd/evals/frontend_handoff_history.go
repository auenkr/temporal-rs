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

// Replace Matching and then History while two drains are interrupted, first
// before History checkpoints their tasks and later after it. In between, return
// History while two more drains are active. Each owner stops before the next.
func plannedHistoryHandoff(ctx context.Context, ns string, api wf.WorkflowServiceClient, c *cluster.Cluster, history string, swapHistory func(string) error) error {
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
	opposite := func(impl string) string {
		if impl == cluster.Rust {
			return cluster.Go
		}
		return cluster.Rust
	}
	owner, control := os.Getenv("EVALS_FIXED_MATCHING"), os.Getenv("EVALS_SHUTDOWN_CONTROL") == "true"
	if owner != cluster.Go && owner != cluster.Rust || control && (owner != cluster.Go || history != cluster.Go) {
		return fmt.Errorf("invalid owners matching=%q history=%q control=%t", owner, history, control)
	}
	side, other := 0, 1
	if owner == cluster.Rust {
		side, other = 1, 0
	}
	nextMatching, nextHistory := opposite(owner), opposite(history)
	if control {
		other, nextMatching, nextHistory = 0, cluster.Go, cluster.Go
	}
	first, peer := listeners[side], listeners[other]
	apis := []wf.WorkflowServiceClient{first, peer}
	p := handoffProbe{db, nsID, peer, mq, handoffInventory{
		complete: true, allocations: make(map[string]int), receipts: make(map[string]map[string]string), requests: make(map[string]*wf.ShutdownWorkerRequest),
	}}
	live := func(g *handoffActivityGroup) error {
		s, err := p.read(ctx, &g.drainGroup, false)
		if err != nil || !s.registered || s.bound != len(g.runs) || s.loaded != 2 {
			return fmt.Errorf("expected live worker %s %+v: %v", g.key, s, err)
		}
		return g.checkActivities(ctx, ns, g.activities, false, apis...)
	}
	saved := map[string][]byte{}
	prepare := func(g *handoffActivityGroup, n int) error {
		if err := g.prepare(ctx, ns, nsID, first, peer, mq, n); err != nil {
			return err
		}
		if err := p.inventory.record(&g.drainGroup, n); err != nil {
			return err
		}
		if err := g.heartbeat(ctx, first, peer); err != nil {
			return err
		}
		var err error
		if saved[g.key], err = (proto.MarshalOptions{Deterministic: true}).Marshal(g.req); err != nil {
			return err
		}
		return live(g)
	}
	pair := func() ([]*handoffActivityGroup, error) {
		groups := []*handoffActivityGroup{{}, {worker: &deployment.WorkerDeploymentOptions{
			DeploymentName: "handoff-" + uuid.NewString(), BuildId: "one", WorkerVersioningMode: enums.WORKER_VERSIONING_MODE_VERSIONED,
		}}}
		for _, g := range groups {
			if err := prepare(g, 16); err != nil {
				return nil, fmt.Errorf("versioned=%t: %w", g.worker != nil, err)
			}
		}
		return groups, nil
	}
	replay := func(g *handoffActivityGroup, listener wf.WorkflowServiceClient, closed bool) error {
		return g.replay(ctx, p, ns, g.activities, saved[g.key], closed, apis, func(req *wf.ShutdownWorkerRequest) error {
			return shutdownOK(ctx, listener, req)
		})
	}
	finish := func(g *handoffActivityGroup) error {
		if err := p.ready(ctx, &g.drainGroup); err != nil {
			return err
		}
		if err := g.checkActivities(ctx, ns, g.activities, false, apis...); err != nil {
			return err
		}
		if err := g.finish(ctx, ns, first, peer); err != nil {
			return err
		}
		_, err := g.persisted(ctx, db, nsID, true)
		return err
	}
	// Both drains have started and neither has finished.
	partial := func(groups []*handoffActivityGroup) error {
		return awaitRestoreFor(ctx, 12*time.Second, "Handoff drains partial", func(call context.Context) error {
			for _, g := range groups {
				s, err := p.read(call, &g.drainGroup, false)
				if err != nil || s.bound == 0 || s.bound >= len(g.runs) || s.registered {
					return fmt.Errorf("expected partial drain %+v: %v", s, err)
				}
			}
			return nil
		})
	}
	bound := func(groups []*handoffActivityGroup) ([]int, error) {
		counts := make([]int, len(groups))
		for i, g := range groups {
			s, err := p.read(ctx, &g.drainGroup, false)
			if err != nil || s.registered {
				return nil, fmt.Errorf("read drain versioned=%t %+v: %v", g.worker != nil, s, err)
			}
			counts[i] = s.bound
		}
		return counts, nil
	}
	noGrowth := func(before, after []int) error {
		for i := range before {
			if after[i] > before[i] {
				return fmt.Errorf("bindings grew %v -> %v", before, after)
			}
		}
		return nil
	}
	// The manifest must be intact through both listeners on the new History.
	intact := func(groups []*handoffActivityGroup) error {
		return awaitRestoreFor(ctx, 45*time.Second, "Handoff activities survived History", func(call context.Context) error {
			for _, g := range groups {
				if err := g.checkActivities(call, ns, g.activities, false, apis...); err != nil {
					return err
				}
			}
			return nil
		})
	}

	strand := func(fromMatching, toMatching, fromHistory, toHistory string, settled bool) ([]*handoffActivityGroup, error) {
		groups, err := pair()
		if err != nil {
			return nil, err
		}
		for _, g := range groups {
			if err := loseShutdown(ctx, other, g.req); err != nil {
				return nil, err
			}
		}
		if err := partial(groups); err != nil {
			return nil, err
		}
		if err := c.SwapMatching(ctx, toMatching); err != nil {
			return nil, err
		}
		for _, listener := range apis {
			if err := waitForQueuePeer(ctx, ns, listener); err != nil {
				return nil, err
			}
		}
		if settled {
			if err := awaitRestoreFor(ctx, 2*time.Minute, "Handoff transfer tasks settled", func(call context.Context) error {
				for _, g := range groups {
					if n, err := g.transferTasks(call, db); err != nil || n != 0 {
						return fmt.Errorf("stored transfer tasks=%d: %v", n, err)
					}
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
		var before []int
		if err := awaitRestoreFor(ctx, 15*time.Second, "Handoff unloaded but unsafe", func(call context.Context) error {
			before = nil
			for _, g := range groups {
				s, err := p.read(call, &g.drainGroup, false)
				if err != nil || s.bound == 0 || s.loaded != 0 || s.registered {
					return fmt.Errorf("expected stranded bindings %+v: %v", s, err)
				}
				before = append(before, s.bound)
			}
			return nil
		}); err != nil {
			return nil, err
		}
		refuse := func() error {
			for _, g := range groups {
				if err := g.refuseUnsafe(ctx, p, ns, saved[g.key], apis); err != nil {
					return err
				}
			}
			return nil
		}
		if err := refuse(); err != nil {
			return nil, err
		}
		if err := swapHistory(toHistory); err != nil {
			return nil, err
		}
		after, err := bound(groups)
		if err != nil {
			return nil, err
		}
		if err := noGrowth(before, after); err != nil {
			return nil, err
		}
		if err := intact(groups); err != nil {
			return nil, err
		}
		// A new History owner may execute stored transfer tasks again, which can
		// release some runs. Record it, but never treat it as readiness.
		left := after
		for range 5 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(2 * time.Second):
			}
			now, err := bound(groups)
			if err != nil {
				return nil, err
			}
			if err := noGrowth(left, now); err != nil {
				return nil, err
			}
			left = now
		}
		fmt.Printf("Handoff stranded settled=%t matching=%s->%s history=%s->%s bound[unversioned versioned] before=%v after=%v before_replay=%v\n", settled, fromMatching, toMatching, fromHistory, toHistory, before, after, left)
		if settled && !slices.Equal(left, before) {
			return nil, fmt.Errorf("settled bindings changed without a replay %v -> %v", before, left)
		}
		if err := refuse(); err != nil {
			return nil, err
		}
		for _, listener := range apis {
			for _, g := range groups {
				if err := replay(g, listener, false); err != nil {
					return nil, err
				}
			}
		}
		for _, g := range groups {
			if err := finish(g); err != nil {
				return nil, fmt.Errorf("stranded settled=%t versioned=%t: %w", settled, g.worker != nil, err)
			}
		}
		return groups, nil
	}
	stranded, err := strand(owner, nextMatching, history, nextHistory, false)
	if err != nil {
		return err
	}

	active, err := pair()
	if err != nil {
		return err
	}
	for _, g := range active {
		if err := shutdownOK(ctx, first, g.req); err != nil {
			return err
		}
	}
	if err := partial(active); err != nil {
		return err
	}
	before, err := bound(active)
	if err != nil {
		return err
	}
	pid := c.PIDs()["matching"]
	if err := swapHistory(history); err != nil {
		return err
	}
	after, err := bound(active)
	if err != nil {
		return err
	}
	if err := noGrowth(before, after); err != nil {
		return err
	}
	fmt.Printf("Handoff active matching=%s history=%s->%s bound[unversioned versioned] before=%v after=%v\n", nextMatching, nextHistory, history, before, after)
	if err := intact(active); err != nil {
		return err
	}
	// No replay here. The live Matching owner must finish its own drains.
	if err := awaitRestoreFor(ctx, 90*time.Second, "Handoff active drains released", func(call context.Context) error {
		for _, g := range active {
			s, err := p.read(call, &g.drainGroup, false)
			if err != nil || s.bound != 0 {
				return fmt.Errorf("active drain versioned=%t %+v: %v", g.worker != nil, s, err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if c.PIDs()["matching"] != pid {
		return fmt.Errorf("Matching changed during the active drain")
	}
	// A deliberate duplicate against released runs also unloads any partition
	// that a late push reloaded.
	for _, g := range active {
		if err := replay(g, peer, false); err != nil {
			return err
		}
		if err := finish(g); err != nil {
			return fmt.Errorf("active versioned=%t: %w", g.worker != nil, err)
		}
	}

	settled, err := strand(nextMatching, owner, history, nextHistory, true)
	if err != nil {
		return err
	}
	stranded = append(stranded, settled...)

	var controls []*handoffActivityGroup
	for _, old := range settled {
		g := &handoffActivityGroup{drainGroup: drainGroup{q: old.q, identity: old.identity}, worker: old.worker}
		if err := prepare(g, 2); err != nil {
			return err
		}
		if g.key == old.key || g.req.Identity != old.req.Identity || g.q.Name != old.q.Name {
			return fmt.Errorf("expected same worker name and queue with a fresh key")
		}
		controls = append(controls, g)
	}
	for _, listener := range apis {
		for _, old := range stranded {
			if err := replay(old, listener, true); err != nil {
				return err
			}
		}
	}
	if err := awaitRestoreFor(ctx, 45*time.Second, "Handoff stale replays unloaded", func(call context.Context) error {
		for _, old := range stranded {
			s, err := p.read(call, &old.drainGroup, true)
			if err != nil || s != (drainSnapshot{}) {
				return fmt.Errorf("stale drain pending %+v: %v", s, err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for _, g := range controls {
		if err := live(g); err != nil {
			return err
		}
	}
	for _, g := range controls {
		if err := shutdownOK(ctx, peer, g.req); err != nil {
			return err
		}
		if err := finish(g); err != nil {
			return err
		}
	}
	fmt.Printf("Handoff sequential verified runs=100 activities=200 matching=%s->%s->%s history=%s->%s->%s->%s\n", owner, nextMatching, owner, history, nextHistory, history, nextHistory)
	return nil
}
