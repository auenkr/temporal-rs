package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// A service stops this long before the first deadline of its outage, and its
// replacement starts this long after the last one.
const (
	offLead = 10 * time.Second
	offHold = 2 * time.Second
)

// Repeats a Frontend's answers that say it could not connect to History. A Go
// Frontend that tried during the outage waits for gRPC's backoff before the next
// attempt. Either Frontend may also need a moment to hear of the new History
// member. SDK workers repeat such requests. None of them reached History.
type offlineRedial struct {
	name    string
	count   atomic.Int64
	unknown atomic.Int64 // no History member known yet
	last    atomic.Int64 // Unix milliseconds
}

func (r *offlineRedial) intercept(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	if strings.Contains(method, "/Poll") {
		return invoke(ctx, method, req, reply, cc, opts...) // the worker loops count these
	}
	until := time.Now().Add(15 * time.Second)
	for {
		err := invoke(ctx, method, req, reply, cc, opts...)
		message := status.Convert(err).Message()
		unknown := message == "Not enough hosts to serve the request"
		if status.Code(err) != codes.Unavailable || time.Now().After(until) || !unknown && !strings.Contains(message, "Error while dialing: dial tcp 127.0.0.1:7234: ") {
			return err
		}
		if unknown {
			r.unknown.Add(1)
		} else {
			r.count.Add(1)
		}
		r.last.Store(time.Now().UnixMilli())
		if err := offlineSleep(ctx, time.Now().Add(100*time.Millisecond)); err != nil {
			return err
		}
	}
}

func offlineSleep(ctx context.Context, until time.Time) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(until)):
		return nil
	}
}

func eachOffline(list []*offlineGroup, step func(*offlineGroup) error) error {
	done := make(chan error, len(list))
	for _, g := range list {
		go func() {
			err := step(g)
			if err != nil {
				err = fmt.Errorf("%s: %w", g.name(), err)
			}
			done <- err
		}()
	}
	var err error
	for range list {
		err = errors.Join(err, <-done)
	}
	return err
}

// Replace both services one at a time while real retry deadlines pass with the
// first one offline, between the two, and with the second one offline.
func plannedOfflineHandoff(ctx context.Context, ns string, api wf.WorkflowServiceClient, c *cluster.Cluster, history string, swapHistory func(string) error) error {
	order := os.Getenv("EVALS_HANDOFF_OFFLINE")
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
	dial := func(addr string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
		return grpc.NewClient("passthrough:///"+addr, append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())...)
	}
	mc, err := dial("127.0.0.1:7235")
	if err != nil {
		return err
	}
	defer mc.Close()
	redials := []*offlineRedial{{name: cluster.Go}, {name: cluster.Rust}}
	var listeners []wf.WorkflowServiceClient
	for i, addr := range []string{publicGRPC, signalRustAddress} {
		conn, err := dial(addr, grpc.WithUnaryInterceptor(redials[i].intercept))
		if err != nil {
			return err
		}
		defer conn.Close()
		listeners = append(listeners, wf.NewWorkflowServiceClient(conn))
	}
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
	p := handoffProbe{db, nsID, peer, matching.NewMatchingServiceClient(mc), handoffInventory{
		complete: true, allocations: make(map[string]int), receipts: make(map[string]map[string]string), requests: make(map[string]*wf.ShutdownWorkerRequest),
	}}
	var groups, stranded, live []*offlineGroup
	for _, versioned := range []bool{false, true} {
		for _, alive := range []bool{false, true} {
			g := &offlineGroup{live: alive}
			if versioned {
				g.worker = &deployment.WorkerDeploymentOptions{DeploymentName: "offline-" + uuid.NewString(), BuildId: "one", WorkerVersioningMode: enums.WORKER_VERSIONING_MODE_VERSIONED}
			}
			groups = append(groups, g)
			if alive {
				live = append(live, g)
			} else {
				stranded = append(stranded, g)
			}
		}
	}
	polling, stopPolling := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() { stopPolling(); workers.Wait() }()
	if err := eachOffline(groups, func(g *offlineGroup) error {
		if err := g.start(ctx, ns, first, peer); err != nil {
			return err
		}
		if !g.live {
			return g.bind(ctx, ns, first, peer)
		}
		g.work(polling, ns, &workers, apis)
		return g.await(ctx, time.Now().Add(60*time.Second), "waiting for first attempts", func() error {
			g.mu.Lock()
			defer g.mu.Unlock()
			for run, tokens := range g.tokens {
				if len(tokens) != 1 {
					return fmt.Errorf("no first attempt run=%s", run)
				}
			}
			return nil
		})
	}); err != nil {
		return err
	}
	saved := map[string][]byte{}
	for _, g := range stranded {
		if err := p.inventory.record(&g.drainGroup, offRuns); err != nil {
			return err
		}
		if err := g.heartbeat(ctx, first, peer); err != nil {
			return err
		}
		if saved[g.key], err = (proto.MarshalOptions{Deterministic: true}).Marshal(g.req); err != nil {
			return err
		}
	}
	if err := awaitRestoreFor(ctx, 2*time.Minute, "Handoff offline transfer tasks settled", func(call context.Context) error {
		for _, g := range groups {
			if n, err := g.transferTasks(call, db); err != nil || n != 0 {
				return fmt.Errorf("stored transfer tasks=%d: %v", n, err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := eachOffline(groups, func(g *offlineGroup) error { return g.arm(ctx, ns, first) }); err != nil {
		return err
	}
	for _, g := range stranded {
		g.work(polling, ns, &workers, apis)
	}
	var earliest, latest [3]time.Time
	for slot := range earliest {
		for _, g := range groups {
			from, to := g.deadlines(slot)
			if earliest[slot].IsZero() || from.Before(earliest[slot]) {
				earliest[slot] = from
			}
			if to.After(latest[slot]) {
				latest[slot] = to
			}
		}
	}
	// Each replacement's gap between the two processes contains its deadlines.
	outages := make([]offlineOutage, 2)
	if err := handoffOwners(c, map[string]string{"frontend": cluster.Go, "matching": owner, "history": history}, time.Now()); err != nil {
		return err
	}
	step, slot := 0, offFirst
	c.Offline = func(service string) error {
		o := &outages[step]
		if o.stopped = time.Now(); !o.stopped.Before(earliest[slot]) {
			return fmt.Errorf("%s stopped %s after the first deadline", service, o.stopped.Sub(earliest[slot]))
		}
		fmt.Printf("Handoff owner service=%s impl=none pid=0 exe=none at=%s\n", service, o.stopped.UTC().Format(time.RFC3339Nano))
		if service == "matching" {
			// Activity results and heartbeats need only History.
			if err := eachOffline(groups, func(g *offlineGroup) error {
				return g.probeOffline(ctx, ns, "matching offline", nil, apis)
			}); err != nil {
				return err
			}
		}
		if err := offlineSleep(ctx, latest[slot].Add(offHold)); err != nil {
			return err
		}
		o.started = time.Now()
		fmt.Printf("Handoff offline outage=%d service=%s before_first_due_ms=%d after_last_due_ms=%d\n", step+1, service, earliest[slot].Sub(o.stopped).Milliseconds(), o.started.Sub(latest[slot]).Milliseconds())
		return nil
	}
	defer func() { c.Offline = nil }()
	steps := []func() error{
		func() error {
			if err := c.SwapMatching(ctx, nextMatching); err != nil {
				return err
			}
			for _, listener := range apis {
				if err := waitForQueuePeer(ctx, ns, listener); err != nil {
					return err
				}
			}
			return nil
		},
		func() error { return swapHistory(nextHistory) },
	}
	if order == "history" {
		slices.Reverse(steps)
	}
	replace := func() error {
		if err := offlineSleep(ctx, earliest[slot].Add(-offLead)); err != nil {
			return err
		}
		if err := steps[step](); err != nil {
			return err
		}
		outages[step].ready = time.Now()
		replaced, impl := "matching", nextMatching
		if (order == "history") == (step == 0) {
			replaced, impl = "history", nextHistory
		}
		if err := handoffOwners(c, map[string]string{replaced: impl}, outages[step].started); err != nil {
			return err
		}
		return nil
	}
	settle := func(slot int, until time.Time) error {
		return eachOffline(groups, func(g *offlineGroup) error {
			err := g.settled(ctx, slot, until)
			if err != nil {
				g.explain(ctx, ns, first, slot)
			}
			return err
		})
	}
	bound := func(call context.Context, g *offlineGroup) (int, error) {
		n, err := g.bound(call, db, nsID)
		return len(n), err
	}
	if err := offlineSleep(ctx, earliest[offFirst].Add(-offLead-3*time.Second)); err != nil {
		return err
	}
	for _, g := range stranded {
		if n, err := bound(ctx, g); err != nil || n != offRuns {
			return fmt.Errorf("expected every run bound, got %d: %v", n, err)
		}
		if err := loseShutdown(ctx, other, g.req); err != nil {
			return err
		}
	}
	if err := awaitRestoreFor(ctx, 5*time.Second, "Handoff offline drains partial", func(call context.Context) error {
		for _, g := range stranded {
			if n, err := bound(call, g); err != nil || n == 0 || n == offRuns {
				return fmt.Errorf("expected partial drain %s bound=%d: %v", g.name(), n, err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := replace(); err != nil {
		return err
	}
	if left := earliest[offGap].Sub(outages[0].ready); left < 2*time.Second {
		return fmt.Errorf("first replacement left only %s before the next deadline", left)
	}
	if err := settle(offFirst, earliest[offGap]); err != nil {
		return err
	}
	if err := eachOffline(groups, func(g *offlineGroup) error {
		return g.probeOffline(ctx, ns, "between", []int{offLast}, apis)
	}); err != nil {
		return err
	}
	if err := settle(offGap, earliest[offLast].Add(-offLead)); err != nil {
		return err
	}
	// The stranded runs cannot react before the replay. The live worker closes its
	// runs now, before their retries fall due.
	if err := eachOffline(groups, func(g *offlineGroup) error {
		n, err := bound(ctx, g)
		if err != nil {
			return err
		}
		canceled, err := g.requestWorkflowCancels(ctx, ns, apis)
		if err != nil {
			return err
		}
		fmt.Printf("Handoff offline workflow cancellation %s requested=%d group_bound=%d\n", g.name(), canceled, n)
		if !g.live {
			return nil
		}
		// Six ran their first slot, three completed in the gap, six were canceled.
		return g.awaitClosed(ctx, earliest[offLast].Add(-offLead), 15)
	}); err != nil {
		return err
	}
	step, slot = 1, offLast
	if err := replace(); err != nil {
		return err
	}
	if err := settle(offLast, time.Now().Add(45*time.Second)); err != nil {
		return err
	}
	if err := settle(offAfter, latest[offGap].Add(offBackoffs[offGap]+45*time.Second)); err != nil {
		return err
	}
	if err := eachOffline(groups, func(g *offlineGroup) error { return g.probeOffline(ctx, ns, "after", nil, apis) }); err != nil {
		return err
	}
	recovered := 0
	for _, g := range stranded {
		n, err := bound(ctx, g)
		if err != nil || n == 0 || n == offRuns {
			return fmt.Errorf("expected stranded and released runs %s bound=%d: %v", g.name(), n, err)
		}
		recovered += n
		if err := p.refuseUnsafe(ctx, &g.drainGroup, saved[g.key]); err != nil {
			return err
		}
	}
	for _, listener := range apis {
		for _, g := range stranded {
			if err := g.replay(ctx, p, ns, g.views, g.tokens, saved[g.key], apis, func(req *wf.ShutdownWorkerRequest) error {
				return shutdownOK(ctx, listener, req)
			}); err != nil {
				return err
			}
		}
	}
	if err := eachOffline(groups, func(g *offlineGroup) error {
		if g.live {
			return g.awaitClosed(ctx, time.Now().Add(20*time.Second), offRuns)
		}
		if err := p.ready(ctx, &g.drainGroup); err != nil {
			return err
		}
		for i, run := range g.order {
			if g.cancels(run) {
				continue
			}
			token := g.tokens[run][runActiveSession]
			if err := g.complete(ctx, ns, apis[i%2], token, g.identity, g.key); err != nil {
				return fmt.Errorf("original token run=%s: %w", run, err)
			}
			if err := g.refused(ctx, ns, "reused original token run="+run, token, i+1, apis); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	return finishOffline(ctx, ns, stranded, live, apis, outages, func() error {
		stopPolling()
		workers.Wait()
		for _, g := range live {
			if err := shutdownOK(ctx, peer, g.req); err != nil {
				return err
			}
		}
		historyUp := outages[0].started
		if order == "matching" {
			historyUp = outages[1].started
		}
		for _, r := range redials {
			n, unknown, last := r.count.Load(), r.unknown.Load(), int64(0)
			if n+unknown > 0 {
				last = r.last.Load() - historyUp.UnixMilli()
			}
			fmt.Printf("Handoff offline History redial frontend=%s refused=%d no_member=%d last_after_restart_ms=%d\n", r.name, n, unknown, last)
		}
		fmt.Printf("Handoff offline sequential verified first=%s runs=%d replay_recovered=%d matching=%s->%s history=%s->%s\n", order, len(groups)*offRuns, recovered, owner, nextMatching, history, nextHistory)
		return nil
	})
}

func finishOffline(ctx context.Context, ns string, stranded, live []*offlineGroup, apis []wf.WorkflowServiceClient, outages []offlineOutage, last func() error) error {
	groups := slices.Concat(stranded, live)
	if err := eachOffline(groups, func(g *offlineGroup) error {
		key := g.key
		if !g.live {
			var err error
			if key, err = g.takeover(ctx, ns, apis); err != nil {
				return err
			}
		}
		if err := g.err(); err != nil {
			return err
		}
		return g.verify(ctx, ns, key, apis)
	}); err != nil {
		return err
	}
	if err := last(); err != nil {
		return err
	}
	for _, g := range groups {
		if err := g.err(); err != nil {
			return err
		}
		if err := g.report(outages); err != nil {
			return err
		}
	}
	// Last, so that a strict failure still shows every durable effect.
	if os.Getenv("EVALS_HANDOFF_STRICT") == "true" {
		expired := 0
		for _, g := range groups {
			expired += g.expired
		}
		if expired > 0 {
			return fmt.Errorf("strict handoff: %d sticky workflow tasks timed out before a worker took them", expired)
		}
		fmt.Println("Handoff offline strict verified timeouts=0")
	}
	return nil
}
