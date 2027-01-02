package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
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

// Interrupt four drains, replace both services one at a time, and let real retry
// timers and activity cancellations arrive before anything is replayed.
func plannedDueHandoff(ctx context.Context, ns string, api wf.WorkflowServiceClient, c *cluster.Cluster, history string, swapHistory func(string) error) error {
	order := os.Getenv("EVALS_HANDOFF_DUE")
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
	p := handoffProbe{db, nsID, peer, matching.NewMatchingServiceClient(mc), handoffInventory{
		complete: true, allocations: make(map[string]int), receipts: make(map[string]map[string]string), requests: make(map[string]*wf.ShutdownWorkerRequest),
	}}
	var groups, retrying, canceling []*dueGroup
	for _, cancel := range []bool{false, true} {
		for _, versioned := range []bool{false, true} {
			g := &dueGroup{cancel: cancel}
			if versioned {
				g.worker = &deployment.WorkerDeploymentOptions{DeploymentName: "due-" + uuid.NewString(), BuildId: "one", WorkerVersioningMode: enums.WORKER_VERSIONING_MODE_VERSIONED}
			}
			groups = append(groups, g)
			if cancel {
				canceling = append(canceling, g)
			} else {
				retrying = append(retrying, g)
			}
		}
	}
	// Groups share no queue, key or run, so each step may run them together.
	each := func(list []*dueGroup, step func(*dueGroup) error) error {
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
	if err := each(groups, func(g *dueGroup) error { return g.prepare(ctx, ns, first, peer) }); err != nil {
		return err
	}
	saved := map[string][]byte{}
	for _, g := range groups {
		if err := p.inventory.record(&g.drainGroup, dueRuns); err != nil {
			return err
		}
		if err := g.heartbeat(ctx, first, peer); err != nil {
			return err
		}
		if saved[g.key], err = (proto.MarshalOptions{Deterministic: true}).Marshal(g.req); err != nil {
			return err
		}
	}
	// A new History owner could otherwise push stored tasks again and release runs.
	if err := awaitRestoreFor(ctx, 2*time.Minute, "Handoff due transfer tasks settled", func(call context.Context) error {
		for _, g := range groups {
			if n, err := g.transferTasks(call, db); err != nil || n != 0 {
				return fmt.Errorf("stored transfer tasks=%d: %v", n, err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := each(groups, func(g *dueGroup) error { return g.arm(ctx, ns, first, peer) }); err != nil {
		return err
	}
	due := map[*dueGroup]map[string]time.Time{} // session retries by run
	plainDue := map[*dueGroup]map[string]time.Time{}
	var earliest, latest time.Time
	for _, g := range groups {
		due[g], plainDue[g] = map[string]time.Time{}, map[string]time.Time{}
		for run, views := range g.views {
			for id, v := range views {
				if !runIsRetry(id) {
					continue
				}
				if id == runRetrySession {
					due[g][run] = v.next
				} else {
					plainDue[g][run] = v.next
				}
				if earliest.IsZero() || v.next.Before(earliest) {
					earliest = v.next
				}
				if v.next.After(latest) {
					latest = v.next
				}
			}
		}
	}
	bound := func(call context.Context, g *dueGroup) (map[string]bool, error) { return g.bound(call, db, nsID) }
	if err := each(groups, func(g *dueGroup) error {
		n, err := bound(ctx, g)
		if err != nil || len(n) != dueRuns {
			return fmt.Errorf("expected every run bound, got %d: %v", len(n), err)
		}
		return g.probe(ctx, ns, "before shutdown", apis)
	}); err != nil {
		return err
	}
	for _, g := range groups {
		if err := loseShutdown(ctx, other, g.req); err != nil {
			return err
		}
	}
	if err := awaitRestoreFor(ctx, 15*time.Second, "Handoff due drains partial", func(call context.Context) error {
		for _, g := range groups {
			if n, err := bound(call, g); err != nil || len(n) == 0 || len(n) >= dueRuns-1 {
				return fmt.Errorf("expected partial drain %s bound=%d: %v", g.name(), len(n), err)
			}
		}
		return nil
	}); err != nil {
		return err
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
		return nil
	}
	steps := []func() error{swapMatching, func() error { return swapHistory(nextHistory) }}
	if order == "history" {
		slices.Reverse(steps)
	}
	// Cancel half of the runs in each state, through the new mix of owners.
	cancelHalf := func(g *dueGroup, phase string, all bool) ([]string, error) {
		n, err := bound(ctx, g)
		if err != nil {
			return nil, err
		}
		var runs []string
		counts := map[bool]int{}
		picked := map[bool]int{}
		for _, run := range g.order {
			if g.held[run] == nil {
				continue
			}
			if counts[n[run]]++; all || counts[n[run]]%2 == 0 {
				runs = append(runs, run)
				picked[n[run]]++
			}
		}
		if picked[true] == 0 || picked[false] == 0 {
			return nil, fmt.Errorf("need stranded and released runs to cancel, got %v", picked)
		}
		if err := g.requestCancels(ctx, ns, peer, runs); err != nil {
			return nil, err
		}
		fmt.Printf("Handoff due canceled phase=%q %s while_bound=%d while_unbound=%d\n", phase, g.name(), picked[true], picked[false])
		return runs, nil
	}
	if err := steps[0](); err != nil {
		return err
	}
	if err := each(groups, func(g *dueGroup) error {
		if g.cancel {
			if _, err := cancelHalf(g, "between", false); err != nil {
				return err
			}
		}
		return g.probe(ctx, ns, "between", apis)
	}); err != nil {
		return err
	}
	if err := steps[1](); err != nil {
		return err
	}
	late := make(map[*dueGroup][]string)
	for _, g := range canceling {
		// A started workflow task is not a quiesced run, so the guard must refuse.
		err := p.replay(ctx, &g.drainGroup, saved[g.key], false, func(*wf.ShutdownWorkerRequest) error {
			return errors.New("replayed with a workflow task in progress")
		})
		if err == nil || !strings.Contains(err.Error(), "invalid persisted binding") {
			return fmt.Errorf("expected a refusal for held workflow tasks %s: %v", g.name(), err)
		}
		if late[g], err = cancelHalf(g, "after", true); err != nil {
			return err
		}
	}
	fmt.Println("Handoff due refused held workflow tasks groups=2")
	if err := each(groups, func(g *dueGroup) error { return g.probe(ctx, ns, "after", apis) }); err != nil {
		return err
	}
	// Canceling unstarted activities creates a workflow task. Matching reports the
	// retired worker unavailable for it, which releases that run.
	if err := awaitRestoreFor(ctx, 20*time.Second, "Handoff due canceled runs released", func(call context.Context) error {
		for _, g := range canceling {
			n, err := bound(call, g)
			if err != nil {
				return err
			}
			for _, run := range late[g] {
				if n[run] {
					return fmt.Errorf("canceled run still bound %s", run)
				}
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for _, g := range canceling {
		n, err := bound(ctx, g)
		if err != nil {
			return err
		}
		fmt.Printf("Handoff due cancellation released %s late=%d early_still_bound=%d\n", g.name(), len(late[g]), len(n))
	}
	before := map[*dueGroup]map[string]bool{}
	for _, g := range retrying {
		if before[g], err = bound(ctx, g); err != nil {
			return err
		}
	}
	if left := time.Until(earliest); left < 3*time.Second {
		return fmt.Errorf("replacements overran the backoff by %s", 3*time.Second-left)
	}
	// One fresh worker per group waits on the normal queue before the timers fire.
	// Nobody polls for session activities, because no run is bound to it yet.
	plain := map[*dueGroup][]*wf.PollActivityTaskQueueResponse{}
	type delivery struct {
		g     *dueGroup
		tasks []*wf.PollActivityTaskQueueResponse
		err   error
	}
	deliveries := make(chan delivery, len(retrying))
	for _, g := range retrying {
		go func() {
			tasks, err := g.collect(ctx, ns, peer, g.q, uuid.NewString(), "retry-"+g.key, time.Until(latest)+30*time.Second, dueRuns)
			deliveries <- delivery{g, tasks, err}
		}()
	}
	for range retrying {
		d := <-deliveries
		if d.err != nil {
			return d.err
		}
		plain[d.g] = d.tasks
	}
	if err := each(retrying, func(g *dueGroup) error {
		var slowest time.Duration
		for i, task := range plain[g] {
			run := task.WorkflowExecution.RunId
			if task.ActivityId != runRetryPlain {
				return fmt.Errorf("unexpected delivery %s", task.ActivityId)
			}
			late, err := g.finishRetry(ctx, ns, task, plainDue[g][run], i, apis)
			if err != nil {
				return err
			}
			slowest = max(slowest, late)
			delete(g.views[run], runRetryPlain)
		}
		for run := range due[g] {
			v := g.views[run][runRetrySession]
			v.next = time.Time{} // due, but waiting for a worker
			g.views[run][runRetrySession] = v
		}
		fmt.Printf("Handoff due ordinary retries %s runs=%d latest_start=%s\n", g.name(), len(plain[g]), slowest)
		return nil
	}); err != nil {
		return err
	}
	// A due session retry tries the retired worker and so releases its own run.
	// The other runs had no reason to move and must stay stranded.
	expected := map[*dueGroup]map[string]bool{}
	for _, g := range retrying {
		expected[g] = maps.Clone(before[g])
		stranded, waiting := 0, 0
		for run := range due[g] {
			if before[g][run] {
				stranded++
			} else {
				waiting++
			}
			delete(expected[g], run)
		}
		if stranded == 0 || waiting == 0 || len(expected[g]) == 0 {
			return fmt.Errorf("retries did not cover both bindings %s stranded=%d unbound=%d other=%d", g.name(), stranded, waiting, len(expected[g]))
		}
		if err := awaitRestoreFor(ctx, 30*time.Second, "Handoff due retries released "+g.key, func(call context.Context) error {
			n, err := bound(call, g)
			if err != nil || !maps.Equal(n, expected[g]) {
				return fmt.Errorf("bound=%d expected=%d: %v", len(n), len(expected[g]), err)
			}
			return nil
		}); err != nil {
			return err
		}
		fmt.Printf("Handoff due session retries %s due_while_bound=%d due_while_unbound=%d still_bound_without_retry=%d\n", g.name(), stranded, waiting, len(expected[g]))
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(max(5*time.Second, time.Until(latest.Add(5*time.Second)))):
	}
	// Unbound retries stay undelivered at attempt 2, and every other binding
	// still needs the explicit replay.
	recovered := 0
	for _, g := range groups {
		n, err := bound(ctx, g)
		if err != nil || !g.cancel && !maps.Equal(n, expected[g]) {
			return fmt.Errorf("bindings changed without a replay %s bound=%d: %v", g.name(), len(n), err)
		}
		recovered += len(n)
		if err := g.probe(ctx, ns, "due", apis); err != nil {
			return err
		}
		if err := p.refuseUnsafe(ctx, &g.drainGroup, saved[g.key]); err != nil {
			return err
		}
	}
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
	if err := each(groups, func(g *dueGroup) error {
		if err := g.probe(ctx, ns, "released", apis); err != nil {
			return err
		}
		complete := func(api wf.WorkflowServiceClient, token []byte) error {
			return g.complete(ctx, ns, api, token, g.identity, g.key)
		}
		if !g.cancel {
			if err := g.settleOnce(ctx, ns, runActiveSession, apis, complete); err != nil {
				return err
			}
		} else {
			// A worker may still cancel, complete or fail after a cancel request.
			if err := g.settleOnce(ctx, ns, runActiveSession, apis, func(api wf.WorkflowServiceClient, token []byte) error { return g.canceled(ctx, ns, api, token) }); err != nil {
				return err
			}
			if err := g.settleOnce(ctx, ns, runActivePlain, apis, complete); err != nil {
				return err
			}
			if err := g.settleOnce(ctx, ns, runCanceling, apis, func(api wf.WorkflowServiceClient, token []byte) error { return g.fail(ctx, ns, api, token) }); err != nil {
				return err
			}
		}
		if err := g.finish(ctx, ns, due[g], first, peer); err != nil {
			return err
		}
		_, err := g.persisted(ctx, db, nsID, true)
		return err
	}); err != nil {
		return err
	}
	fmt.Printf("Handoff due sequential verified first=%s runs=%d replay_recovered=%d matching=%s->%s history=%s->%s\n", order, len(groups)*dueRuns, recovered, owner, nextMatching, history, nextHistory)
	return nil
}
