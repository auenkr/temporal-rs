package main

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	serverqueue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type handoffProbe struct {
	db        *sql.DB
	nsID      uuid.UUID
	api       wf.WorkflowServiceClient
	queue     matching.MatchingServiceClient
	inventory handoffInventory
}

type drainSnapshot struct {
	bound, loaded int
	registered    bool
}

// Only valid for a complete, quiesced manifest. A new Matching owner
// can have no partitions loaded while History still has live bindings.
func (p handoffProbe) read(ctx context.Context, g *drainGroup, closed bool) (drainSnapshot, error) {
	var s drainSnapshot
	if err := p.inventory.check(g); err != nil {
		return s, err
	}
	n, err := g.persisted(ctx, p.db, p.nsID, closed)
	if err != nil {
		return s, err
	}
	s.bound = n
	_, err = p.api.DescribeWorker(ctx, &wf.DescribeWorkerRequest{Namespace: g.req.Namespace, WorkerInstanceKey: g.key})
	if err != nil && status.Code(err) != codes.NotFound {
		return s, err
	}
	s.registered = err == nil
	for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
		_, err := p.queue.DescribeTaskQueuePartition(ctx, &matching.DescribeTaskQueuePartitionRequest{
			NamespaceId: p.nsID.String(), OnlyIfLoaded: true,
			TaskQueuePartition: &serverqueue.TaskQueuePartition{TaskQueue: g.q.Name, TaskQueueType: kind, PartitionId: &serverqueue.TaskQueuePartition_StickyName{StickyName: g.key}},
			Versions:           &tq.TaskQueueVersionSelection{Unversioned: true},
		})
		if err == nil {
			s.loaded++
		} else if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "partition was not loaded" {
			return s, err
		}
	}
	return s, nil
}

func (p handoffProbe) ready(ctx context.Context, g *drainGroup) error {
	stable := false
	return awaitRestoreFor(ctx, 90*time.Second, "Handoff ready "+g.key, func(call context.Context) error {
		s, err := p.read(call, g, false)
		if err != nil || s != (drainSnapshot{}) {
			stable = false
			return fmt.Errorf("drain pending %+v: %v", s, err)
		}
		if !stable {
			stable = true
			return fmt.Errorf("confirming release")
		}
		return nil
	})
}

func loseShutdown(ctx context.Context, side int, req *wf.ShutdownWorkerRequest) error {
	b, cleanup, err := newMemberBalancer(req.Namespace)
	if err != nil {
		return err
	}
	defer cleanup()
	call, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	f := &memberLoss{path: "/temporal.api.workflowservice.v1.WorkflowService/ShutdownWorker", side: side, after: true, reply: &wf.ShutdownWorkerResponse{}, done: make(chan error, 1)}
	b.next.Store(uint64(side))
	b.loss.Store(f)
	resp, err := wf.NewWorkflowServiceClient(b.conn).ShutdownWorker(call, req)
	if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "fixture interruption" || resp != nil || b.counts()[side] != 1 {
		return fmt.Errorf("lost shutdown routes=%v response=%v err=%v", b.counts(), resp, err)
	}
	return <-f.done
}

func plannedMatchingHandoff(ctx context.Context, ns string, api wf.WorkflowServiceClient, c *cluster.Cluster) error {
	db, err := memberFixtureDB()
	if err != nil {
		return err
	}
	defer db.Close()
	desc, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
	if err != nil {
		return err
	}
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
	apis := []wf.WorkflowServiceClient{api, wf.NewWorkflowServiceClient(rc)}
	owner := os.Getenv("EVALS_FIXED_MATCHING")
	side, other, next := 0, 1, cluster.Rust
	if owner == cluster.Rust {
		side, other, next = 1, 0, cluster.Go
	} else if owner != cluster.Go {
		return fmt.Errorf("invalid owner %q", owner)
	} else if os.Getenv("EVALS_SHUTDOWN_CONTROL") == "true" {
		other, next = 0, cluster.Go
	}
	first, peer := apis[side], apis[other]
	p := handoffProbe{db, uuid.MustParse(desc.GetNamespaceInfo().GetId()), peer, matching.NewMatchingServiceClient(mc), handoffInventory{
		complete: true, allocations: make(map[string]int), receipts: make(map[string]map[string]string), requests: make(map[string]*wf.ShutdownWorkerRequest),
	}}
	swap := func(to string) error {
		if err := c.SwapMatching(ctx, to); err != nil {
			return err
		}
		for _, listener := range apis {
			if err := waitForQueuePeer(ctx, ns, listener); err != nil {
				return err
			}
		}
		return nil
	}
	live := func(g *drainGroup) error {
		s, err := p.read(ctx, g, false)
		if err != nil || !s.registered || s.bound != len(g.runs) || s.loaded == 0 {
			return fmt.Errorf("expected live worker %s %+v: %v", g.key, s, err)
		}
		return nil
	}
	prepare := func(g *drainGroup, n int) error {
		if err := g.prepare(ctx, ns, first, peer, n, 10*time.Minute); err != nil {
			return err
		}
		if err := p.inventory.record(g, n); err != nil {
			return err
		}
		if err := g.heartbeat(ctx, first, peer); err != nil {
			return err
		}
		return live(g)
	}
	finish := func(g *drainGroup) error {
		if err := p.ready(ctx, g); err != nil {
			return err
		}
		copyGroup := *g
		copyGroup.runs = maps.Clone(g.runs)
		if err := copyGroup.finish(ctx, ns, first, peer); err != nil {
			return err
		}
		_, err := g.persisted(ctx, db, p.nsID, true)
		return err
	}
	planned := new(drainGroup)
	if err := prepare(planned, 8); err != nil {
		return err
	}
	if err := shutdownOK(ctx, first, planned.req); err != nil {
		return err
	}
	if err := p.ready(ctx, planned); err != nil {
		return err
	}
	if err := swap(next); err != nil {
		return err
	}
	if err := finish(planned); err != nil {
		return err
	}
	fmt.Printf("Handoff planned %s -> %s verified\n", owner, next)

	old := new(drainGroup)
	if err := prepare(old, 16); err != nil {
		return err
	}
	saved, err := proto.MarshalOptions{Deterministic: true}.Marshal(old.req)
	if err != nil {
		return err
	}
	if err := loseShutdown(ctx, other, old.req); err != nil {
		return err
	}
	if err := awaitRestoreFor(ctx, 10*time.Second, "Handoff partial", func(call context.Context) error {
		s, err := p.read(call, old, false)
		if err != nil || s.bound == 0 || s.bound >= len(old.runs) || s.registered {
			return fmt.Errorf("expected partial drain %+v: %v", s, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := swap(owner); err != nil {
		return err
	}
	if err := awaitRestoreFor(ctx, 15*time.Second, "Handoff unloaded but unsafe", func(call context.Context) error {
		s, err := p.read(call, old, false)
		if err != nil || s.bound == 0 || s.loaded != 0 || s.registered {
			return fmt.Errorf("expected stranded bindings %+v: %v", s, err)
		}
		fmt.Printf("Handoff blocked %+v\n", s)
		return nil
	}); err != nil {
		return err
	}
	if err := p.refuseUnsafe(ctx, old, saved); err != nil {
		return err
	}
	replay := func(listener wf.WorkflowServiceClient, closed bool) error {
		return p.replay(ctx, old, saved, closed, func(req *wf.ShutdownWorkerRequest) error {
			return shutdownOK(ctx, listener, req)
		})
	}
	for _, listener := range []wf.WorkflowServiceClient{first, peer} {
		if err := replay(listener, false); err != nil {
			return err
		}
	}
	if err := finish(old); err != nil {
		return err
	}
	controls := []*drainGroup{{q: old.q, identity: old.identity}, {}}
	for _, g := range controls {
		if err := prepare(g, 2); err != nil {
			return err
		}
	}
	fresh := controls[0]
	if fresh.req.Identity != old.req.Identity || fresh.key == old.key || fresh.q.Name != old.q.Name {
		return fmt.Errorf("expected same worker name and queue with a fresh generation")
	}
	for _, listener := range []wf.WorkflowServiceClient{peer, first} {
		if err := replay(listener, true); err != nil {
			return err
		}
	}
	if err := awaitRestoreFor(ctx, 45*time.Second, "Handoff stale replay unloaded", func(call context.Context) error {
		s, err := p.read(call, old, true)
		if err != nil || s != (drainSnapshot{}) {
			return fmt.Errorf("stale drain pending %+v: %v", s, err)
		}
		return err
	}); err != nil {
		return err
	}
	for _, g := range controls {
		if err := live(g); err != nil {
			return err
		}
		if err := shutdownOK(ctx, peer, g.req); err != nil {
			return err
		}
		if err := finish(g); err != nil {
			return err
		}
	}
	fmt.Printf("Handoff verified lost reply %s -> %s duplicate and stale replay isolated\n", next, owner)
	return nil
}
