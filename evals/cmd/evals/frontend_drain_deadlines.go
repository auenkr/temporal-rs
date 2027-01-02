package main

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	workerpb "go.temporal.io/api/worker/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Inspect execution protobufs without loading a partition or touching History's
// mutable-state cache. A session binding has no sticky schedule-to-start timer.
func (g *drainGroup) persisted(ctx context.Context, db *sql.DB, nsID uuid.UUID, closed bool) (int, error) {
	query := memberSQL(`SELECT e.data,e.next_event_id,c.status FROM executions e
		JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
		WHERE e.namespace_id=? AND e.workflow_id=? AND e.run_id=?`)
	n := 0
	for _, ex := range g.runs {
		run := uuid.MustParse(ex.RunId)
		var raw []byte
		var next, state int
		if err := db.QueryRowContext(ctx, query, nsID[:], ex.WorkflowId, run[:]).Scan(&raw, &next, &state); err != nil {
			return 0, err
		}
		var info persistence.WorkflowExecutionInfo
		if err := proto.Unmarshal(raw, &info); err != nil {
			return 0, err
		}
		if info.SignalCount != 1 || next < 7 || state != int(enums.WORKFLOW_EXECUTION_STATUS_RUNNING) && !closed || closed && state != int(enums.WORKFLOW_EXECUTION_STATUS_COMPLETED) {
			return 0, fmt.Errorf("run=%s signals=%d next=%d status=%d closed=%t", run, info.SignalCount, next, state, closed)
		}
		if info.SessionState != nil {
			if closed || info.StickyTaskQueue != g.key || info.StickyScheduleToStartTimeout != nil || info.WorkflowTaskStartedEventId != 0 {
				return 0, fmt.Errorf("invalid persisted binding run=%s sticky=%s timeout=%v started=%d", run, info.StickyTaskQueue, info.StickyScheduleToStartTimeout, info.WorkflowTaskStartedEventId)
			}
			n++
		} else if info.StickyTaskQueue != "" {
			return 0, fmt.Errorf("unexpected sticky queue %q", info.StickyTaskQueue)
		}
	}
	return n, nil
}

func (g *drainGroup) heartbeat(ctx context.Context, first, peer wf.WorkflowServiceClient) error {
	beat := proto.CloneOf(g.req.WorkerHeartbeat)
	beat.Status = enums.WORKER_STATUS_RUNNING
	if _, err := first.RecordWorkerHeartbeat(ctx, &wf.RecordWorkerHeartbeatRequest{Namespace: g.req.Namespace, Identity: g.req.Identity, WorkerHeartbeat: []*workerpb.WorkerHeartbeat{beat}}); err != nil {
		return err
	}
	r, err := peer.DescribeWorker(ctx, &wf.DescribeWorkerRequest{Namespace: g.req.Namespace, WorkerInstanceKey: g.key})
	if err != nil || r.GetWorkerInfo().GetWorkerHeartbeat().GetWorkerInstanceKey() != g.key {
		return fmt.Errorf("missing live heartbeat %s: %v", g.key, err)
	}
	return nil
}

func drainDeadlines(ctx context.Context, ns string, first, peer wf.WorkflowServiceClient, restart, swap func() error) error {
	const ttl = 5 * time.Minute
	const sweep = time.Minute
	const window = ttl + sweep + 15*time.Second
	ctx, cancel := context.WithTimeout(ctx, 12*time.Minute)
	defer cancel()
	db, err := memberFixtureDB()
	if err != nil {
		return err
	}
	defer db.Close()
	desc, err := first.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
	if err != nil {
		return err
	}
	nsID := uuid.MustParse(desc.GetNamespaceInfo().GetId())
	natural, replay, expiry := new(drainGroup), new(drainGroup), new(drainGroup)
	interrupted := []*drainGroup{natural, replay}
	for _, g := range interrupted {
		if err := g.prepare(ctx, ns, first, peer, 16, 15*time.Minute); err != nil {
			return err
		}
		if err := g.heartbeat(ctx, first, peer); err != nil {
			return err
		}
		if n, err := g.persisted(ctx, db, nsID, false); err != nil || n != 16 {
			return fmt.Errorf("initial bindings=%d: %v", n, err)
		}
	}
	for _, g := range interrupted {
		if err := shutdownOK(ctx, first, g.req); err != nil {
			return err
		}
		if _, err := peer.DescribeWorker(ctx, &wf.DescribeWorkerRequest{Namespace: ns, WorkerInstanceKey: g.key}); status.Code(err) != codes.NotFound {
			return fmt.Errorf("shutdown registry entry: %v", err)
		}
	}
	cut := func(call context.Context, phase string) error {
		for i, g := range interrupted {
			n, err := g.persisted(call, db, nsID, false)
			if err != nil || n <= 0 || n >= len(g.runs) {
				return fmt.Errorf("expected interrupted drain phase=%s group=%d bound=%d: %v", phase, i, n, err)
			}
			fmt.Printf("Drain cut phase=%s group=%d bound=%d\n", phase, i, n)
		}
		return nil
	}
	if err := awaitRestoreFor(ctx, 10*time.Second, "Both drains active", func(call context.Context) error { return cut(call, "initial") }); err != nil {
		return err
	}
	if err := restart(); err != nil {
		return err
	}
	if err := cut(ctx, "frontend"); err != nil {
		return err
	}
	if err := swap(); err != nil {
		return err
	}
	replaced := time.Now()
	if err := cut(ctx, "matching"); err != nil {
		return err
	}
	// Replay only the control. The other interrupted queue gets no writes,
	// polls, heartbeats or queue descriptions during the observation window.
	if err := shutdownOK(ctx, peer, replay.req); err != nil {
		return err
	}
	if err := expiry.prepare(ctx, ns, first, peer, 1, 15*time.Minute); err != nil {
		return err
	}
	if n, err := expiry.persisted(ctx, db, nsID, false); err != nil || n != 1 {
		return fmt.Errorf("expiry control bindings=%d: %v", n, err)
	}
	sent := time.Now()
	if err := expiry.heartbeat(ctx, first, peer); err != nil {
		return err
	}
	lookup := &wf.DescribeWorkerRequest{Namespace: ns, WorkerInstanceKey: expiry.key}
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	previous := [3]int{-1, -1, -1}
	var evicted bool
	var release [3]time.Duration
	for {
		_, err := peer.DescribeWorker(ctx, lookup)
		if status.Code(err) == codes.NotFound {
			if !evicted {
				fmt.Printf("Drain expiry heartbeat removed age=%s\n", time.Since(sent))
				evicted = true
			}
		} else if err != nil || evicted {
			return fmt.Errorf("unexpected expiry registry state: %v", err)
		}
		for i, g := range []*drainGroup{natural, replay, expiry} {
			n, err := g.persisted(ctx, db, nsID, false)
			if err != nil || previous[i] >= 0 && n > previous[i] {
				return fmt.Errorf("drain group=%d previous=%d bound=%d: %v", i, previous[i], n, err)
			}
			if n != previous[i] {
				fmt.Printf("Drain sample group=%d since_swap=%s heartbeat_age=%s bound=%d\n", i, time.Since(replaced), time.Since(sent), n)
				previous[i] = n
				if n == 0 {
					release[i] = time.Since(replaced)
					if i == 2 {
						release[i] = time.Since(sent)
					}
				}
			}
		}
		if time.Since(sent) >= window {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
	fmt.Printf("Drain deadlines elapsed=%s natural_remaining=%d natural_release=%s immediate_release=%s ttl_release=%s\n", time.Since(replaced), previous[0], release[0], release[1], release[2])
	if previous[1] != 0 || previous[2] != 0 || !evicted || release[2] < ttl {
		return fmt.Errorf("control failed counts=%v evicted=%t times=%v", previous, evicted, release)
	}
	if previous[0] > 0 {
		at := time.Now()
		if err := shutdownOK(ctx, peer, natural.req); err != nil {
			return err
		}
		if err := awaitRestoreFor(ctx, 45*time.Second, "Delayed replay released", func(call context.Context) error {
			n, err := natural.persisted(call, db, nsID, false)
			if err != nil || n != 0 {
				return fmt.Errorf("delayed replay bound=%d: %v", n, err)
			}
			return nil
		}); err != nil {
			return err
		}
		fmt.Printf("Drain delayed replay duration=%s\n", time.Since(at))
	}
	for _, g := range []*drainGroup{natural, replay, expiry} {
		// finish consumes its pending map while checking unique deliveries.
		verify := *g
		verify.runs = maps.Clone(g.runs)
		if err := g.finish(ctx, ns, first, peer); err != nil {
			return err
		}
		if _, err := verify.persisted(ctx, db, nsID, true); err != nil {
			return err
		}
	}
	fmt.Println("Drain deadlines verified runs=33")
	return nil
}
