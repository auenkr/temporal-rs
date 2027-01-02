package main

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// SDK sessions bind activities to a resource queue. Complete each session
// before retiring its owner. The ordinary activity spans graceful Stop.
func boundShutdownWorkflow(ctx workflow.Context) ([]string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute, ScheduleToCloseTimeout: 2 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	var ids []string
	for stage := range 2 {
		if stage == 1 {
			workflow.GetSignalChannel(ctx, "resume").Receive(ctx, nil)
		}
		session, err := workflow.CreateSession(ctx, &workflow.SessionOptions{CreationTimeout: time.Minute, ExecutionTimeout: 2 * time.Minute})
		if err != nil {
			return nil, err
		}
		ids = append(ids, workflow.GetSessionInfo(session).SessionID)
		for i := range 2 {
			if err := workflow.ExecuteActivity(session, "SessionDelivery", stage*3+i).Get(session, nil); err != nil {
				workflow.CompleteSession(session)
				return nil, err
			}
		}
		workflow.CompleteSession(session)
		if stage == 0 {
			if err := workflow.ExecuteActivity(ctx, "SessionDelivery", 2).Get(ctx, nil); err != nil {
				return nil, err
			}
		}
	}
	return ids, nil
}

type sessionDeliveries struct {
	mu     sync.Mutex
	queues []string
	held   chan struct{}
}

func (d *sessionDeliveries) deliver(ctx context.Context, stage, index int) error {
	d.mu.Lock()
	info := activity.GetInfo(ctx)
	want := len(d.queues)
	d.queues = append(d.queues, info.TaskQueue)
	d.mu.Unlock()
	if want != index || index/3 != stage || info.Attempt != 1 {
		return fmt.Errorf("delivery index=%d expected=%d worker=%d attempt=%d", index, want, stage, info.Attempt)
	}
	if index == 2 {
		close(d.held)
		select {
		case <-activity.GetWorkerStopChannel(ctx):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (d *sessionDeliveries) check(ctx context.Context, api wf.WorkflowServiceClient, ns, name string, run *common.WorkflowExecution, stage int) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	want := 3 + 2*stage
	q := d.queues
	if len(q) != want || q[0] == "" || q[0] == name || q[0] != q[1] || q[2] != name ||
		stage == 1 && (q[3] == "" || q[3] == name || q[3] == q[0] || q[3] != q[4]) {
		return fmt.Errorf("delivery queues stage=%d normal=%s got=%v", stage, name, q)
	}
	h, err := fullLocalHistory(ctx, api, ns, run)
	if err != nil {
		return err
	}
	scheduled := map[int64]bool{}
	completed := 0
	for _, e := range h.Events {
		if a := e.GetActivityTaskScheduledEventAttributes(); a.GetActivityType().GetName() == "SessionDelivery" {
			if len(scheduled) >= want || a.GetTaskQueue().GetName() != q[len(scheduled)] {
				return fmt.Errorf("unexpected schedule %v", e)
			}
			scheduled[e.EventId] = true
		}
		if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
			if pending, ok := scheduled[a.ScheduledEventId]; ok {
				if !pending {
					return fmt.Errorf("duplicate completion %v", e)
				}
				scheduled[a.ScheduledEventId] = false
				completed++
			}
		}
	}
	if len(scheduled) != want || completed != want {
		return fmt.Errorf("delivery schedules=%d completed=%d want=%d", len(scheduled), completed, want)
	}
	return nil
}

func shutdownSessionPair(ctx context.Context, ns string, api wf.WorkflowServiceClient, c *cluster.Cluster, restart func(func(int) error) error) error {
	conn, err := grpc.NewClient("passthrough:///"+signalRustAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	apis := []wf.WorkflowServiceClient{api, wf.NewWorkflowServiceClient(conn)}
	address := []string{cluster.FrontendAddress, signalRustAddress}
	owner := os.Getenv("EVALS_FIXED_MATCHING")
	control := os.Getenv("EVALS_SHUTDOWN_CONTROL") == "true"
	side, next := 0, cluster.Rust
	if owner == cluster.Rust {
		side, next = 1, cluster.Go
	} else if owner != cluster.Go {
		return fmt.Errorf("invalid initial matching %q", owner)
	}
	if control {
		next = cluster.Go
	}
	if os.Getenv("EVALS_OPEN_SESSION") == "true" {
		peer := 1 - side
		if control {
			peer = side
		}
		if os.Getenv("EVALS_SESSION_LOSS") == "true" {
			return sessionLossPair(ctx, ns, address[side], address[peer], apis[side], apis[peer], func() error { return restart(nil) }, func() error {
				if err := c.SwapMatching(ctx, next); err != nil {
					return err
				}
				for _, listener := range apis {
					if err := waitForQueuePeer(ctx, ns, listener); err != nil {
						return err
					}
				}
				return nil
			})
		}
		return openSessionPair(ctx, ns, address[side], apis[side], apis[peer], func() error {
			if err := restart(nil); err != nil {
				return err
			}
			if err := c.SwapMatching(ctx, next); err != nil {
				return err
			}
			for _, listener := range apis {
				if err := waitForQueuePeer(ctx, ns, listener); err != nil {
					return err
				}
			}
			return nil
		})
	}
	d := &sessionDeliveries{held: make(chan struct{})}
	name := "sdk-session-" + uuid.NewString()
	run := &common.WorkflowExecution{WorkflowId: uuid.NewString()}
	var oldKey string
	for stage := range 2 {
		peer := 1 - side
		if control {
			peer = side
		}
		if err := shutdownPolls(ctx, ns, apis[side], apis[peer], true, 2); err != nil {
			return fmt.Errorf("partition shutdown matching=%s frontend=%d: %w", owner, side, err)
		}
		fmt.Printf("Shutdown partitions matching=%s frontend=%d pending=32 late=32 heartbeat=evicted\n", owner, side)
		key, err := d.runWorker(ctx, ns, name, address[side], run, stage)
		if err != nil {
			return fmt.Errorf("session stage=%d matching=%s frontend=%d: %w", stage, owner, side, err)
		}
		if key == "" || key == oldKey {
			return fmt.Errorf("unexpected SDK instance %q", key)
		}
		oldKey = key
		for _, listener := range apis {
			if err := d.check(ctx, listener, ns, name, run, stage); err != nil {
				return err
			}
		}
		if stage == 0 {
			if err := restart(nil); err != nil {
				return err
			}
			if err := c.SwapMatching(ctx, next); err != nil {
				return err
			}
			for _, listener := range apis {
				if err := waitForQueuePeer(ctx, ns, listener); err != nil {
					return err
				}
				if err := d.check(ctx, listener, ns, name, run, stage); err != nil {
					return err
				}
			}
			side, owner = peer, next
		}
	}
	fmt.Printf("Shutdown sessions verified run=%s sessions=2 deliveries=5\n", run.RunId)
	return nil
}

func (d *sessionDeliveries) runWorker(ctx context.Context, ns, name, addr string, run *common.WorkflowExecution, stage int) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	var mu sync.Mutex
	stops := map[string]string{}
	var failure error
	observe := func(call context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := invoke(call, method, req, reply, cc, opts...)
		if r, ok := req.(*wf.ShutdownWorkerRequest); ok {
			mu.Lock()
			if err != nil {
				failure = err
			}
			stops[r.TaskQueue] = r.WorkerInstanceKey
			mu.Unlock()
		}
		return err
	}
	opts := client.Options{HostPort: addr, Namespace: ns, Identity: uuid.NewString()}
	opts.ConnectionOptions.DialOptions = []grpc.DialOption{grpc.WithChainUnaryInterceptor(observe)}
	sdk, err := client.DialContext(ctx, opts)
	if err != nil {
		return "", err
	}
	defer sdk.Close()
	w := worker.New(sdk, name, worker.Options{EnableSessionWorker: true, WorkerStopTimeout: 20 * time.Second, DisableRegistrationAliasing: true})
	w.RegisterWorkflowWithOptions(boundShutdownWorkflow, workflow.RegisterOptions{Name: "ShutdownBound"})
	w.RegisterActivityWithOptions(func(ctx context.Context, index int) error {
		return d.deliver(ctx, stage, index)
	}, activity.RegisterOptions{Name: "SessionDelivery"})
	if err := w.Start(); err != nil {
		return "", err
	}
	defer w.Stop()
	if stage == 0 {
		h, err := sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: run.WorkflowId, TaskQueue: name, WorkflowExecutionTimeout: 6 * time.Minute}, "ShutdownBound")
		if err != nil {
			return "", err
		}
		run.RunId = h.GetRunID()
		select {
		case <-d.held:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	} else {
		if err := sdk.SignalWorkflow(ctx, run.WorkflowId, run.RunId, "resume", true); err != nil {
			return "", err
		}
		var ids []string
		if err := sdk.GetWorkflow(ctx, run.WorkflowId, run.RunId).Get(ctx, &ids); err != nil || len(ids) != 2 || ids[0] == "" || ids[1] == "" || ids[0] == ids[1] {
			return "", fmt.Errorf("session results %v: %v", ids, err)
		}
	}
	w.Stop()
	mu.Lock()
	defer mu.Unlock()
	d.mu.Lock()
	defer d.mu.Unlock()
	key := stops[name]
	if failure != nil || key == "" || len(stops) != 3 || stops[name+"__internal_session_creation"] != key || len(d.queues) <= stage*3 || stops[d.queues[stage*3]] != key {
		return "", fmt.Errorf("SDK shutdown requests %v deliveries=%v: %v", stops, d.queues, failure)
	}
	fmt.Printf("Shutdown SDK stage=%d instance=%s queues=%v\n", stage, key, stops)
	return key, nil
}
