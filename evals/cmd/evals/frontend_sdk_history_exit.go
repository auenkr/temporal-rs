package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

type sdkExit func(afterReap func() error) error

func (p *sdkPending) beforeAdmission(ctx context.Context, c client.Client, queue string, exit sdkExit) error {
	log := filepath.Join(os.Getenv("RUNNER_TEMP"), "update-waits.log")
	if err := os.WriteFile(log+".arm", []byte(p.ref.UpdateID), 0600); err != nil {
		return err
	}
	defer os.Remove(log + ".arm")
	defer os.Remove(log + ".held")
	call, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := p.submitHeld(call, c, queue)
		done <- err
	}()
	for {
		select {
		case err := <-done:
			return fmt.Errorf("SDK returned before admission gate: %v", err)
		case <-call.Done():
			return call.Err()
		case <-time.After(20 * time.Millisecond):
		}
		held, err := os.ReadFile(log + ".held")
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		if string(held) == p.ref.UpdateID {
			break
		}
	}
	return exit(func() error {
		if err := os.Remove(log + ".arm"); err != nil {
			return err
		}
		select {
		case err := <-done:
			if fmt.Sprintf("%T", err) != "*internal.WorkflowUpdateServiceTimeoutOrCanceledError" || !strings.Contains(err.Error(), context.DeadlineExceeded.Error()) {
				return fmt.Errorf("unexpected SDK result before admission %T: %v", err, err)
			}
			fmt.Printf("SDK pre-admission exit multi=%t error=%T %v\n", p.multi, err, err)
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
}

// The proxy has verified the backend frame and trailers. Keep the first
// success private until both listeners agree on the replacement owner.
func (b *memberBalancer) exitReply(ctx context.Context, p *sdkPending, path string, exit sdkExit, control bool, invoke func(context.Context) error) (*sdkLoss, error) {
	call, cancel := context.WithTimeout(ctx, 150*time.Second)
	defer cancel()
	recovered := false
	f := &sdkLoss{path: path, mode: "lost", beforeLoss: func() error {
		fmt.Printf("SDK History captured path=%s multi=%t id=%s\n", path, p.multi, p.ref.UpdateID)
		if err := exit(nil); err != nil {
			return err
		}
		recovered = true
		if control {
			b.next.Store(0)
		}
		return nil
	}}
	b.next.Store(uint64(p.side))
	b.sdk.Store(f)
	err := invoke(call)
	b.sdk.Store(nil)
	f.mu.Lock()
	defer f.mu.Unlock()
	fmt.Printf("SDK History retry path=%s routes=%v recovered=%t error=%v\n", path, f.sides, recovered, err)
	want := 1 - p.side
	if control {
		want = 0
	}
	if err != nil || !recovered || f.err != nil || f.id != p.ref.UpdateID || len(f.sides) != 2 || f.sides[0] != p.side || f.sides[1] != want {
		return nil, fmt.Errorf("SDK retry %v proxy=%v client=%v", f.sides, f.err, err)
	}
	return f, nil
}

func sdkHistoryExit(ctx context.Context, ns string, api wf.WorkflowServiceClient, exit sdkExit, control bool) error {
	if os.Getenv("RUNNER_TEMP") == "" || os.Getenv("EVALS_BEFORE_ADMISSION") != "true" {
		return fmt.Errorf("missing disposable admission gate")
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
	b, cleanup, err := newMemberBalancer(ns)
	if err != nil {
		return err
	}
	defer cleanup()
	var clients []client.Client
	for _, addr := range []string{cluster.FrontendAddress, signalRustAddress, b.addr} {
		c, err := client.DialContext(ctx, client.Options{HostPort: addr, Namespace: ns})
		if err != nil {
			return err
		}
		defer c.Close()
		clients = append(clients, c)
	}
	sdk := clients[2]
	readers := [2]client.Client{clients[0], clients[1]}
	if control {
		clients[1] = clients[0]
	}
	var pending []*sdkPending
	queue := "sdk-exit-" + uuid.NewString()
	for _, multi := range []bool{true, false} {
		start := smokeStartRequest(ns)
		p := &sdkPending{multi: multi, ref: client.GetWorkflowUpdateHandleOptions{WorkflowID: start.WorkflowId, UpdateID: uuid.NewString()}}
		if !multi {
			if !control {
				p.side = 1
			}
			run, err := clients[1-p.side].ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: start.WorkflowId, TaskQueue: queue}, "HeldCounter")
			if err != nil {
				return err
			}
			p.ref.RunID = run.GetRunID()
		}
		if err := p.beforeAdmission(ctx, clients[1-p.side], queue, exit); err != nil {
			return err
		}
		if multi {
			q := memberSQL("SELECT (SELECT COUNT(*) FROM executions WHERE namespace_id=? AND workflow_id=?), (SELECT COUNT(*) FROM current_executions WHERE namespace_id=? AND workflow_id=?)")
			var runs, current int
			if err := db.QueryRowContext(ctx, q, nsID[:], start.WorkflowId, nsID[:], start.WorkflowId).Scan(&runs, &current); err != nil || runs != 0 || current != 0 {
				return fmt.Errorf("before retry runs=%d current=%d: %v", runs, current, err)
			}
		} else {
			q := memberSQL("SELECT create_request_id FROM current_executions WHERE namespace_id=? AND workflow_id=?")
			if err := db.QueryRowContext(ctx, q, nsID[:], start.WorkflowId).Scan(&start.RequestId); err != nil {
				return err
			}
			p.check = interruptionRows(ctx, db, nsID, start)
			if err := p.check(p.ref.RunID, 2, false); err != nil {
				return err
			}
			// Membership converges before a cached History connection necessarily
			// reconnects. Require both public paths to read the untouched run.
			run := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: p.ref.RunID}
			for _, reader := range readers {
				if err := awaitRestoreFor(ctx, 30*time.Second, "SDK History exact run reachable", func(call context.Context) error {
					h, err := fullLocalHistory(call, reader.WorkflowService(), ns, run)
					if err != nil || len(h.GetEvents()) != 2 {
						return fmt.Errorf("pre-worker history events=%d: %v", len(h.GetEvents()), err)
					}
					return nil
				}); err != nil {
					return err
				}
			}
		}
		pending = append(pending, p)
	}
	w := worker.New(clients[0], queue, worker.Options{DisableRegistrationAliasing: true})
	w.RegisterWorkflowWithOptions(heldCounter, workflow.RegisterOptions{Name: "HeldCounter"})
	w.RegisterWorkflowWithOptions(validationCounter, workflow.RegisterOptions{Name: "ValidationCounter"})
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	for _, p := range pending {
		path := sdkUpdatePath
		if p.multi {
			path = sdkMultiPath
		}
		var h client.WorkflowUpdateHandle
		f, err := b.exitReply(ctx, p, path, exit, control, func(call context.Context) error {
			var err error
			h, err = p.submitHeld(call, sdk, queue)
			return err
		})
		if err != nil || h.RunID() != f.run || h.UpdateID() != p.ref.UpdateID || !p.multi && p.ref.RunID != f.run {
			return fmt.Errorf("acceptance %v: %v", p.ref, err)
		}
		if p.multi {
			p.check = interruptionRows(ctx, db, nsID, &wf.StartWorkflowExecutionRequest{WorkflowId: p.ref.WorkflowID, RequestId: f.createID})
		}
		p.ref.RunID = f.run
		p.run = &common.WorkflowExecution{WorkflowId: p.ref.WorkflowID, RunId: f.run}
		if err := p.history(ctx, api, ns, false); err != nil {
			return err
		}
		if err := clients[p.side].SignalWorkflow(ctx, p.ref.WorkflowID, p.ref.RunID, "release", true); err != nil {
			return err
		}
		var count int
		f, err = b.exitReply(ctx, p, sdkPollPath, exit, control, func(call context.Context) error {
			return sdk.GetWorkflowUpdateHandle(p.ref).Get(call, &count)
		})
		if err != nil || count != 1 || f.run != p.ref.RunID {
			return fmt.Errorf("completion result %d: %v", count, err)
		}
		if err := p.finishSDK(ctx, clients[p.side], 1); err != nil {
			return err
		}
		if err := p.history(ctx, api, ns, true); err != nil {
			return err
		}
	}
	return sdkReuseHistory(ctx, ns, queue, api, clients, db, nsID, pending, func(context.Context) error { return nil })
}
