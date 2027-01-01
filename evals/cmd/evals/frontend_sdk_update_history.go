package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	updatepb "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func (p *sdkPending) submitHeld(ctx context.Context, c client.Client, queue string) (client.WorkflowUpdateHandle, error) {
	u := client.UpdateWorkflowOptions{UpdateID: p.ref.UpdateID, UpdateName: "increment", WaitForStage: client.WorkflowUpdateStageAccepted}
	if p.multi {
		opts := client.StartWorkflowOptions{ID: p.ref.WorkflowID, TaskQueue: queue, WorkflowIDConflictPolicy: enums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING}
		return c.UpdateWithStartWorkflow(ctx, client.UpdateWithStartWorkflowOptions{StartWorkflowOperation: c.NewWithStartWorkflowOperation(opts, "HeldCounter"), UpdateOptions: u})
	}
	u.WorkflowID, u.RunID = p.ref.WorkflowID, p.ref.RunID
	return c.UpdateWorkflow(ctx, u)
}

// No worker polls this queue until the first History process has exited.
func (p *sdkPending) admit(ctx context.Context, ns, queue string, writer, reader client.Client) error {
	if !p.multi {
		h, err := writer.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: p.ref.WorkflowID, TaskQueue: queue}, "HeldCounter")
		if err != nil {
			return err
		}
		p.ref.RunID = h.GetRunID()
	}
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := p.submitHeld(call, writer, queue)
		done <- err
	}()
	req := &wf.PollWorkflowExecutionUpdateRequest{Namespace: ns, UpdateRef: &updatepb.UpdateRef{WorkflowExecution: &common.WorkflowExecution{WorkflowId: p.ref.WorkflowID}, UpdateId: p.ref.UpdateID}}
	err := awaitRestoreFor(ctx, 20*time.Second, "SDK update admitted", func(attempt context.Context) error {
		r, err := reader.WorkflowService().PollWorkflowExecutionUpdate(attempt, req)
		if err != nil || r.GetStage() != enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED || r.GetOutcome() != nil || r.GetUpdateRef().GetUpdateId() != p.ref.UpdateID {
			return fmt.Errorf("admission %v: %v", r, err)
		}
		p.run = r.UpdateRef.WorkflowExecution
		return nil
	})
	if err != nil {
		return err
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			return fmt.Errorf("accepted without worker")
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	if p.run.GetWorkflowId() != p.ref.WorkflowID || p.run.GetRunId() == "" || !p.multi && p.run.RunId != p.ref.RunID {
		return fmt.Errorf("unexpected admitted run %v", p.run)
	}
	p.ref.RunID = p.run.RunId
	h, err := fullLocalHistory(ctx, reader.WorkflowService(), ns, p.run)
	if err != nil || len(h.GetEvents()) != 2 {
		return fmt.Errorf("unexpected pre-worker history %v: %v", h, err)
	}
	return nil
}

func sdkUpdateHistory(ctx context.Context, ns string, api wf.WorkflowServiceClient, replace func(context.Context) error) error {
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
	queue := "sdk-history-" + uuid.NewString()
	var pending []*sdkPending
	for _, multi := range []bool{false, true} {
		for side := range 2 {
			start := smokeStartRequest(ns)
			p := &sdkPending{side: side, mode: "lost", multi: multi, ref: client.GetWorkflowUpdateHandleOptions{WorkflowID: start.WorkflowId, UpdateID: uuid.NewString()}}
			if err := p.admit(ctx, ns, queue, clients[1-side], clients[side]); err != nil {
				return err
			}
			q := memberSQL("SELECT create_request_id FROM current_executions WHERE namespace_id=? AND workflow_id=?")
			if err := db.QueryRowContext(ctx, q, nsID[:], start.WorkflowId).Scan(&start.RequestId); err != nil || start.RequestId == "" {
				return fmt.Errorf("original create ID: %v", err)
			}
			p.check = interruptionRows(ctx, db, nsID, start)
			pending = append(pending, p)
		}
	}
	if err := replace(ctx); err != nil {
		return err
	}
	for _, p := range pending {
		r, err := clients[p.side].WorkflowService().PollWorkflowExecutionUpdate(ctx, &wf.PollWorkflowExecutionUpdateRequest{Namespace: ns, UpdateRef: &updatepb.UpdateRef{WorkflowExecution: p.run, UpdateId: p.ref.UpdateID}})
		fmt.Printf("SDK update after admission swap multi=%t side=%d stage=%v error=%T\n", p.multi, p.side, r.GetStage(), err)
		var missing *serviceerror.NotFound
		if !errors.As(err, &missing) || !strings.Contains(err.Error(), p.ref.UpdateID) {
			return fmt.Errorf("unexpected retained admission %v: %v", r, err)
		}
		if err := p.check(p.ref.RunID, 2, false); err != nil {
			return err
		}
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
		f, _, err := b.observeUpdate(ctx, p, path, func(call context.Context) error {
			h, err := p.submitHeld(call, sdk, queue)
			if err == nil && (h.RunID() != p.ref.RunID || h.UpdateID() != p.ref.UpdateID) {
				return fmt.Errorf("wrong SDK acceptance %v", h)
			}
			return err
		})
		if err != nil || f.run != p.ref.RunID {
			return fmt.Errorf("resubmission %v: %v", p.ref, err)
		}
		if err := p.history(ctx, api, ns, false); err != nil {
			return err
		}
	}
	if err := replace(ctx); err != nil {
		return err
	}
	for _, p := range pending {
		if err := p.history(ctx, api, ns, false); err != nil {
			return err
		}
		if err := clients[1-p.side].SignalWorkflow(ctx, p.ref.WorkflowID, p.ref.RunID, "release", true); err != nil {
			return err
		}
		var count int
		f, _, err := b.observeUpdate(ctx, p, sdkPollPath, func(call context.Context) error {
			return sdk.GetWorkflowUpdateHandle(p.ref).Get(call, &count)
		})
		if err != nil || f.run != p.ref.RunID || count != 1 {
			return fmt.Errorf("after acceptance swap count=%d: %v", count, err)
		}
		if err := p.finishSDK(ctx, clients[p.side], 1); err != nil {
			return err
		}
		if err := p.history(ctx, api, ns, true); err != nil {
			return err
		}
	}
	return sdkReuseHistory(ctx, ns, queue, api, clients, db, nsID, pending, replace)
}

func sdkReuseHistory(ctx context.Context, ns, queue string, api wf.WorkflowServiceClient, clients []client.Client, db *sql.DB, nsID uuid.UUID, pending []*sdkPending, replace func(context.Context) error) error {
	var successors []*sdkPending
	for _, p := range pending {
		next, err := p.reuseSDK(ctx, ns, queue, clients[p.side], clients[1-p.side])
		if err != nil {
			return err
		}
		next.check = func(id string, events int, closed bool) error {
			q := memberSQL("SELECT COUNT(*), SUM(CASE WHEN e.run_id=? OR (e.run_id=c.run_id AND e.next_event_id=?) THEN 1 ELSE 0 END) FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id) WHERE e.namespace_id=? AND e.workflow_id=? AND c.run_id=?")
			old, current := uuid.MustParse(p.ref.RunID), uuid.MustParse(id)
			var n, matched int
			if err := db.QueryRowContext(ctx, q, old[:], events+1, nsID[:], p.ref.WorkflowID, current[:]).Scan(&n, &matched); err != nil || n != 2 || matched != 2 {
				return fmt.Errorf("reuse rows=%d matched=%d: %v", n, matched, err)
			}
			return nil
		}
		successors = append(successors, next)
	}
	if err := replace(ctx); err != nil {
		return err
	}
	for i, p := range pending {
		next := successors[i]
		if err := next.historyResult(ctx, api, ns, true, 7); err != nil {
			return err
		}
		current := next.ref
		current.RunID = ""
		for _, c := range clients[:2] {
			for _, ref := range []client.GetWorkflowUpdateHandleOptions{p.ref, next.ref, current} {
				want := 7
				if ref.RunID == p.ref.RunID {
					want = 1
				}
				var n int
				if err := c.GetWorkflowUpdateHandle(ref).Get(ctx, &n); err != nil || n != want {
					return fmt.Errorf("replay %v got %d want %d: %v", ref, n, want, err)
				}
			}
		}
		fmt.Printf("SDK update History verified multi=%t side=%d old=%s new=%s results=1,7,7\n", p.multi, p.side, p.ref.RunID, next.ref.RunID)
	}
	return nil
}

func (p *sdkPending) finishSDK(ctx context.Context, c client.Client, want int) error {
	if err := c.SignalWorkflow(ctx, p.ref.WorkflowID, p.ref.RunID, "finish", true); err != nil {
		return err
	}
	var got int
	if err := c.GetWorkflow(ctx, p.ref.WorkflowID, p.ref.RunID).Get(ctx, &got); err != nil || got != want {
		return fmt.Errorf("workflow result %d want %d: %v", got, want, err)
	}
	return nil
}

func (p *sdkPending) reuseSDK(ctx context.Context, ns, queue string, first, second client.Client) (*sdkPending, error) {
	opts := client.StartWorkflowOptions{ID: p.ref.WorkflowID, TaskQueue: queue, WorkflowIDReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, WorkflowIDConflictPolicy: enums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING}
	u := client.UpdateWorkflowOptions{UpdateID: p.ref.UpdateID, UpdateName: "add", Args: []interface{}{-1}, WaitForStage: client.WorkflowUpdateStageCompleted}
	// History checks completed IDs on the current run before applying reuse policy.
	submit := func() (client.WorkflowUpdateHandle, error) {
		return first.UpdateWithStartWorkflow(ctx, client.UpdateWithStartWorkflowOptions{StartWorkflowOperation: first.NewWithStartWorkflowOperation(opts, "ValidationCounter"), UpdateOptions: u})
	}
	if p.multi {
		old, err := submit()
		if err != nil || old.RunID() != p.ref.RunID || old.UpdateID() != p.ref.UpdateID {
			return nil, fmt.Errorf("closed multi replay %v: %v", p.ref, err)
		}
		var result int
		if err := old.Get(ctx, &result); err != nil || result != 1 {
			return nil, fmt.Errorf("closed multi result %d: %v", result, err)
		}
	}
	run, err := first.ExecuteWorkflow(ctx, opts, "ValidationCounter")
	if err != nil || run.GetRunID() == p.ref.RunID {
		return nil, fmt.Errorf("expected successor for %v: %v", p.ref, err)
	}
	var h client.WorkflowUpdateHandle
	if p.multi {
		h, err = submit()
	} else {
		u.WorkflowID, u.RunID = p.ref.WorkflowID, run.GetRunID()
		h, err = first.UpdateWorkflow(ctx, u)
	}
	if err != nil || h.RunID() == "" || h.RunID() != run.GetRunID() || h.UpdateID() != p.ref.UpdateID {
		return nil, fmt.Errorf("reuse handle %v: %v", h, err)
	}
	var n int
	if err := h.Get(ctx, &n); err == nil || !strings.Contains(err.Error(), invalidAmount) {
		return nil, fmt.Errorf("validator returned %d: %v", n, err)
	}
	next := &sdkPending{ref: p.ref, run: &common.WorkflowExecution{WorkflowId: p.ref.WorkflowID, RunId: h.RunID()}}
	next.ref.RunID = h.RunID()
	history, err := fullLocalHistory(ctx, second.WorkflowService(), ns, next.run)
	if err != nil {
		return nil, err
	}
	for _, event := range history.Events {
		if event.GetWorkflowExecutionUpdateAcceptedEventAttributes() != nil || event.GetWorkflowExecutionUpdateCompletedEventAttributes() != nil {
			return nil, fmt.Errorf("persisted rejected update %v", event)
		}
	}
	u.WorkflowID, u.RunID, u.Args = next.ref.WorkflowID, next.ref.RunID, []interface{}{7}
	h, err = second.UpdateWorkflow(ctx, u)
	if err != nil || h.RunID() != next.ref.RunID || h.UpdateID() != next.ref.UpdateID {
		return nil, fmt.Errorf("corrected handle %v: %v", h, err)
	}
	if err := h.Get(ctx, &n); err != nil || n != 7 {
		return nil, fmt.Errorf("corrected result %d: %v", n, err)
	}
	return next, next.finishSDK(ctx, first, 7)
}
