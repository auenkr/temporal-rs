package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

const sdkUpdatePath = "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkflowExecution"
const sdkMultiPath = "/temporal.api.workflowservice.v1.WorkflowService/ExecuteMultiOperation"
const sdkPollPath = "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowExecutionUpdate"

func (f *sdkLoss) acceptedRun(u *wf.UpdateWorkflowExecutionResponse) string {
	if u.GetStage() != enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED || u.GetOutcome() != nil || u.GetUpdateRef().GetUpdateId() != f.id {
		f.err = fmt.Errorf("expected durable acceptance %v", u)
	}
	return u.GetUpdateRef().GetWorkflowExecution().GetRunId()
}

type sdkPending struct {
	run      *common.WorkflowExecution
	ref      client.GetWorkflowUpdateHandleOptions
	side     int
	mode     string
	multi    bool
	accepted int64
	check    checkInterruption
}

func (p *sdkPending) history(ctx context.Context, api wf.WorkflowServiceClient, ns string, closed bool) error {
	return p.historyResult(ctx, api, ns, closed, 1)
}

func (p *sdkPending) historyResult(ctx context.Context, api wf.WorkflowServiceClient, ns string, closed bool, want int) error {
	h, err := fullLocalHistory(ctx, api, ns, p.run)
	if err != nil {
		return err
	}
	var starts, accepts, completions, finishes int
	for _, event := range h.Events {
		if event.GetWorkflowExecutionStartedEventAttributes() != nil {
			starts++
		}
		if a := event.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil {
			accepts++
			if a.ProtocolInstanceId != p.ref.UpdateID || a.GetAcceptedRequest().GetMeta().GetUpdateId() != p.ref.UpdateID || p.accepted != 0 && event.EventId != p.accepted {
				return fmt.Errorf("unexpected acceptance %v", event)
			}
			p.accepted = event.EventId
		}
		if c := event.GetWorkflowExecutionUpdateCompletedEventAttributes(); c != nil {
			completions++
			var count int
			if c.AcceptedEventId != p.accepted || c.GetMeta().GetUpdateId() != p.ref.UpdateID || converter.GetDefaultDataConverter().FromPayloads(c.GetOutcome().GetSuccess(), &count) != nil || count != want {
				return fmt.Errorf("unexpected completion %v", event)
			}
		}
		if event.GetWorkflowExecutionCompletedEventAttributes() != nil {
			finishes++
		}
	}
	expected := 0
	if closed {
		expected = 1
	}
	if starts != 1 || accepts != 1 || completions != expected || finishes != expected {
		return fmt.Errorf("unexpected update history starts=%d accepts=%d completions=%d finishes=%d", starts, accepts, completions, finishes)
	}
	if err := mixedSignalReadback(ctx, api, ns, p.run, len(h.Events)); err != nil {
		return err
	}
	return p.check(p.run.RunId, len(h.Events), closed)
}

func (b *memberBalancer) observeUpdate(ctx context.Context, p *sdkPending, path string, invoke func(context.Context) error) (*sdkLoss, string, error) {
	call, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	f := &sdkLoss{path: path, mode: p.mode}
	b.next.Store(uint64(p.side))
	b.sdk.Store(f)
	err := invoke(call)
	b.sdk.Store(nil)
	f.mu.Lock()
	defer f.mu.Unlock()
	fmt.Printf("SDK update path=%s mode=%s routes=%v id=%s run=%s result=%T err=%v\n", path, p.mode, f.sides, f.id, f.run, err, err)
	if f.err != nil || f.id != p.ref.UpdateID || f.run == "" || len(f.sides) == 0 || f.sides[0] != p.side {
		return nil, "", fmt.Errorf("unexpected update observation: %v", f.err)
	}
	if p.mode == "lost" && (err != nil || len(f.sides) != 2 || f.sides[1] == p.side) {
		return nil, "", fmt.Errorf("lost reply retry routes %v: %v", f.sides, err)
	}
	if p.mode == "trailers" {
		want := "*serviceerror.Internal"
		if path == sdkPollPath {
			want = "*internal.WorkflowUpdateServiceTimeoutOrCanceledError"
		}
		if len(f.sides) != 1 || fmt.Sprintf("%T", err) != want || !strings.Contains(err.Error(), "without sending trailers") {
			return nil, "", fmt.Errorf("missing trailers routes %v expected %s got %T: %v", f.sides, want, err, err)
		}
	}
	return f, fmt.Sprintf("%T", err), nil
}

func sdkUpdateHandoff(ctx context.Context, ns string, api wf.WorkflowServiceClient, restart func(func(int) error) error) error {
	b, cleanup, err := newMemberBalancer(ns)
	if err != nil {
		return err
	}
	defer cleanup()
	sdk, err := client.DialContext(ctx, client.Options{HostPort: b.addr, Namespace: ns})
	if err != nil {
		return err
	}
	defer sdk.Close()
	direct, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	if err != nil {
		return err
	}
	defer direct.Close()
	queue := "sdk-held-" + uuid.NewString()
	w := worker.New(direct, queue, worker.Options{DisableRegistrationAliasing: true})
	w.RegisterWorkflowWithOptions(heldCounter, workflow.RegisterOptions{Name: "HeldCounter"})
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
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
	var pending []*sdkPending
	for _, mode := range []string{"lost", "trailers"} {
		for _, multi := range []bool{false, true} {
			var baseline string
			for side := range 2 {
				start := smokeStartRequest(ns)
				p := &sdkPending{mode: mode, side: side, multi: multi, ref: client.GetWorkflowUpdateHandleOptions{WorkflowID: start.WorkflowId, UpdateID: uuid.NewString()}}
				opts := client.StartWorkflowOptions{ID: start.WorkflowId, TaskQueue: queue, WorkflowIDConflictPolicy: enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL, WorkflowExecutionTimeout: 5 * time.Minute}
				update := client.UpdateWorkflowOptions{UpdateID: p.ref.UpdateID, UpdateName: "increment", WaitForStage: client.WorkflowUpdateStageAccepted}
				path := sdkMultiPath
				if !multi {
					path = sdkUpdatePath
					key, run, _, err := b.sdkCall(ctx, side, sdkStartPath, "lost", func(call context.Context) (string, error) {
						h, err := sdk.ExecuteWorkflow(call, opts, "HeldCounter")
						if err != nil {
							return "", err
						}
						return h.GetRunID(), nil
					})
					if err != nil {
						return err
					}
					start.RequestId, update.WorkflowID, update.RunID = key, start.WorkflowId, run
				}
				var handle client.WorkflowUpdateHandle
				f, result, err := b.observeUpdate(ctx, p, path, func(call context.Context) error {
					var err error
					if multi {
						op := sdk.NewWithStartWorkflowOperation(opts, "HeldCounter")
						handle, err = sdk.UpdateWithStartWorkflow(call, client.UpdateWithStartWorkflowOptions{StartWorkflowOperation: op, UpdateOptions: update})
					} else {
						handle, err = sdk.UpdateWorkflow(call, update)
					}
					return err
				})
				if err != nil {
					return err
				}
				if side == 0 {
					baseline = result
				} else if result != baseline {
					return fmt.Errorf("acceptance %s vs %s", result, baseline)
				}
				if result == "<nil>" && (handle == nil || handle.UpdateID() != p.ref.UpdateID || handle.RunID() != f.run) {
					return fmt.Errorf("unexpected SDK handle %v", handle)
				}
				if multi {
					start.RequestId = f.createID
				}
				p.run = &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: f.run}
				p.check = interruptionRows(ctx, db, nsID, start)
				if err := p.history(ctx, api, ns, false); err != nil {
					return err
				}
				pending = append(pending, p)
			}
		}
	}
	if err := restart(nil); err != nil {
		return err
	}
	var baseline string
	for _, p := range pending {
		if err := p.history(ctx, api, ns, false); err != nil {
			return err
		}
		// Resolve the current run by public workflow and update IDs only.
		if err := sdk.SignalWorkflow(ctx, p.ref.WorkflowID, "", "release", true); err != nil {
			return err
		}
		var count int
		f, result, err := b.observeUpdate(ctx, p, sdkPollPath, func(call context.Context) error {
			return sdk.GetWorkflowUpdateHandle(p.ref).Get(call, &count)
		})
		if err != nil || f.run != p.run.RunId || result == "<nil>" && count != 1 {
			return fmt.Errorf("completion count=%d: %v", count, err)
		}
		if p.side == 0 {
			baseline = result
		} else if result != baseline {
			return fmt.Errorf("completion %s vs %s", result, baseline)
		}
		count = 0
		if err := sdk.GetWorkflowUpdateHandle(p.ref).Get(ctx, &count); err != nil || count != 1 {
			return fmt.Errorf("reconcile count=%d: %v", count, err)
		}
		if err := sdk.SignalWorkflow(ctx, p.ref.WorkflowID, "", "finish", true); err != nil {
			return err
		}
		count = 0
		if err := sdk.GetWorkflow(ctx, p.ref.WorkflowID, "").Get(ctx, &count); err != nil || count != 1 {
			return fmt.Errorf("workflow count=%d: %v", count, err)
		}
		if err := p.history(ctx, api, ns, true); err != nil {
			return err
		}
	}
	if err := restart(nil); err != nil {
		return err
	}
	for _, p := range pending {
		var count int
		if err := sdk.GetWorkflowUpdateHandle(p.ref).Get(ctx, &count); err != nil || count != 1 {
			return fmt.Errorf("closed reconciliation %d: %v", count, err)
		}
		if err := p.history(ctx, api, ns, true); err != nil {
			return err
		}
		fmt.Printf("SDK update verified multi=%t side=%d mode=%s accepted=%d effects=%d\n", p.multi, p.side, p.mode, p.accepted, count)
	}
	return nil
}
