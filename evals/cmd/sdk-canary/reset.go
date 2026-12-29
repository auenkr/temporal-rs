package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enum "go.temporal.io/api/enums/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
)

// The first signal belongs to the shared prefix. Only the second needs reapplication.
func ResetSignals(ctx workflow.Context) (string, error) {
	state := "ready"
	if err := workflow.SetQueryHandler(ctx, "phase", func() (string, error) { return state, nil }); err != nil {
		return "", err
	}
	for _, name := range []string{"before", "after", "finish"} {
		var value string
		workflow.GetSignalChannel(ctx, name).Receive(ctx, &value)
		state += "/" + value
	}
	return state, nil
}

func resetSignals(ctx context.Context, c client.Client, ns, dir string) error {
	const id = "reset-signals"
	w := worker.New(c, "sdk-canary", worker.Options{})
	w.RegisterWorkflow(ResetSignals)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	base, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: id, TaskQueue: "sdk-canary", WorkflowExecutionTimeout: 3 * time.Minute,
	}, ResetSignals)
	if err != nil {
		return err
	}
	old := base.GetRunID()
	// Wait for committed tasks, not just an in-memory query response.
	settle := func(run, want string) (int64, error) {
		var point int64
		err := poll(ctx, func() error {
			answer, err := c.QueryWorkflow(ctx, id, run, "phase")
			if err != nil {
				return err
			}
			var phase string
			if err := answer.Get(&phase); err != nil || phase != want {
				return fmt.Errorf("phase %q want %q: %v", phase, want, err)
			}
			h, err := collect(ctx, c, dir, id, run)
			if err != nil {
				return err
			}
			last := h.Events[len(h.Events)-1]
			if last.GetWorkflowTaskCompletedEventAttributes() == nil {
				return fmt.Errorf("unsettled %s", last.EventType)
			}
			point = last.EventId
			return nil
		})
		fmt.Printf("reset run=%s phase=%s task=%d err=%v\n", run, want, point, err)
		return point, err
	}
	if _, err := settle(old, "ready"); err != nil {
		return err
	}
	if err := c.SignalWorkflow(ctx, id, old, "before", "A"); err != nil {
		return err
	}
	point, err := settle(old, "ready/A")
	if err != nil {
		return err
	}
	if err := c.SignalWorkflow(ctx, id, old, "after", "B"); err != nil {
		return err
	}
	if _, err := settle(old, "ready/A/B"); err != nil {
		return err
	}
	if os.Getenv("CANARY_RESET_HANDOFF") == "true" {
		live := filepath.Join(dir, "live")
		if err := poll(ctx, func() error {
			page, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: ns, PageSize: 10})
			if err != nil {
				return err
			}
			if len(page.Executions) != 1 || page.Executions[0].Execution.GetRunId() != old ||
				page.Executions[0].Status != enum.WORKFLOW_EXECUTION_STATUS_RUNNING {
				return fmt.Errorf("missing running reset base")
			}
			return nil
		}); err != nil {
			return err
		}
		if err := os.Rename(filepath.Join(dir, old+".json"), filepath.Join(live, "committed.json")); err != nil {
			return err
		}
		if err := write(live, "pending", []string{id, old}); err != nil {
			return err
		}
		if err := os.Rename(filepath.Join(live, "pending"), filepath.Join(live, id+".ready")); err != nil {
			return err
		}
		if err := poll(ctx, func() error {
			_, err := os.Stat(filepath.Join(live, id+".resume"))
			return err
		}); err != nil {
			return err
		}
		if _, err := settle(old, "ready/A/B"); err != nil {
			return err
		}
		if err := os.Rename(filepath.Join(dir, old+".json"), filepath.Join(live, "recovered.json")); err != nil {
			return err
		}
	}
	req := &api.ResetWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: &common.WorkflowExecution{WorkflowId: id, RunId: old},
		RequestId: uuid.NewString(), Reason: "canary signal boundary", WorkflowTaskFinishEventId: point,
	}
	raw, err := protojson.Marshal(req)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "request.json"), raw, 0600); err != nil {
		return err
	}
	resp, err := c.WorkflowService().ResetWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	next := resp.GetRunId()
	if uuid.Validate(next) != nil || next == old {
		return fmt.Errorf("invalid reset run %q", next)
	}
	if err := write(dir, "runs.json", map[string]string{"base": old, "reset": next}); err != nil {
		return err
	}
	if _, err := collect(ctx, c, dir, id, old); err != nil {
		return err
	}
	if _, err := settle(next, "ready/A/B"); err != nil {
		_, _ = collect(ctx, c, dir, id, next)
		return err
	}
	// Address current by workflow ID only, then read the exact returned run.
	if err := c.SignalWorkflow(ctx, id, "", "finish", "C"); err != nil {
		return err
	}
	var result string
	if err := c.GetWorkflow(ctx, id, next).Get(ctx, &result); err != nil {
		return err
	}
	if result != "ready/A/B/C" {
		return fmt.Errorf("wrong reset result %q", result)
	}
	if err := write(dir, "result.json", result); err != nil {
		return err
	}
	if _, err := collect(ctx, c, dir, id, next); err != nil {
		return err
	}
	return poll(ctx, func() error {
		page, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: ns, PageSize: 10})
		if err != nil {
			return err
		}
		if len(page.Executions) != 2 || len(page.NextPageToken) != 0 {
			return fmt.Errorf("visibility count %d", len(page.Executions))
		}
		for _, row := range page.Executions {
			if row.Status == enum.WORKFLOW_EXECUTION_STATUS_RUNNING {
				return fmt.Errorf("open visibility")
			}
		}
		data, err := protojson.Marshal(page)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dir, "visibility.json"), data, 0600)
	})
}
