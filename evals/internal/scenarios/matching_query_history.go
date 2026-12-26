package scenarios

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

// MatchingQueryHistory serializes SDK queries so the overlay can label each
// public request and its downstream calls without recording workflow IDs.
func MatchingQueryHistory() Scenario {
	iteration := 0
	return Scenario{Name: "matching_query_history", Run: func(ctx context.Context, e *Env) error {
		iteration++
		dir := os.Getenv("MATCHING_TRACE_DIR")
		if dir == "" {
			return fmt.Errorf("matching_query_history requires matching_trace")
		}
		query := func(run client.WorkflowRun, key, want string) error {
			if err := os.WriteFile(dir+"/query-window", []byte(key), 0600); err != nil {
				return err
			}
			defer os.Remove(dir + "/query-window")
			state, err := e.queryState(ctx, run)
			result := state
			if err != nil {
				result = "error"
			} else if state != waiting && state != "starting" {
				result = "unexpected"
			}
			if writeErr := os.WriteFile(dir+"/sdk-"+key, []byte(result), 0600); writeErr != nil {
				return writeErr
			}
			if err != nil {
				return err
			}
			return equal("state", state, want)
		}
		// Keep restart_history's immediate start and 50 ms state polling cadence.
		natural, err := e.start(ctx, phasedWorkflow, phasedTimer)
		if err != nil {
			return err
		}
		attempt := 0
		if err := eventually(ctx, 30*time.Second, func() error {
			attempt++
			return query(natural, fmt.Sprintf("%d-natural-%d", iteration, attempt), waiting)
		}); err != nil {
			return err
		}
		// Hold the first poll until History has put the query on the first task.
		queue := "query-" + uuid.NewString()
		controlled, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: uuid.NewString(), TaskQueue: queue, WorkflowExecutionTimeout: 5 * time.Minute,
		}, phasedWorkflow, phasedTimer)
		if err != nil {
			return err
		}
		key := fmt.Sprintf("%d-buffered", iteration)
		done := make(chan error, 1)
		go func() { done <- query(controlled, key, "starting") }()
		waitBuffered := func(key string) error {
			return eventually(ctx, 15*time.Second, func() error {
				data, err := os.ReadFile(dir + "/queries.tsv")
				if err != nil || !strings.Contains(string(data), key+"\tbuffered\n") {
					return fmt.Errorf("waiting for History query buffer")
				}
				return nil
			})
		}
		if err := waitBuffered(key); err != nil {
			return err
		}
		gated := fmt.Sprintf("%d-gated", iteration)
		if err := os.WriteFile(dir+"/hold-next", []byte(gated), 0600); err != nil {
			return err
		}
		w := worker.New(e.Client, queue, worker.Options{})
		register(w)
		if err := w.Start(); err != nil {
			return err
		}
		defer w.Stop()
		if err := <-done; err != nil {
			return err
		}
		// Keep the next task pending until it can carry the waiting query.
		if err := eventually(ctx, 10*time.Second, func() error {
			_, err := os.Stat(dir + "/held-" + gated)
			return err
		}); err != nil {
			return err
		}
		go func() { done <- query(controlled, gated, waiting) }()
		if err := waitBuffered(gated); err != nil {
			return err
		}
		if err := os.WriteFile(dir+"/release-"+gated, []byte("release"), 0600); err != nil {
			return err
		}
		if err := os.Remove(dir + "/hold-next"); err != nil {
			return err
		}
		if err := <-done; err != nil {
			return err
		}
		if err := eventually(ctx, 30*time.Second, func() error {
			return e.wantEvents(ctx, controlled, enumspb.EVENT_TYPE_TIMER_STARTED, 1)
		}); err != nil {
			return err
		}
		if err := query(controlled, fmt.Sprintf("%d-direct", iteration), waiting); err != nil {
			return err
		}
		if err := e.Cluster.StopService("history"); err != nil {
			return err
		}
		if err := e.Cluster.StartService(ctx, "history"); err != nil {
			return err
		}
		for _, run := range []client.WorkflowRun{natural, controlled} {
			if err := eventually(ctx, 30*time.Second, func() error {
				return e.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), finishSignal, "signal")
			}); err != nil {
				return err
			}
			if err := e.wantPhasedResult(ctx, run); err != nil {
				return err
			}
		}
		return nil
	}}
}
