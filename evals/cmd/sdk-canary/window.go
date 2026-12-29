package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	history "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
)

const (
	windowWidth = 25
	windowTotal = 250
)

// Hold the initial callbacks until all 25 have entered. Pace completions
// so a single workflow builds enough history to require pagination.
type windowGate struct {
	mu     sync.Mutex
	seen   [windowTotal]bool
	count  int
	ready  chan struct{}
	permit <-chan time.Time
	resume chan struct{}
	bad    bool
	runs   [windowWidth]string
	refill chan struct{}
}

func (g *windowGate) WindowEcho(ctx context.Context, index int) (int, error) {
	info := activity.GetInfo(ctx)
	if os.Getenv("CANARY_WINDOW_CRASH") == "true" {
		dispatchRecord(map[string]any{"kind": "callback", "run": info.WorkflowExecution.RunID, "id": info.ActivityID,
			"index": index, "attempt": info.Attempt, "token": fingerprint(info.TaskToken)})
	}
	g.mu.Lock()
	if index < 0 || index >= windowTotal || g.seen[index] || info.Attempt != 1 ||
		info.ActivityID != fmt.Sprintf("echo-%03d", index) {
		g.bad = true
		g.mu.Unlock()
		return 0, fmt.Errorf("invalid or repeated activity %d", index)
	}
	g.seen[index] = true
	if g.refill != nil && index == windowWidth {
		g.runs[0] = info.WorkflowExecution.RunID
		close(g.refill)
	} else if index < windowWidth {
		g.runs[index] = info.WorkflowExecution.RunID
	}
	g.count++
	if g.count == windowWidth {
		close(g.ready)
	}
	g.mu.Unlock()
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-g.ready:
	}
	if g.resume != nil && (g.refill == nil || index != 0) {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-g.resume:
		}
	}
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-g.permit:
		return index + 1, nil
	}
}

func ActivityWindow(ctx workflow.Context) ([]int, error) {
	selector := workflow.NewSelector(ctx)
	results := make([]int, windowTotal)
	var failure error
	schedule := func(index int) {
		opts := workflow.ActivityOptions{
			ActivityID:          fmt.Sprintf("echo-%03d", index),
			StartToCloseTimeout: time.Minute,
			RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
		}
		f := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), "WindowEcho", index)
		selector.AddFuture(f, func(done workflow.Future) {
			if err := done.Get(ctx, &results[index]); err != nil {
				failure = err
			} else if results[index] != index+1 {
				failure = fmt.Errorf("wrong result at %d", index)
			}
		})
	}
	for i := 0; i < windowWidth; i++ {
		schedule(i)
	}
	for completed := 0; completed < windowTotal; completed++ {
		selector.Select(ctx)
		if failure != nil {
			return nil, failure
		}
		if next := completed + windowWidth; next < windowTotal {
			schedule(next)
		}
	}
	return results, nil
}

func windowCanary(ctx context.Context, c client.Client, dir string) error {
	const id = "activity-window"
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	gate := &windowGate{ready: make(chan struct{}), permit: ticker.C}
	if os.Getenv("CANARY_WINDOW_HISTORY") == "true" {
		gate.resume = make(chan struct{})
		if os.Getenv("CANARY_WINDOW_LOSS") == "true" {
			gate.refill = make(chan struct{})
		}
	}
	w := worker.New(c, "sdk-canary", worker.Options{DisableEagerActivities: true})
	w.RegisterActivity(gate)
	w.RegisterWorkflow(ActivityWindow)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: id, TaskQueue: "sdk-canary", WorkflowExecutionTimeout: 3 * time.Minute,
	}, ActivityWindow)
	if err != nil {
		return err
	}
	if gate.resume != nil {
		if err := gate.swap(ctx, c, dir, id, r.GetRunID()); err != nil {
			return err
		}
	}
	var results []int
	err = r.Get(ctx, &results)
	h, e := collect(ctx, c, dir, id, r.GetRunID())
	if e != nil {
		return e
	}
	if err != nil || len(results) != windowTotal {
		return fmt.Errorf("window results=%d: %v", len(results), err)
	}
	gate.mu.Lock()
	valid := !gate.bad && gate.count == windowTotal
	gate.mu.Unlock()
	if !valid {
		return fmt.Errorf("missing or duplicate activity callbacks")
	}
	for i, value := range results {
		if value != i+1 {
			return fmt.Errorf("mismatched callback %d", i)
		}
	}
	if err := historyPages(ctx, c, dir, id, r.GetRunID()); err != nil {
		return err
	}
	replay := worker.NewWorkflowReplayer()
	replay.RegisterWorkflow(ActivityWindow)
	if err := replay.ReplayWorkflowHistory(nil, h); err != nil {
		return err
	}
	fmt.Printf("window run=%s width=25 results=250 events=%d replay passed\n", r.GetRunID(), len(h.Events))
	if err := write(dir, "window.json", map[string]string{"run": r.GetRunID()}); err != nil {
		return err
	}
	return write(dir, "outcomes.json", results)
}

func (g *windowGate) swap(ctx context.Context, c client.Client, dir, id, run string) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(40 * time.Second):
		return fmt.Errorf("initial window did not fill")
	case <-g.ready:
	}
	live := filepath.Join(dir, "live")
	length := 4 + windowWidth
	if g.refill != nil {
		length += 6
		select {
		case <-g.refill:
		case <-time.After(20 * time.Second):
			return fmt.Errorf("first slot was not replenished")
		case <-ctx.Done():
			return ctx.Err()
		}
		if err := poll(ctx, func() error {
			_, err := os.Stat(filepath.Join(live, "ack.json"))
			return err
		}); err != nil {
			return err
		}
	}
	callbacks := map[string]string{}
	for i, rid := range g.runs {
		if rid != run {
			return fmt.Errorf("wrong callback run at %d", i)
		}
		if i == 0 && g.refill != nil {
			i = windowWidth
		}
		callbacks[fmt.Sprintf("echo-%03d", i)] = rid
	}
	if err := write(live, "callbacks.json", callbacks); err != nil {
		return err
	}
	var prefix *history.History
	for _, stage := range []string{"before", "after"} {
		open := filepath.Join(live, id+"-"+stage+"-open")
		if err := os.Mkdir(open, 0700); err != nil {
			return err
		}
		if err := poll(ctx, func() error {
			h, err := collect(ctx, c, open, id, run)
			if err != nil {
				return err
			}
			if len(h.Events) != length {
				return fmt.Errorf("unexpected held history length %d", len(h.Events))
			}
			if prefix != nil && !proto.Equal(prefix, h) {
				return fmt.Errorf("held history changed")
			}
			prefix = h
			return nil
		}); err != nil {
			return err
		}
		if stage == "before" {
			if err := write(live, id+".pending", []string{id, run}); err != nil {
				return err
			}
			if err := os.Rename(filepath.Join(live, id+".pending"), filepath.Join(live, id+".ready")); err != nil {
				return err
			}
			if os.Getenv("CANARY_WINDOW_SUBMIT") == "true" {
				if err := poll(ctx, func() error {
					_, err := os.Stat(filepath.Join(live, "submit"))
					return err
				}); err != nil {
					return err
				}
				break
			}
			if err := poll(ctx, func() error {
				_, err := os.Stat(filepath.Join(live, id+".resume"))
				return err
			}); err != nil {
				return err
			}
		}
	}
	close(g.resume)
	return nil
}
