package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	enum "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func SlowTimerActivity(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(30 * time.Second):
		return nil
	}
}

func TimerTimeout(ctx workflow.Context) (string, error) {
	return timerSequence(ctx, 2*time.Second, time.Minute)
}

func TimerHandoff(ctx workflow.Context) (string, error) {
	return timerSequence(ctx, time.Minute, 3*time.Minute)
}

func timerSequence(ctx workflow.Context, shortDelay, longDelay time.Duration) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 2 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	err := workflow.ExecuteActivity(ctx, SlowTimerActivity).Get(ctx, nil)
	var activityErr *temporal.ActivityError
	var timeout *temporal.TimeoutError
	if !errors.As(err, &activityErr) || !errors.As(err, &timeout) || timeout.TimeoutType() != enum.TIMEOUT_TYPE_START_TO_CLOSE {
		return "", fmt.Errorf("expected terminal StartToClose, got %v", err)
	}
	long, cancel := workflow.WithCancel(ctx)
	pending := workflow.NewTimer(long, longDelay)
	if err := workflow.Sleep(ctx, shortDelay); err != nil {
		return "", err
	}
	cancel()
	if !temporal.IsCanceledError(pending.Get(ctx, nil)) {
		return "", fmt.Errorf("long timer escaped cancellation")
	}
	return "StartToClose/fired/canceled", nil
}

func timerProbe(ctx context.Context, c client.Client, dir string) error {
	const id = "timer-timeout"
	w := worker.New(c, "sdk-canary", worker.Options{})
	probe := TimerTimeout
	live := os.Getenv("CANARY_TIMER_HANDOFF") == "true"
	if live {
		probe = TimerHandoff
	}
	w.RegisterWorkflow(probe)
	w.RegisterActivity(SlowTimerActivity)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: id, TaskQueue: "sdk-canary", WorkflowExecutionTimeout: 2 * time.Minute,
	}, probe)
	if err != nil {
		return err
	}
	if live {
		if err := awaitTimerSwap(ctx, c, dir, id, r.GetRunID()); err != nil {
			return err
		}
	}
	var result string
	err = r.Get(ctx, &result)
	h, e := collect(ctx, c, dir, id, r.GetRunID())
	if e != nil {
		return e
	}
	if err != nil || result != "StartToClose/fired/canceled" {
		return fmt.Errorf("timer result %q: %v", result, err)
	}
	if os.Getenv("CANARY_TIMER_EXPIRY") == "true" {
		raw, err := os.ReadFile(filepath.Join(dir, "live", "outage.json"))
		if err != nil {
			return err
		}
		var proof struct{ Checked int64 }
		if json.Unmarshal(raw, &proof) != nil || proof.Checked <= 0 || (len(h.Events) != 18 && len(h.Events) != 20) ||
			h.Events[12].GetTimerFiredEventAttributes() == nil || h.Events[12].EventTime.AsTime().UnixNano() <= proof.Checked {
			return fmt.Errorf("missing post-outage timer fire")
		}
		replayer := worker.NewWorkflowReplayer()
		replayer.RegisterWorkflow(TimerHandoff)
		if err := replayer.ReplayWorkflowHistory(nil, h); err != nil {
			return err
		}
		fmt.Printf("timer replay passed run=%s fired=%d\n", r.GetRunID(), h.Events[12].EventTime.AsTime().UnixNano())
		if err := write(dir, "replay.json", []string{r.GetRunID(), result}); err != nil {
			return err
		}
	}
	return write(dir, "timer.json", map[string]string{"run": r.GetRunID(), "result": result})
}

func awaitTimerSwap(ctx context.Context, c client.Client, dir, id, run string) error {
	live := filepath.Join(dir, "live")
	open := filepath.Join(live, id+"-before-open")
	if err := os.Mkdir(open, 0700); err != nil {
		return err
	}
	if err := poll(ctx, func() error {
		h, err := collect(ctx, c, open, id, run)
		if err != nil {
			return err
		}
		if len(h.Events) != 12 || h.Events[6].GetActivityTaskTimedOutEventAttributes() == nil ||
			h.Events[10].GetTimerStartedEventAttributes() == nil || h.Events[11].GetTimerStartedEventAttributes() == nil {
			return fmt.Errorf("waiting for both timers, events=%d", len(h.Events))
		}
		return nil
	}); err != nil {
		return err
	}
	if err := write(live, "pending", []string{id, run}); err != nil {
		return err
	}
	if err := os.Rename(filepath.Join(live, "pending"), filepath.Join(live, id+".ready")); err != nil {
		return err
	}
	if os.Getenv("CANARY_TIMER_EXPIRY") == "true" {
		// The normal 40-second poll ends before the one-minute timer.
		for {
			if _, err := os.Stat(filepath.Join(live, id+".resume")); !os.IsNotExist(err) {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(250 * time.Millisecond):
			}
		}
	}
	return poll(ctx, func() error {
		_, err := os.Stat(filepath.Join(live, id+".resume"))
		return err
	})
}
