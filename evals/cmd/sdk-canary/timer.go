package main

import (
	"context"
	"errors"
	"fmt"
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
	pending := workflow.NewTimer(long, time.Minute)
	if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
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
	w.RegisterWorkflow(TimerTimeout)
	w.RegisterActivity(SlowTimerActivity)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: id, TaskQueue: "sdk-canary", WorkflowExecutionTimeout: 2 * time.Minute,
	}, TimerTimeout)
	if err != nil {
		return err
	}
	var result string
	err = r.Get(ctx, &result)
	if _, e := collect(ctx, c, dir, id, r.GetRunID()); e != nil {
		return e
	}
	if err != nil || result != "StartToClose/fired/canceled" {
		return fmt.Errorf("timer result %q: %v", result, err)
	}
	return write(dir, "timer.json", map[string]string{"run": r.GetRunID(), "result": result})
}
