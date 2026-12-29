package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	enum "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

type progressProbe struct {
	client client.Client
	dir    string
}

func (p *progressProbe) RetryProgress(ctx context.Context, lane string) (string, error) {
	info := activity.GetInfo(ctx)
	n := info.Attempt
	var prior string
	if activity.HasHeartbeatDetails(ctx) {
		if err := activity.GetHeartbeatDetails(ctx, &prior); err != nil {
			return "", err
		}
	}
	next := fmt.Sprintf("%s/%d", lane, n)
	fmt.Printf("retry %s restored=%q\n", next, prior)
	if err := write(p.dir, fmt.Sprintf("%s-%d.json", lane, n), []string{info.WorkflowExecution.RunID, info.ActivityID, prior, next}); err != nil {
		return "", err
	}
	if n < 1 || n > 3 || info.ActivityID != lane || (n == 1 && activity.HasHeartbeatDetails(ctx)) || (n > 1 && prior != fmt.Sprintf("%s/%d", lane, n-1)) {
		return "", temporal.NewNonRetryableApplicationError("wrong restored checkpoint", "Mismatch", nil)
	}
	if n == 3 && lane != "exhaust" {
		return prior, nil
	}
	// Await server acknowledgement before failing or leaving the task pending.
	if err := p.client.RecordActivityHeartbeat(ctx, info.TaskToken, next); err != nil {
		return "", temporal.NewNonRetryableApplicationError("heartbeat rejected", "Heartbeat", err)
	}
	if lane == "failure" {
		return "", temporal.NewApplicationError(next, "RetryProbe")
	}
	return "", activity.ErrResultPending
}

func ParallelRetries(ctx workflow.Context) ([]string, error) {
	var pending []workflow.Future
	for _, lane := range []string{"failure", "timeout", "exhaust"} {
		opts := workflow.ActivityOptions{
			ActivityID:          lane,
			StartToCloseTimeout: 30 * time.Second,
			HeartbeatTimeout:    3 * time.Second,
			RetryPolicy:         &temporal.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 1, MaximumAttempts: 3},
		}
		pending = append(pending, workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), "RetryProgress", lane))
	}
	results := make([]string, 3)
	for i, f := range pending {
		err := f.Get(ctx, &results[i])
		if i < 2 {
			if err != nil {
				return nil, err
			}
			continue
		}
		var ae *temporal.ActivityError
		var te *temporal.TimeoutError
		if !errors.As(err, &ae) || ae.RetryState() != enum.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || !errors.As(err, &te) || te.TimeoutType() != enum.TIMEOUT_TYPE_HEARTBEAT {
			return nil, fmt.Errorf("expected exhausted heartbeat timeout, got %v", err)
		}
		if err := te.LastHeartbeatDetails(&results[i]); err != nil {
			return nil, err
		}
	}
	return results, nil
}

func retryCanary(ctx context.Context, c client.Client, dir string) error {
	w := worker.New(c, "sdk-canary", worker.Options{DisableEagerActivities: true})
	w.RegisterActivity(&progressProbe{c, dir})
	w.RegisterWorkflow(ParallelRetries)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	const id = "parallel-retries"
	r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "sdk-canary", WorkflowExecutionTimeout: 90 * time.Second}, ParallelRetries)
	if err != nil {
		return err
	}
	if err := write(dir, "retry.json", map[string]string{"run": r.GetRunID()}); err != nil {
		return err
	}
	var out []string
	resultErr := r.Get(ctx, &out)
	h, err := collect(ctx, c, dir, id, r.GetRunID())
	if err != nil {
		return err
	}
	if err := historyPages(ctx, c, dir, id, r.GetRunID()); err != nil {
		return err
	}
	if resultErr != nil || len(out) != 3 || out[0] != "failure/2" || out[1] != "timeout/2" || out[2] != "exhaust/3" {
		return fmt.Errorf("unexpected retry results %q: %v", out, resultErr)
	}
	replay := worker.NewWorkflowReplayer()
	replay.RegisterWorkflow(ParallelRetries)
	if err := replay.ReplayWorkflowHistory(nil, h); err != nil {
		return err
	}
	fmt.Printf("parallel retries run=%s replay passed\n", r.GetRunID())
	return write(dir, "outcomes.json", out)
}
