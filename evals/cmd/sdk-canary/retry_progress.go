package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	enum "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
)

type progressProbe struct {
	client client.Client
	dir    string
	tokens sync.Map
}

func (p *progressProbe) RetryProgress(ctx context.Context, lane string) (string, error) {
	info := activity.GetInfo(ctx)
	n := info.Attempt
	if n == 1 && os.Getenv("CANARY_RETRY_STAMP") == "true" {
		p.tokens.Store(lane, append([]byte(nil), info.TaskToken...))
	}
	if n == 2 && os.Getenv("CANARY_RETRY_HISTORY") == "true" {
		if err := write(p.dir, "start-"+lane+".json", []int64{info.ScheduledTime.UnixNano(), info.StartedTime.UnixNano(), time.Now().UnixNano()}); err != nil {
			return "", err
		}
	}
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
	return parallelRetries(ctx, time.Second)
}

func RetryHandoff(ctx workflow.Context) ([]string, error) {
	return parallelRetries(ctx, 45*time.Second)
}

func parallelRetries(ctx workflow.Context, interval time.Duration) ([]string, error) {
	var pending []workflow.Future
	for _, lane := range []string{"failure", "timeout", "exhaust"} {
		opts := workflow.ActivityOptions{
			ActivityID:          lane,
			StartToCloseTimeout: 30 * time.Second,
			HeartbeatTimeout:    3 * time.Second,
			RetryPolicy:         &temporal.RetryPolicy{InitialInterval: interval, BackoffCoefficient: 1, MaximumAttempts: 3},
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

func retryCanary(ctx context.Context, c client.Client, dir string, release chan struct{}) error {
	w := worker.New(c, "sdk-canary", worker.Options{DisableEagerActivities: true})
	activities := &progressProbe{client: c, dir: dir}
	w.RegisterActivity(activities)
	live := os.Getenv("CANARY_RETRY_HISTORY") == "true"
	probe, timeout := ParallelRetries, 90*time.Second
	if live {
		probe, timeout = RetryHandoff, 3*time.Minute
	}
	w.RegisterWorkflow(probe)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	const id = "parallel-retries"
	r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "sdk-canary", WorkflowExecutionTimeout: timeout}, probe)
	if err != nil {
		return err
	}
	if err := write(dir, "retry.json", map[string]string{"run": r.GetRunID()}); err != nil {
		return err
	}
	if live {
		if err := awaitRetrySwap(ctx, c, dir, id, r.GetRunID()); err != nil {
			return err
		}
		if os.Getenv("CANARY_RETRY_STAMP") == "true" {
			for _, lane := range []string{"failure", "timeout", "exhaust"} {
				token, ok := activities.tokens.Load(lane)
				if !ok {
					return fmt.Errorf("missing first token %s", lane)
				}
				var missing *serviceerror.NotFound
				if err := c.CompleteActivity(ctx, token.([]byte), "stale", nil); !errors.As(err, &missing) {
					return fmt.Errorf("unexpected old token response %s: %v", lane, err)
				}
				fmt.Printf("old token %s NotFound\n", lane)
			}
		}
		if err := write(dir, "released.json", time.Now().UnixNano()); err != nil {
			return err
		}
		close(release)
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
	replay.RegisterWorkflow(probe)
	if err := replay.ReplayWorkflowHistory(nil, h); err != nil {
		return err
	}
	fmt.Printf("parallel retries run=%s replay passed\n", r.GetRunID())
	return write(dir, "outcomes.json", out)
}

func awaitRetrySwap(ctx context.Context, c client.Client, dir, id, run string) error {
	live := filepath.Join(dir, "live")
	for _, stage := range []string{"before", "after"} {
		open := filepath.Join(live, id+"-"+stage+"-open")
		if err := os.Mkdir(open, 0700); err != nil {
			return err
		}
		if err := poll(ctx, func() error {
			d, err := c.DescribeWorkflowExecution(ctx, id, run)
			if err != nil {
				return err
			}
			if len(d.PendingActivities) != 3 || d.WorkflowExecutionInfo.GetExecution().GetRunId() != run {
				return fmt.Errorf("pending count %d", len(d.PendingActivities))
			}
			for _, a := range d.PendingActivities {
				if a.Attempt != 2 || a.State != enum.PENDING_ACTIVITY_STATE_SCHEDULED {
					return fmt.Errorf("%s attempt=%d state=%s", a.ActivityId, a.Attempt, a.State)
				}
			}
			return write(open, "pending.json", d.PendingActivities)
		}); err != nil {
			return err
		}
		h, err := collect(ctx, c, open, id, run)
		if err != nil {
			return err
		}
		if len(h.Events) != 7 {
			return fmt.Errorf("unexpected retry prefix length %d", len(h.Events))
		}
		if stage == "before" {
			if err := write(live, "pending", []string{id, run}); err != nil {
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
		}
	}
	return nil
}

// Limit outstanding polls as well as deliveries. Holding activity callbacks
// alone would allow Matching to record starts before the second SQL read.
func gateRetryPolls(opts *client.Options) chan struct{} {
	release := make(chan struct{})
	permits := make(chan struct{}, 3)
	intercept := func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
		if resp, ok := reply.(*api.PollActivityTaskQueueResponse); ok {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case permits <- struct{}{}:
				err := invoke(ctx, method, req, reply, conn, options...)
				if err != nil || len(resp.TaskToken) == 0 {
					<-permits
				}
				return err
			case <-release:
			}
		}
		return invoke(ctx, method, req, reply, conn, options...)
	}
	opts.ConnectionOptions.DialOptions = append(opts.ConnectionOptions.DialOptions, grpc.WithChainUnaryInterceptor(intercept))
	return release
}
