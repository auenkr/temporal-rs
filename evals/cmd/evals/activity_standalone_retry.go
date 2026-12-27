package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	tokens "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func standaloneRetry(ctx context.Context, cell *restoreCluster) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || len(cell.peers) != 2 {
		return fmt.Errorf("requires isolated History and disposable Actions database")
	}
	const name = "standalone-retry"
	client := cell.workflow
	if err := awaitRestore(ctx, "retry namespace", func(call context.Context) error {
		_, err := client.RegisterNamespace(call, &wf.RegisterNamespaceRequest{Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)})
		return err
	}); err != nil {
		return err
	}
	queue := smokeStartRequest(name).TaskQueue
	delay := 40 * time.Second
	req := &wf.StartActivityExecutionRequest{
		Namespace: name, ActivityId: uuid.NewString(), RequestId: uuid.NewString(), Identity: "retry-worker",
		ActivityType: &common.ActivityType{Name: "retry"}, TaskQueue: queue, RequestEagerExecution: true,
		ScheduleToCloseTimeout: durationpb.New(5 * time.Minute), StartToCloseTimeout: durationpb.New(2 * time.Minute),
		RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(delay), MaximumAttempts: 2},
	}
	var first *wf.PollActivityTaskQueueResponse
	if err := awaitRestore(ctx, "eager attempt 1", func(call context.Context) error {
		started, err := client.StartActivityExecution(call, req)
		first = started.GetEagerActivityTask()
		if err != nil || first.GetAttempt() != 1 || len(first.GetTaskToken()) == 0 {
			return fmt.Errorf("start: %v %v", first, err)
		}
		return nil
	}); err != nil {
		return err
	}
	run := uuid.MustParse(first.ActivityRunId)
	desc := &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: req.ActivityId, RunId: first.ActivityRunId, IncludeLastFailure: true, IncludeOutcome: true}
	cause := &failure.Failure{Message: "retry me", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Transient"}}}
	fail := func(token []byte) error {
		_, err := client.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: token, Identity: req.Identity, Failure: cause})
		return err
	}
	if err := fail(first.TaskToken); err != nil {
		return fmt.Errorf("retryable failure: %w", err)
	}
	var due time.Time
	backoff := func(call context.Context) error {
		resp, err := client.DescribeActivityExecution(call, desc)
		info := resp.GetInfo()
		if err != nil || info.GetAttempt() != 2 || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_SCHEDULED || info.GetCurrentRetryInterval().AsDuration() != delay || !proto.Equal(info.GetLastFailure(), cause) || resp.GetOutcome() != nil {
			return fmt.Errorf("backoff state %v: %v", resp, err)
		}
		next := info.NextAttemptScheduleTime.AsTime()
		if !next.Equal(info.LastAttemptCompleteTime.AsTime().Add(delay)) || (!due.IsZero() && !next.Equal(due)) || !time.Now().Before(next) {
			return fmt.Errorf("unexpected deadline: %v", info)
		}
		due = next
		fmt.Printf("retry %s count=2 backoff=%s due=%s\n", run, delay, due)
		return nil
	}
	if err := backoff(ctx); err != nil {
		return err
	}
	rows, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	if err := stopRestoreServer(cell.peers[0]); err != nil {
		return err
	}
	binary := os.Getenv("GO_SERVER")
	if os.Getenv("RESTORE_RUST_PEERS") == "history" {
		binary = os.Getenv("RUST_SERVER")
	}
	cell.peers[0], err = cell.launch(ctx, binary, "retry-restart", "history")
	if err != nil {
		return err
	}
	if err := awaitRestore(ctx, "restart during backoff", backoff); err != nil {
		return err
	}
	stale := func(token []byte, want string) error {
		if err := fail(token); status.Code(err) != codes.NotFound || status.Convert(err).Message() != want {
			return fmt.Errorf("stale failure expected %q: %v", want, err)
		}
		after, err := standaloneRows(ctx, "global_active", run)
		if err != nil || after != rows {
			return fmt.Errorf("stale failure mutated CHASM: %v", err)
		}
		return nil
	}
	if err := stale(first.TaskToken, "activity not found for ID: "+req.ActivityId); err != nil {
		return err
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: queue, Identity: req.Identity}
	wait, cancel := context.WithTimeout(ctx, time.Until(due)+45*time.Second)
	defer cancel()
	var second *wf.PollActivityTaskQueueResponse
	for len(second.GetTaskToken()) == 0 {
		second, err = client.PollActivityTaskQueue(wait, poll)
		if err != nil {
			return fmt.Errorf("retry poll: %w", err)
		}
	}
	var token tokens.Task
	if err := proto.Unmarshal(second.TaskToken, &token); err != nil || second.ActivityRunId != first.ActivityRunId || second.Attempt != 2 || token.ActivityAttemptStamp != 2 || second.StartedTime.AsTime().Before(due) {
		return fmt.Errorf("retry delivery %v token %v: %v", second, &token, err)
	}
	rows, err = standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	token.ActivityAttemptStamp = 1
	wrong, err := proto.Marshal(&token)
	if err != nil {
		return err
	}
	if err := stale(wrong, "activity not found for ID: "+req.ActivityId); err != nil {
		return err
	}
	if err := fail(second.TaskToken); err != nil {
		return err
	}
	final, err := client.DescribeActivityExecution(ctx, desc)
	if err != nil || final.GetInfo().GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_FAILED || final.GetInfo().GetAttempt() != 2 || final.GetOutcome().GetRetryState() != enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || !proto.Equal(final.GetOutcome().GetFailure(), cause) {
		return fmt.Errorf("exhaustion %v: %v", final, err)
	}
	rows, err = standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	if err := stale(second.TaskToken, "activity not found for ID: "+req.ActivityId); err != nil {
		return err
	}
	quiet, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	window := time.AfterFunc(5*time.Second, stop)
	defer window.Stop()
	for quiet.Err() == nil {
		extra, err := client.PollActivityTaskQueue(quiet, poll)
		if len(extra.GetTaskToken()) != 0 || (err != nil && !(quiet.Err() == context.Canceled && status.Code(err) == codes.Canceled)) {
			return fmt.Errorf("duplicate poll: %v %v", extra, err)
		}
	}
	if ctx.Err() != nil || quiet.Err() != context.Canceled {
		return fmt.Errorf("duplicate observation interrupted: %v", quiet.Err())
	}
	after, err := standaloneRows(ctx, "global_active", run)
	if err != nil || rows != after {
		return fmt.Errorf("post-exhaustion CHASM changed: %v", err)
	}
	fmt.Printf("retry %s started=%s stamp=2 exhausted; stale tokens and duplicate poll fenced\n", run, second.StartedTime.AsTime())
	return nil
}
