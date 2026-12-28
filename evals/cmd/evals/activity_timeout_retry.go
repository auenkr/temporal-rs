package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	tokens "go.temporal.io/server/api/token/v1"
	activity "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/payload"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func standaloneTimeoutRetries(ctx context.Context, cell *restoreCluster) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || len(cell.peers) != 2 {
		return fmt.Errorf("requires isolated History on disposable Actions database")
	}
	const name = "timeout-retries"
	if err := awaitRestore(ctx, "timeout retry namespace", func(call context.Context) error {
		_, err := cell.workflow.RegisterNamespace(call, &wf.RegisterNamespaceRequest{Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)})
		return err
	}); err != nil {
		return err
	}
	owner := ""
	if os.Getenv("TIMEOUT_TAKEOVER") == "true" {
		owner = os.Getenv("RESTORE_RUST_PEERS")
		if owner != "go" && owner != "history" {
			return fmt.Errorf("invalid initial History owner %q", owner)
		}
	}
	for _, kind := range []enums.TimeoutType{enums.TIMEOUT_TYPE_HEARTBEAT, enums.TIMEOUT_TYPE_START_TO_CLOSE} {
		if kind.String() == os.Getenv("TIMEOUT_KIND") {
			return timeoutRetry(ctx, cell, name, kind, owner)
		}
	}
	return fmt.Errorf("invalid TIMEOUT_KIND %q", os.Getenv("TIMEOUT_KIND"))
}

func timeoutRetry(ctx context.Context, cell *restoreCluster, name string, kind enums.TimeoutType, owner string) error {
	window := 6 * time.Second
	swap := os.Getenv("RENEWAL_SWAP") == "true"
	if swap {
		if os.Getenv("NON_EAGER_HEARTBEAT") != "true" || kind != enums.TIMEOUT_TYPE_HEARTBEAT {
			return fmt.Errorf("renewal swap requires non-eager heartbeat")
		}
		window = 40 * time.Second
	}
	budget := os.Getenv("TIMEOUT_BUDGET") == "true"
	delay := 10 * time.Second
	roundtrip := os.Getenv("TIMEOUT_ROUNDTRIP") == "true"
	startedReturn := os.Getenv("TIMEOUT_STARTED_RETURN") == "true"
	if startedReturn {
		if owner == "" || roundtrip || budget || os.Getenv("TIMEOUT_CANCEL") == "true" || os.Getenv("NON_EAGER_HEARTBEAT") == "true" {
			return fmt.Errorf("started return requires one backoff takeover")
		}
		window = 40 * time.Second
	}
	if roundtrip {
		if owner == "" || budget || os.Getenv("TIMEOUT_CANCEL") == "true" || os.Getenv("NON_EAGER_HEARTBEAT") == "true" {
			return fmt.Errorf("round trip requires takeover during retry backoff")
		}
		delay = 80 * time.Second
	} else if owner != "" && budget {
		window = 40 * time.Second
	} else if owner != "" {
		delay = 40 * time.Second
	}
	client := cell.workflow
	queue := smokeStartRequest(name).TaskQueue
	queue.Name = uuid.NewString()
	req := &wf.StartActivityExecutionRequest{
		Namespace: name, ActivityId: uuid.NewString(), RequestId: uuid.NewString(), Identity: "timeout-worker",
		ActivityType: &common.ActivityType{Name: "timeout-retry"}, TaskQueue: queue, RequestEagerExecution: true,
		ScheduleToCloseTimeout: durationpb.New(3 * time.Minute), StartToCloseTimeout: durationpb.New(window),
		RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(delay), MaximumAttempts: 2},
	}
	var checkpoint *common.Payloads
	if kind == enums.TIMEOUT_TYPE_HEARTBEAT {
		req.StartToCloseTimeout = durationpb.New(time.Minute)
		if swap {
			req.StartToCloseTimeout = durationpb.New(2 * time.Minute)
			req.ScheduleToCloseTimeout = durationpb.New(4 * time.Minute)
		}
		req.HeartbeatTimeout = durationpb.New(window)
	}
	if startedReturn || roundtrip || kind == enums.TIMEOUT_TYPE_HEARTBEAT {
		checkpoint = &common.Payloads{Payloads: []*common.Payload{{Data: []byte("checkpoint")}}}
	}
	if budget {
		req.ScheduleToCloseTimeout = durationpb.New(window + 8*time.Second)
		if checkpoint != nil {
			req.StartToCloseTimeout = durationpb.New(window + 6*time.Second)
		}
	}
	var first *wf.PollActivityTaskQueueResponse
	nonEager := os.Getenv("NON_EAGER_HEARTBEAT") == "true"
	workerBudget := os.Getenv("WORKER_BUDGET") == "true"
	if workerBudget {
		if !nonEager || owner == "" || budget {
			return fmt.Errorf("worker budget requires non-eager takeover")
		}
		req.RetryPolicy.InitialInterval = durationpb.New(10 * time.Second)
		req.ScheduleToCloseTimeout = durationpb.New(20 * time.Second)
		req.StartToCloseTimeout = durationpb.New(15 * time.Second)
	}
	if nonEager {
		if checkpoint == nil || budget || (swap && owner != "") {
			return fmt.Errorf("invalid non-eager heartbeat mode")
		}
		req.RequestEagerExecution = false
		var err error
		first, err = nonEagerHeartbeat(ctx, cell, req)
		if err != nil {
			return err
		}
	} else if err := awaitRestore(ctx, "eager timeout attempt", func(call context.Context) error {
		start, err := client.StartActivityExecution(call, req)
		first = start.GetEagerActivityTask()
		if err != nil || first.GetAttempt() != 1 || len(first.GetTaskToken()) == 0 || first.GetStartedTime() == nil {
			return fmt.Errorf("invalid eager start: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	run := uuid.MustParse(first.ActivityRunId)
	desc := &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: req.ActivityId, RunId: first.ActivityRunId, IncludeLastFailure: true, IncludeOutcome: true, IncludeHeartbeatDetails: true}
	base := first.StartedTime.AsTime()
	if checkpoint != nil {
		old := base.Add(window)
		if swap {
			if err := replaceBeforeRenewal(ctx, cell, desc, first, old); err != nil {
				return err
			}
		}
		_, err := client.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: first.TaskToken, Identity: req.Identity, Details: checkpoint})
		if err != nil {
			return err
		}
		beat, err := client.DescribeActivityExecution(ctx, desc)
		if err != nil || beat.GetInfo().GetTotalHeartbeatCount() != 1 || !proto.Equal(beat.GetInfo().GetHeartbeatDetails(), checkpoint) {
			return fmt.Errorf("checkpoint: %v", err)
		}
		if kind == enums.TIMEOUT_TYPE_HEARTBEAT {
			base = beat.Info.LastHeartbeatTime.AsTime()
		}
		if swap {
			if err := verifyRenewal(ctx, cell, desc, first, beat, old, base.Add(window)); err != nil {
				return err
			}
		}
	}
	prior := &failure.Failure{Message: fmt.Sprintf("activity %s timeout", kind), FailureInfo: &failure.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failure.TimeoutFailureInfo{TimeoutType: kind}}}
	if budget {
		prior.GetTimeoutFailureInfo().LastHeartbeatDetails = checkpoint
		if owner != "" {
			if err := swapTimeoutOwner(ctx, cell, owner, kind, desc, prior, checkpoint, base.Add(window), delay, first); err != nil {
				return err
			}
		}
		return timeoutBudget(ctx, cell, req, desc, first, prior, base.Add(window))
	}
	workerDelay := os.Getenv("WORKER_DELAY") == "true"
	earliest := base.Add(window - time.Millisecond)
	policyDelay := delay
	if workerDelay || workerBudget {
		if !nonEager || owner == "" || (!workerBudget && os.Getenv("RETRY_SUCCESS") != "true") {
			return fmt.Errorf("worker delay requires non-eager backoff takeover and completion")
		}
		delay = 20250 * time.Millisecond
		if workerBudget {
			delay = 25250 * time.Millisecond
		}
		prior = &failure.Failure{Message: "retry after checkpoint", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{
			Type: "Transient", NextRetryDelay: durationpb.New(delay),
		}}}
		earliest = time.Now()
		if _, err := client.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: first.TaskToken, Identity: req.Identity, Failure: prior}); err != nil {
			return fmt.Errorf("worker delay: %w", err)
		}
		if workerBudget {
			return workerDelayBudget(ctx, cell, req, desc, first, owner, prior, checkpoint, base)
		}
	}
	var due time.Time
	if err := awaitRestoreFor(ctx, window+18*time.Second, "timeout backoff", func(call context.Context) error {
		resp, err := client.DescribeActivityExecution(call, desc)
		info := resp.GetInfo()
		due = info.GetNextAttemptScheduleTime().AsTime()
		end := info.GetLastAttemptCompleteTime().AsTime()
		if err != nil || info.GetAttempt() != 2 || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_SCHEDULED || info.GetCurrentRetryInterval().AsDuration() != delay || !due.Equal(end.Add(delay)) || end.Before(earliest) || !proto.Equal(info.GetLastFailure(), prior) || resp.GetOutcome() != nil {
			return fmt.Errorf("backoff attempt=%d state=%s last=%v due=%s: %v", info.GetAttempt(), info.GetRunState(), info.GetLastFailure(), due, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if owner != "" {
		var original string
		if roundtrip {
			var err error
			original, err = standaloneRows(ctx, "global_active", run)
			if err != nil {
				return err
			}
		}
		if err := swapTimeoutOwner(ctx, cell, owner, kind, desc, prior, checkpoint, due, delay, nil); err != nil {
			return err
		}
		if roundtrip {
			middle := "history"
			if owner == "history" {
				middle = "go"
			}
			if err := swapTimeoutOwner(ctx, cell, middle, kind, desc, prior, checkpoint, due, delay, nil); err != nil {
				return err
			}
			returned, err := standaloneRows(ctx, "global_active", run)
			if err != nil || returned != original || !time.Now().Before(due) {
				return fmt.Errorf("round trip changed original rows or missed due: %v", err)
			}
			fmt.Printf("timeout-roundtrip=%s owner=%s->%s->%s checkpoint=preserved\n", kind, owner, middle, owner)
		}
	}
	stale := func(token []byte) error {
		before, err := standaloneRows(ctx, "global_active", run)
		if err != nil {
			return err
		}
		_, err = client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: token, Identity: req.Identity})
		if status.Code(err) != codes.NotFound || status.Convert(err).Message() != "activity not found for ID: "+req.ActivityId {
			return fmt.Errorf("late completion: %v", err)
		}
		after, err := standaloneRows(ctx, "global_active", run)
		if err != nil || before != after {
			return fmt.Errorf("late completion changed persisted state: %v", err)
		}
		return nil
	}
	if os.Getenv("TIMEOUT_CANCEL") == "true" {
		if owner == "" {
			return fmt.Errorf("timeout cancellation requires takeover")
		}
		request := &wf.RequestCancelActivityExecutionRequest{Namespace: name, ActivityId: req.ActivityId, RunId: first.ActivityRunId, Identity: "operator", RequestId: uuid.NewString(), Reason: "stop <timeout> & wait"}
		if _, err := client.RequestCancelActivityExecution(ctx, request); err != nil || !time.Now().Before(due) {
			return fmt.Errorf("cancel before %s: %v", due, err)
		}
		closed, err := client.DescribeActivityExecution(ctx, desc)
		if err != nil || closed.GetInfo().GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_CANCELED {
			return fmt.Errorf("initial cancellation %v: %v", closed, err)
		}
		if _, err := client.RequestCancelActivityExecution(ctx, request); err != nil {
			return fmt.Errorf("cancel replay: %w", err)
		}
		rows, err := standaloneRows(ctx, "global_active", run)
		if err != nil {
			return err
		}
		check := func() error {
			resp, err := client.DescribeActivityExecution(ctx, desc)
			info := resp.GetInfo()
			result := resp.GetOutcome().GetFailure()
			canceled := result.GetCanceledFailureInfo()
			want := &common.Payloads{Payloads: []*common.Payload{payload.EncodeString(request.Reason)}}
			if err != nil || info.GetRunId() != desc.RunId || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_CANCELED || info.GetAttempt() != 2 || info.GetCloseTime() == nil || !info.GetCloseTime().AsTime().Before(due) || info.GetCanceledReason() != request.Reason || !proto.Equal(info.GetLastFailure(), prior) || result.GetMessage() != "Activity canceled" || canceled.GetIdentity() != request.Identity || !proto.Equal(canceled.GetDetails(), want) {
				return fmt.Errorf("timeout cancellation %v: %v", resp, err)
			}
			if !proto.Equal(info.GetCloseTime(), closed.GetInfo().GetCloseTime()) || !proto.Equal(resp.GetOutcome(), closed.GetOutcome()) {
				return fmt.Errorf("cancellation changed after replay: %v", resp)
			}
			after, err := standaloneRows(ctx, "global_active", run)
			if err != nil || after != rows {
				return fmt.Errorf("post-replay rows changed: %v", err)
			}
			return nil
		}
		if err := check(); err != nil {
			return err
		}
		if err := stale(first.TaskToken); err != nil {
			return err
		}
		if !time.Now().Before(due) {
			return fmt.Errorf("missed timeout retry window")
		}
		until := due.Add(7 * time.Second)
		quiet, stop := context.WithTimeout(ctx, time.Until(until)+25*time.Second)
		defer stop()
		timer := time.AfterFunc(time.Until(until), stop)
		defer timer.Stop()
		poll := &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: queue, Identity: req.Identity}
		for quiet.Err() == nil {
			extra, err := client.PollActivityTaskQueue(quiet, poll)
			if len(extra.GetTaskToken()) != 0 || (err != nil && !(quiet.Err() == context.Canceled && status.Code(err) == codes.Canceled)) {
				return fmt.Errorf("canceled retry attempt=%d poll error=%v", extra.GetAttempt(), err)
			}
		}
		if ctx.Err() != nil || quiet.Err() != context.Canceled || time.Now().Before(until) {
			return fmt.Errorf("timeout cancellation observation interrupted")
		}
		if err := check(); err != nil {
			return err
		}
		fmt.Printf("timeout-cancel=%s attempt=2 replay=stable stale=NotFound redelivery=0\n", kind)
		return nil
	}
	if err := stale(first.TaskToken); err != nil {
		return err
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: queue, Identity: req.Identity}
	pollTimeout := 45 * time.Second
	if owner != "" {
		pollTimeout += time.Until(due)
	}
	wait, cancel := context.WithTimeout(ctx, pollTimeout)
	defer cancel()
	second, err := client.PollActivityTaskQueue(wait, poll)
	for owner != "" && err == nil && len(second.GetTaskToken()) == 0 {
		second, err = client.PollActivityTaskQueue(wait, poll)
	}
	var token tokens.Task
	if err != nil || proto.Unmarshal(second.GetTaskToken(), &token) != nil || token.ActivityAttemptStamp != 2 || second.GetActivityRunId() != first.ActivityRunId || second.GetAttempt() != 2 || second.GetStartedTime().AsTime().Before(due) || !proto.Equal(second.GetHeartbeatDetails(), checkpoint) {
		return fmt.Errorf("retry delivery attempt=%d stamp=%d: %v", second.GetAttempt(), token.ActivityAttemptStamp, err)
	}
	policyDue := due.Add(policyDelay - delay)
	if workerDelay {
		if !second.CurrentAttemptScheduledTime.AsTime().Equal(due) || !second.StartedTime.AsTime().Before(policyDue) {
			return fmt.Errorf("override due=%s scheduled=%v pickup=%v policy=%s", due, second.CurrentAttemptScheduledTime, second.StartedTime, policyDue)
		}
		fmt.Printf("worker-delay=%s policy=%s source=WorkerOverride due=%s pickup=%s\n", delay, policyDelay, due, second.StartedTime.AsTime())
	}
	if startedReturn {
		deadline := second.StartedTime.AsTime().Add(window)
		if err := returnStartedRetry(ctx, cell, owner, desc, second, prior, checkpoint, due, deadline); err != nil {
			return err
		}
		if err := stale(first.TaskToken); err != nil {
			return err
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("missed live stale completion window")
		}
		middle := "history"
		if owner == "history" {
			middle = "go"
		}
		fmt.Printf("timeout-started-return=%s owner=%s->%s stamp=2 checkpoint=preserved stale=NotFound\n", kind, middle, owner)
	}
	want := proto.Clone(prior).(*failure.Failure)
	want.Cause = prior
	secondBase := second.StartedTime.AsTime()
	if nonEager && owner != "" {
		checkpoint = &common.Payloads{Payloads: []*common.Payload{{Data: []byte("replacement checkpoint")}}}
		if _, err := client.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: second.TaskToken, Identity: req.Identity, Details: checkpoint}); err != nil {
			return fmt.Errorf("replacement heartbeat: %w", err)
		}
		beat, err := client.DescribeActivityExecution(ctx, desc)
		info := beat.GetInfo()
		if err != nil || info.GetTotalHeartbeatCount() != 2 || !proto.Equal(info.GetHeartbeatDetails(), checkpoint) || !proto.Equal(info.GetLastFailure(), prior) || info.GetLastHeartbeatTime().AsTime().Before(secondBase) {
			return fmt.Errorf("replacement checkpoint %v: %v", info, err)
		}
		secondBase = info.LastHeartbeatTime.AsTime()
		workerFailure := os.Getenv("RETRY_FAILURE") == "true"
		if workerFailure || os.Getenv("RETRY_SUCCESS") == "true" {
			result := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("attempt two succeeded")}}}
			expiry := secondBase.Add(window)
			wantStatus := enums.ACTIVITY_EXECUTION_STATUS_COMPLETED
			lastFailure := prior
			marker := "result=preserved"
			wantRetry := enums.RETRY_STATE_NON_RETRYABLE_FAILURE
			if workerFailure {
				wantStatus = enums.ACTIVITY_EXECUTION_STATUS_FAILED
				retryable := os.Getenv("WORKER_RETRYABLE") == "true"
				if retryable {
					wantRetry = enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED
				}
				marker = "failure=" + wantRetry.String()
				lastFailure = &failure.Failure{
					Message: "worker rejected attempt two",
					FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{
						Type: "Permanent", NonRetryable: !retryable,
					}},
					Cause: &failure.Failure{Message: "invalid input", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Validation"}}},
				}
				if _, err := client.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: second.TaskToken, Identity: req.Identity, Failure: lastFailure}); err != nil {
					return fmt.Errorf("replacement failure: %w", err)
				}
			} else if _, err := client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: second.TaskToken, Identity: req.Identity, Result: result}); err != nil {
				return fmt.Errorf("replacement completion: %w", err)
			}
			terminal := func() error {
				resp, err := client.DescribeActivityExecution(ctx, desc)
				info := resp.GetInfo()
				outcome := resp.GetOutcome()
				matches := proto.Equal(outcome.GetResult(), result)
				if workerFailure {
					matches = outcome.GetRetryState() == wantRetry && proto.Equal(outcome.GetFailure(), lastFailure)
				}
				if err != nil || info.GetStatus() != wantStatus || info.GetAttempt() != 2 || !info.GetCloseTime().AsTime().Before(expiry) || info.GetCloseTime().AsTime().Before(secondBase) || !matches || !proto.Equal(info.GetLastFailure(), lastFailure) || info.GetTotalHeartbeatCount() != 2 || !info.GetLastHeartbeatTime().AsTime().Equal(secondBase) || !proto.Equal(info.GetHeartbeatDetails(), checkpoint) {
					return fmt.Errorf("terminal replacement %v: %v", resp, err)
				}
				return nil
			}
			if err := terminal(); err != nil {
				return err
			}
			rows, err := standaloneRows(ctx, "global_active", run)
			if err != nil {
				return err
			}
			through := expiry
			if workerDelay && policyDue.After(through) {
				through = policyDue
			}
			if err := observeRetryQueue(ctx, cell, poll, time.Until(through.Add(5*time.Second))); err != nil {
				return err
			}
			for _, late := range [][]byte{first.TaskToken, second.TaskToken} {
				if err := stale(late); err != nil {
					return err
				}
			}
			if err := terminal(); err != nil {
				return err
			}
			after, err := standaloneRows(ctx, "global_active", run)
			if err != nil || rows != after {
				return fmt.Errorf("terminal rows changed after heartbeat deadline: %v", err)
			}
			fmt.Printf("replacement expiry=%s observed=%s\n", expiry, time.Now())
			fmt.Printf("non-eager backoff checkpoint=2 %s stale=NotFound duplicate=0\n", marker)
			return nil
		}
	}
	want.GetTimeoutFailureInfo().LastHeartbeatDetails = checkpoint
	if err := awaitRestoreFor(ctx, window+18*time.Second, "retry exhaustion", func(call context.Context) error {
		final, err := client.DescribeActivityExecution(call, desc)
		info := final.GetInfo()
		if err != nil || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_TIMED_OUT || info.GetAttempt() != 2 || info.GetCloseTime().AsTime().Before(secondBase.Add(window-time.Millisecond)) || final.GetOutcome().GetRetryState() != enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || !proto.Equal(final.GetOutcome().GetFailure(), want) || !proto.Equal(info.GetLastFailure(), want) {
			return fmt.Errorf("exhaustion status=%s outcome=%v last=%v: %v", info.GetStatus(), final.GetOutcome(), info.GetLastFailure(), err)
		}
		return nil
	}); err != nil {
		return err
	}
	if nonEager && owner != "" {
		fmt.Println("non-eager backoff checkpoint=2 prior=clean terminal=renewed")
	}
	if err := stale(second.TaskToken); err != nil {
		return err
	}
	if err := observeRetryQueue(ctx, cell, poll, 5*time.Second); err != nil {
		return err
	}
	fmt.Printf("timeout-retry=%s stamp=2 exhausted=MaximumAttemptsReached stale=NotFound duplicate=0\n", kind)
	return nil
}

func observeRetryQueue(ctx context.Context, cell *restoreCluster, poll *wf.PollActivityTaskQueueRequest, duration time.Duration) error {
	quiet, stop := context.WithTimeout(ctx, duration+25*time.Second)
	defer stop()
	timer := time.AfterFunc(duration, stop)
	defer timer.Stop()
	for quiet.Err() == nil {
		extra, err := cell.workflow.PollActivityTaskQueue(quiet, poll)
		if len(extra.GetTaskToken()) != 0 || (err != nil && !(quiet.Err() == context.Canceled && status.Code(err) == codes.Canceled)) {
			return fmt.Errorf("duplicate delivery or poll error: %v", err)
		}
	}
	if ctx.Err() != nil || quiet.Err() != context.Canceled {
		return fmt.Errorf("duplicate observation interrupted")
	}
	return nil
}

func returnStartedRetry(ctx context.Context, cell *restoreCluster, owner string, desc *wf.DescribeActivityExecutionRequest, second *wf.PollActivityTaskQueueResponse, prior *failure.Failure, checkpoint *common.Payloads, due, deadline time.Time) error {
	run := uuid.MustParse(desc.RunId)
	before, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	if err := stopRestoreServer(cell.peers[0]); err != nil {
		return err
	}
	cell.peers[0] = nil
	if err := retryStamp(ctx, &workerCluster{restoreCluster: cell}, run, due, 2, 2); err != nil {
		return err
	}
	binary := os.Getenv("GO_SERVER")
	if owner == "history" {
		binary = os.Getenv("RUST_SERVER")
	}
	cell.peers[0], err = cell.launch(ctx, binary, "timeout-started-return-"+owner, "history")
	if err != nil {
		return err
	}
	if err := awaitRestoreFor(ctx, time.Until(deadline), "returned History saw started retry", func(call context.Context) error {
		resp, err := cell.workflow.DescribeActivityExecution(call, desc)
		info := resp.GetInfo()
		if err != nil || info.GetRunId() != desc.RunId || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_STARTED || info.GetAttempt() != 2 || !proto.Equal(info.GetLastStartedTime(), second.StartedTime) || !proto.Equal(info.GetLastFailure(), prior) || !proto.Equal(info.GetHeartbeatDetails(), checkpoint) || resp.GetOutcome() != nil {
			return fmt.Errorf("lost started retry %v: %v", resp, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := checkHistoryBinary(cell, binary); err != nil {
		return err
	}
	after, err := standaloneRows(ctx, "global_active", run)
	if err != nil || after != before || !time.Now().Before(deadline) {
		return fmt.Errorf("started retry changed or deadline missed: %v", err)
	}
	return nil
}

func retryOwners(owner string) (string, string, string) {
	from, to := os.Getenv("GO_SERVER"), os.Getenv("RUST_SERVER")
	next := "history"
	if owner == "history" {
		from, to = to, from
		next = "go"
	}
	if os.Getenv("TIMEOUT_RESTART") == owner {
		to, next = from, owner
	}
	return from, to, next
}

func swapTimeoutOwner(ctx context.Context, cell *restoreCluster, owner string, kind enums.TimeoutType, desc *wf.DescribeActivityExecutionRequest, prior *failure.Failure, checkpoint *common.Payloads, due time.Time, delay time.Duration, first *wf.PollActivityTaskQueueResponse) error {
	var original *wf.DescribeActivityExecutionResponse
	if first != nil {
		resp, err := cell.workflow.DescribeActivityExecution(ctx, desc)
		info := resp.GetInfo()
		if err != nil || info.GetRunId() != desc.RunId || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_STARTED || info.GetAttempt() != 1 || !proto.Equal(info.GetLastStartedTime(), first.StartedTime) || !proto.Equal(info.GetHeartbeatDetails(), checkpoint) || info.GetScheduleTime() == nil || info.GetLastFailure() != nil || resp.GetOutcome() != nil {
			return fmt.Errorf("invalid initial budget attempt %v: %v", resp, err)
		}
		original = resp
	}
	run := uuid.MustParse(desc.RunId)
	before, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	from, to, next := retryOwners(owner)
	if err := checkHistoryBinary(cell, from); err != nil {
		return err
	}
	if err := stopRestoreServer(cell.peers[0]); err != nil {
		return err
	}
	cell.peers[0] = nil
	db := &workerCluster{restoreCluster: cell}
	row, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM chasm_node_maps WHERE run_id=decode('%x','hex') AND chasm_path=convert_to('LastAttempt','UTF8')`, run[:]))
	if err != nil {
		return err
	}
	blob, err := hex.DecodeString(row)
	var attempt activity.ActivityAttemptState
	if err != nil || proto.Unmarshal(blob, &attempt) != nil {
		return fmt.Errorf("invalid persisted attempt for %s", desc.RunId)
	}
	if first != nil {
		if attempt.Count != 1 || attempt.Stamp != 1 || attempt.StartedStamp != 1 || !proto.Equal(attempt.StartedTime, first.StartedTime) || attempt.CompleteTime != nil {
			return fmt.Errorf("invalid active budget attempt %v", &attempt)
		}
	} else if attempt.Count != 2 || attempt.Stamp != 2 || attempt.StartedStamp != 1 || !attempt.DispatchTime.AsTime().Equal(due) || !attempt.CompleteTime.AsTime().Add(delay).Equal(due) || !proto.Equal(attempt.LastFailureDetails.GetFailure(), prior) {
		return fmt.Errorf("missing persisted timeout retry at %s", due)
	}
	if prior.GetApplicationFailureInfo() != nil && (attempt.CurrentRetryIntervalSource != activity.ACTIVITY_RETRY_INTERVAL_SOURCE_WORKER_OVERRIDE || attempt.CurrentRetryInterval.AsDuration() != delay) {
		return fmt.Errorf("missing persisted worker override: %v", &attempt)
	}
	cell.peers[0], err = cell.launch(ctx, to, "timeout-retry-"+kind.String()+"-"+next, "history")
	if err != nil {
		return err
	}
	if !time.Now().Before(due) {
		return fmt.Errorf("replacement launched after deadline %s", due)
	}
	if err := awaitRestoreFor(ctx, time.Until(due), "replacement saw timeout state", func(call context.Context) error {
		resp, err := cell.workflow.DescribeActivityExecution(call, desc)
		info := resp.GetInfo()
		if first != nil {
			if err != nil || info.GetRunId() != desc.RunId || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_STARTED || info.GetAttempt() != 1 || !proto.Equal(info.GetLastStartedTime(), first.StartedTime) || !proto.Equal(info.GetScheduleTime(), original.Info.ScheduleTime) || !proto.Equal(info.GetLastHeartbeatTime(), original.Info.LastHeartbeatTime) || !proto.Equal(info.GetHeartbeatDetails(), checkpoint) || info.GetLastFailure() != nil || resp.GetOutcome() != nil {
				return fmt.Errorf("replacement lost active budget attempt %v: %v", resp, err)
			}
			return nil
		}
		if err != nil || info.GetRunId() != desc.RunId || info.GetAttempt() != 2 || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_SCHEDULED || !info.GetNextAttemptScheduleTime().AsTime().Equal(due) || info.GetCurrentRetryInterval().AsDuration() != delay || !proto.Equal(info.GetLastFailure(), prior) || !proto.Equal(info.GetHeartbeatDetails(), checkpoint) || resp.GetOutcome() != nil {
			return fmt.Errorf("replacement lost timeout backoff: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := checkHistoryBinary(cell, to); err != nil {
		return err
	}
	after, err := standaloneRows(ctx, "global_active", run)
	if err != nil || after != before || !time.Now().Before(due) {
		return fmt.Errorf("timeout backoff mutated or deadline missed: %v", err)
	}
	if first != nil {
		fmt.Printf("budget-takeover=%s owner=%s->%s attempt=1 persisted=unchanged before-timeout=true\n", kind, owner, next)
	} else {
		fmt.Printf("timeout-takeover=%s owner=%s->%s persisted=unchanged deadline=preserved\n", kind, owner, next)
	}
	return nil
}

func checkHistoryBinary(cell *restoreCluster, binary string) error {
	want, err := os.Stat(binary)
	if err != nil {
		return err
	}
	got, err := os.Stat(fmt.Sprintf("/proc/%d/exe", cell.peers[0].Process.Pid))
	if err != nil || !os.SameFile(got, want) {
		return fmt.Errorf("unexpected History executable: %v", err)
	}
	return nil
}
