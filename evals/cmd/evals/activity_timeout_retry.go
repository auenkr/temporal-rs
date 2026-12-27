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
	budget := os.Getenv("TIMEOUT_BUDGET") == "true"
	window := 6 * time.Second
	delay := 10 * time.Second
	if owner != "" && budget {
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
		req.HeartbeatTimeout = durationpb.New(window)
		checkpoint = &common.Payloads{Payloads: []*common.Payload{{Data: []byte("checkpoint")}}}
	}
	if budget {
		req.ScheduleToCloseTimeout = durationpb.New(window + 8*time.Second)
		if checkpoint != nil {
			req.StartToCloseTimeout = durationpb.New(window + 6*time.Second)
		}
	}
	var first *wf.PollActivityTaskQueueResponse
	if err := awaitRestore(ctx, "eager timeout attempt", func(call context.Context) error {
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
		_, err := client.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: first.TaskToken, Identity: req.Identity, Details: checkpoint})
		if err != nil {
			return err
		}
		beat, err := client.DescribeActivityExecution(ctx, desc)
		if err != nil || beat.GetInfo().GetTotalHeartbeatCount() != 1 || !proto.Equal(beat.GetInfo().GetHeartbeatDetails(), checkpoint) {
			return fmt.Errorf("checkpoint: %v", err)
		}
		base = beat.Info.LastHeartbeatTime.AsTime()
	}
	prior := &failure.Failure{Message: fmt.Sprintf("activity %s timeout", kind), FailureInfo: &failure.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failure.TimeoutFailureInfo{TimeoutType: kind}}}
	if budget {
		prior.GetTimeoutFailureInfo().LastHeartbeatDetails = checkpoint
		if owner != "" {
			if err := swapTimeoutOwner(ctx, cell, owner, desc, prior, checkpoint, base.Add(window), delay, first); err != nil {
				return err
			}
		}
		return timeoutBudget(ctx, cell, req, desc, first, prior, base.Add(window))
	}
	var due time.Time
	if err := awaitRestoreFor(ctx, 24*time.Second, "timeout backoff", func(call context.Context) error {
		resp, err := client.DescribeActivityExecution(call, desc)
		info := resp.GetInfo()
		due = info.GetNextAttemptScheduleTime().AsTime()
		end := info.GetLastAttemptCompleteTime().AsTime()
		if err != nil || info.GetAttempt() != 2 || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_SCHEDULED || info.GetCurrentRetryInterval().AsDuration() != delay || !due.Equal(end.Add(delay)) || end.Before(base.Add(window-time.Millisecond)) || !proto.Equal(info.GetLastFailure(), prior) || resp.GetOutcome() != nil {
			return fmt.Errorf("backoff attempt=%d state=%s last=%v due=%s: %v", info.GetAttempt(), info.GetRunState(), info.GetLastFailure(), due, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if owner != "" {
		if err := swapTimeoutOwner(ctx, cell, owner, desc, prior, checkpoint, due, delay, nil); err != nil {
			return err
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
	want := proto.Clone(prior).(*failure.Failure)
	want.Cause = prior
	want.GetTimeoutFailureInfo().LastHeartbeatDetails = checkpoint
	if err := awaitRestoreFor(ctx, 24*time.Second, "retry exhaustion", func(call context.Context) error {
		final, err := client.DescribeActivityExecution(call, desc)
		info := final.GetInfo()
		if err != nil || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_TIMED_OUT || info.GetAttempt() != 2 || info.GetCloseTime().AsTime().Before(second.StartedTime.AsTime().Add(window-time.Millisecond)) || final.GetOutcome().GetRetryState() != enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || !proto.Equal(final.GetOutcome().GetFailure(), want) || !proto.Equal(info.GetLastFailure(), want) {
			return fmt.Errorf("exhaustion status=%s outcome=%v last=%v: %v", info.GetStatus(), final.GetOutcome(), info.GetLastFailure(), err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := stale(second.TaskToken); err != nil {
		return err
	}
	quiet, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	timer := time.AfterFunc(5*time.Second, stop)
	defer timer.Stop()
	for quiet.Err() == nil {
		extra, err := client.PollActivityTaskQueue(quiet, poll)
		if len(extra.GetTaskToken()) != 0 || (err != nil && !(quiet.Err() == context.Canceled && status.Code(err) == codes.Canceled)) {
			return fmt.Errorf("duplicate delivery or poll error: %v", err)
		}
	}
	if ctx.Err() != nil || quiet.Err() != context.Canceled {
		return fmt.Errorf("duplicate observation interrupted")
	}
	fmt.Printf("timeout-retry=%s stamp=2 exhausted=MaximumAttemptsReached stale=NotFound duplicate=0\n", kind)
	return nil
}

func swapTimeoutOwner(ctx context.Context, cell *restoreCluster, owner string, desc *wf.DescribeActivityExecutionRequest, prior *failure.Failure, checkpoint *common.Payloads, due time.Time, delay time.Duration, first *wf.PollActivityTaskQueueResponse) error {
	kind := prior.GetTimeoutFailureInfo().GetTimeoutType()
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
	from, to := os.Getenv("GO_SERVER"), os.Getenv("RUST_SERVER")
	next := "history"
	if owner == "history" {
		from, to = to, from
		next = "go"
	}
	checkBinary := func(binary string) error {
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
	if err := checkBinary(from); err != nil {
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
	cell.peers[0], err = cell.launch(ctx, to, "timeout-retry-"+kind.String(), "history")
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
	if err := checkBinary(to); err != nil {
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
