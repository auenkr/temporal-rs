package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	activitypb "go.temporal.io/api/activity/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	taskqueue "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	serverenums "go.temporal.io/server/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	tokens "go.temporal.io/server/api/token/v1"
	activity "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/payload"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func retryStamp(ctx context.Context, db *workerCluster, run uuid.UUID, due time.Time, stamp, started int32) error {
	return checkAttempt(ctx, db, run, due, 2, stamp, started)
}

func checkAttempt(ctx context.Context, db *workerCluster, run uuid.UUID, due time.Time, count, stamp, started int32) error {
	row, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM chasm_node_maps WHERE run_id=decode('%x','hex') AND chasm_path=convert_to('LastAttempt','UTF8')`, run[:]))
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(row)
	if err != nil {
		return err
	}
	var attempt activity.ActivityAttemptState
	if err := proto.Unmarshal(data, &attempt); err != nil || attempt.Count != count || attempt.Stamp != stamp || attempt.StartedStamp != started {
		return fmt.Errorf("stored retry attempt %v: %v", &attempt, err)
	}
	if (attempt.DispatchTime == nil) != due.IsZero() || (!due.IsZero() && !attempt.DispatchTime.AsTime().Equal(due)) {
		return fmt.Errorf("dispatch time %v, want %s", attempt.DispatchTime, due)
	}
	if count == 1 && (attempt.CurrentRetryInterval != nil || attempt.CurrentRetryIntervalSource != 0) {
		return fmt.Errorf("reset retained backoff: %v", &attempt)
	}
	fmt.Printf("durable retry count=%d stamp=%d started=%d dispatch=%s\n", attempt.Count, attempt.Stamp, attempt.StartedStamp, due)
	return nil
}

func duplicateRetryTimer(ctx context.Context, db *workerCluster, run uuid.UUID) error {
	rows, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM timer_tasks WHERE position(convert_to('%s','UTF8') IN data)>0`, run))
	if err != nil {
		return err
	}
	var original []byte
	var timer persistence.TimerTaskInfo
	for _, row := range strings.Fields(rows) {
		data, err := hex.DecodeString(row)
		if err != nil {
			return err
		}
		var candidate persistence.TimerTaskInfo
		if err := proto.Unmarshal(data, &candidate); err != nil {
			return err
		}
		if candidate.TaskType != serverenums.TASK_TYPE_CHASM || candidate.RunId != run.String() {
			continue
		}
		var dispatch activity.ActivityDispatchTask
		if err := proto.Unmarshal(candidate.GetChasmTaskInfo().GetData().GetData(), &dispatch); err != nil || dispatch.Stamp != 2 || dispatch.DispatchReason != activity.DISPATCH_REASON_RETRY || original != nil {
			return fmt.Errorf("unexpected retry timer %v: %v", &candidate, err)
		}
		original = data
	}
	if original == nil {
		return fmt.Errorf("no persisted dispatch timer for %s", run)
	}
	if err := proto.Unmarshal(original, &timer); err != nil {
		return err
	}
	timer.VisibilityTime = timestamppb.New(timer.VisibilityTime.AsTime().Add(2 * time.Second))
	duplicate, err := proto.Marshal(&timer)
	if err != nil {
		return err
	}
	result, err := db.sql(ctx, fmt.Sprintf(`WITH copied AS (INSERT INTO timer_tasks (shard_id,visibility_timestamp,task_id,data,data_encoding)
SELECT shard_id,visibility_timestamp+interval '2 seconds',task_id,decode('%x','hex'),data_encoding FROM timer_tasks WHERE data=decode('%x','hex') RETURNING task_id) SELECT count(*) FROM copied`, duplicate, original))
	if err != nil || result != "1" {
		return fmt.Errorf("duplicate timer copied=%s: %v", result, err)
	}
	fmt.Printf("retry timer %d duplicate scheduled at %s\n", timer.TaskId, timer.VisibilityTime.AsTime())
	return nil
}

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
	returnCanceled := os.Getenv("RETRY_CANCEL_RETURN") == "true"
	pauseReturn := os.Getenv("RETRY_PAUSE_RETURN") == "true"
	if pauseReturn && os.Getenv("RETRY_OUTCOME") != "pause" {
		return fmt.Errorf("pause return requires paused retry")
	}
	if returnCanceled || pauseReturn {
		delay = 80 * time.Second
	}
	req := &wf.StartActivityExecutionRequest{
		Namespace: name, ActivityId: uuid.NewString(), RequestId: uuid.NewString(), Identity: "retry-worker",
		ActivityType: &common.ActivityType{Name: "retry"}, TaskQueue: queue, RequestEagerExecution: true,
		ScheduleToCloseTimeout: durationpb.New(5 * time.Minute), StartToCloseTimeout: durationpb.New(2 * time.Minute),
		RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(delay), MaximumAttempts: 2},
	}
	outcome := os.Getenv("RETRY_OUTCOME")
	heartbeat := outcome == "heartbeat-exhaust"
	if strings.HasPrefix(outcome, "reset-timeout-") {
		req.StartToCloseTimeout = durationpb.New(25 * time.Second)
	} else if heartbeat || strings.HasPrefix(outcome, "reset-heartbeat-two-") {
		req.HeartbeatTimeout = durationpb.New(25 * time.Second)
	} else if strings.HasPrefix(outcome, "reset-heartbeat-") {
		req.RetryPolicy.MaximumAttempts = 1
		req.HeartbeatTimeout = durationpb.New(25 * time.Second)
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
	db := &workerCluster{restoreCluster: cell}
	desc := &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: req.ActivityId, RunId: first.ActivityRunId, IncludeLastFailure: true, IncludeOutcome: true}
	switch outcome {
	case "reset-terminate-retain", "reset-terminate-clear",
		"reset-retain", "reset-clear", "reset-success-retain", "reset-success-clear", "reset-cancel-retain", "reset-cancel-clear",
		"reset-timeout-retain", "reset-timeout-clear", "reset-heartbeat-retain", "reset-heartbeat-clear",
		"reset-heartbeat-two-retain", "reset-heartbeat-two-clear":
		return runningReset(ctx, cell, req, first, desc, outcome)
	}
	workerFailure := &failure.Failure{Message: "retry me", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Transient"}}}
	fail := func(token []byte) error {
		_, err := client.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: token, Identity: req.Identity, Failure: workerFailure})
		return err
	}
	cause := workerFailure
	if heartbeat {
		cause = &failure.Failure{Message: "activity Heartbeat timeout", FailureInfo: &failure.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failure.TimeoutFailureInfo{TimeoutType: enums.TIMEOUT_TYPE_HEARTBEAT}}}
	} else if err := fail(first.TaskToken); err != nil {
		return fmt.Errorf("retryable failure: %w", err)
	}
	var due time.Time
	stamp := int32(2)
	scheduledRetry := func(call context.Context) error {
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
		return retryStamp(call, db, run, due, stamp, 1)
	}
	backoff := scheduledRetry
	if heartbeat {
		expiry := first.StartedTime.AsTime().Add(req.HeartbeatTimeout.AsDuration())
		if err := awaitRestoreFor(ctx, time.Until(expiry)+20*time.Second, "heartbeat backoff", backoff); err != nil {
			return err
		}
		if due.Before(expiry.Add(delay)) {
			return fmt.Errorf("early heartbeat retry %s for expiry %s", due, expiry)
		}
	} else if err := backoff(ctx); err != nil {
		return err
	}
	early := outcome == "early"
	options := outcome == "paused-options"
	keep := outcome == "reset-keep" || options
	pausedStamp := int32(3)
	var update *wf.UpdateActivityExecutionOptionsRequest
	var applied *wf.UpdateActivityExecutionOptionsResponse
	pausedReset := keep || outcome == "reset-resume"
	paused := early || outcome == "pause" || pausedReset
	pause := &wf.PauseActivityExecutionRequest{Namespace: name, ActivityId: req.ActivityId, RunId: first.ActivityRunId, Identity: "operator", Reason: "hold retry", RequestId: uuid.NewString()}
	if paused {
		if _, err := client.PauseActivityExecution(ctx, pause); err != nil {
			return fmt.Errorf("pause retry: %w", err)
		}
		backoff = func(call context.Context) error {
			resp, err := client.DescribeActivityExecution(call, desc)
			info := resp.GetInfo()
			if err != nil || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_PAUSED || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_PAUSED || info.GetAttempt() != 2 || info.GetCurrentRetryInterval() != nil || info.GetNextAttemptScheduleTime() != nil || !proto.Equal(info.GetLastFailure(), cause) || resp.GetOutcome() != nil {
				return fmt.Errorf("paused retry %v: %v", resp, err)
			}
			return retryStamp(call, db, run, due, pausedStamp, 1)
		}
		if err := backoff(ctx); err != nil {
			return err
		}
	}
	if options {
		update = &wf.UpdateActivityExecutionOptionsRequest{
			Namespace: name, ActivityId: req.ActivityId, RunId: first.ActivityRunId, Identity: "operator", RequestId: uuid.NewString(),
			ActivityOptions: &activitypb.ActivityOptions{TaskQueue: &taskqueue.TaskQueue{Name: uuid.NewString()}, Priority: &common.Priority{PriorityKey: 2}},
			UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"task_queue.name", "priority.priority_key"}},
		}
		var err error
		applied, err = client.UpdateActivityExecutionOptions(ctx, update)
		got := applied.GetActivityOptions()
		if err != nil || got.GetTaskQueue().GetName() != update.ActivityOptions.TaskQueue.Name || got.GetPriority().GetPriorityKey() != 2 || got.GetRetryPolicy().GetMaximumAttempts() != 2 || !proto.Equal(got.GetStartToCloseTimeout(), req.StartToCloseTimeout) {
			return fmt.Errorf("paused update %v: %v", applied, err)
		}
		pausedStamp++
		if err := backoff(ctx); err != nil {
			return err
		}
	}
	rows, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	if err := stopRestoreServer(cell.peers[0]); err != nil {
		return err
	}
	cell.peers[0] = nil
	if err := duplicateRetryTimer(ctx, db, run); err != nil {
		return err
	}
	if err := launchRetryHistory(ctx, cell); err != nil {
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
	if options {
		replay := proto.Clone(update).(*wf.UpdateActivityExecutionOptionsRequest)
		replay.ActivityOptions.TaskQueue.Name = uuid.NewString()
		got, err := client.UpdateActivityExecutionOptions(ctx, replay)
		if err != nil || !proto.Equal(got, applied) {
			return fmt.Errorf("option replay changed response %v want %v: %v", got, applied, err)
		}
		if err := backoff(ctx); err != nil {
			return err
		}
		poll.TaskQueue = applied.ActivityOptions.TaskQueue
	}
	if outcome == "reset" || pausedReset {
		reset := &wf.ResetActivityExecutionRequest{Namespace: name, ActivityId: req.ActivityId, RunId: first.ActivityRunId, Identity: "operator", RequestId: uuid.NewString(), KeepPaused: keep}
		before := time.Now()
		if _, err := client.ResetActivityExecution(ctx, reset); err != nil {
			return fmt.Errorf("reset backoff: %w", err)
		}
		ack := time.Now()
		if _, err := client.ResetActivityExecution(ctx, reset); err != nil {
			return fmt.Errorf("reset replay: %w", err)
		}
		if !time.Now().Before(due) {
			return fmt.Errorf("reset missed original deadline %s", due)
		}
		stamp = 3
		if pausedReset {
			stamp = pausedStamp + 1
		}
		deadline := due
		if keep {
			checkHeld := func() error {
				resp, err := client.DescribeActivityExecution(ctx, desc)
				info := resp.GetInfo()
				if err != nil || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_PAUSED || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_PAUSED || info.GetAttempt() != 1 || info.GetCurrentRetryInterval() != nil || info.GetNextAttemptScheduleTime() != nil || !proto.Equal(info.GetLastFailure(), cause) || resp.GetOutcome() != nil {
					return fmt.Errorf("reset held %v: %v", resp, err)
				}
				return checkAttempt(ctx, db, run, time.Time{}, 1, stamp, 1)
			}
			if err := checkHeld(); err != nil {
				return err
			}
			if err := quietRetry(ctx, client, poll, time.Until(due)+7*time.Second); err != nil {
				return err
			}
			if err := checkHeld(); err != nil {
				return err
			}
			resume := &wf.UnpauseActivityExecutionRequest{Namespace: name, ActivityId: req.ActivityId, RunId: first.ActivityRunId, Identity: pause.Identity, RequestId: uuid.NewString()}
			before = time.Now()
			if _, err := client.UnpauseActivityExecution(ctx, resume); err != nil {
				return fmt.Errorf("unpause after reset: %w", err)
			}
			ack = time.Now()
			if _, err := client.ResetActivityExecution(ctx, reset); err != nil {
				return fmt.Errorf("delayed reset replay: %w", err)
			}
			stamp++
			deadline = ack.Add(30 * time.Second)
		}
		pending, err := client.DescribeActivityExecution(ctx, desc)
		info := pending.GetInfo()
		if err != nil || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_SCHEDULED || info.GetAttempt() != 1 || info.GetCurrentRetryInterval() != nil || info.GetNextAttemptScheduleTime() != nil || !proto.Equal(info.GetLastFailure(), cause) || pending.GetOutcome() != nil {
			return fmt.Errorf("reset pending %v: %v", pending, err)
		}
		wait, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		fresh, err := client.PollActivityTaskQueue(wait, poll)
		if err != nil {
			return fmt.Errorf("reset poll before %s: %w", deadline, err)
		}
		dispatch := fresh.CurrentAttemptScheduledTime.AsTime()
		started := fresh.StartedTime.AsTime()
		var token tokens.Task
		if err := proto.Unmarshal(fresh.TaskToken, &token); err != nil || fresh.ActivityRunId != first.ActivityRunId || fresh.Attempt != 1 || token.ActivityAttemptStamp != stamp || dispatch.Before(before) || dispatch.After(ack) || started.Before(dispatch) || !started.Before(deadline) {
			return fmt.Errorf("reset delivery %v token %v reset=[%s,%s] due=%s: %v", fresh, &token, before, ack, due, err)
		}
		if err := checkAttempt(ctx, db, run, dispatch, 1, stamp, stamp); err != nil {
			return err
		}
		rows, err = standaloneRows(ctx, "global_active", run)
		if err != nil {
			return err
		}
		if err := stale(first.TaskToken, "activity not found for ID: "+req.ActivityId); err != nil {
			return err
		}
		if err := quietRetry(ctx, client, poll, max(5*time.Second, time.Until(due)+7*time.Second)); err != nil {
			return err
		}
		if err := stale(first.TaskToken, "activity not found for ID: "+req.ActivityId); err != nil {
			return err
		}
		result := &common.Payloads{Payloads: []*common.Payload{payload.EncodeString("reset completed")}}
		if _, err := client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: fresh.TaskToken, Identity: poll.Identity, Result: result}); err != nil {
			return fmt.Errorf("complete reset: %w", err)
		}
		closed, err := client.DescribeActivityExecution(ctx, desc)
		if err != nil || closed.GetInfo().GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_COMPLETED || closed.GetInfo().GetAttempt() != 1 || !proto.Equal(closed.GetOutcome().GetResult(), result) {
			return fmt.Errorf("reset completion %v: %v", closed, err)
		}
		if options {
			if stamp != 6 {
				return fmt.Errorf("unexpected resumed stamp %d", stamp)
			}
			fmt.Println("paused-options replay=unchanged reset=held resumed=1 stamp=6 completed=true")
		}
		fmt.Printf("reset dispatch=%s started=%s old due=%s no duplicate through %s\n", dispatch, started, due, time.Now())
		return checkAttempt(ctx, db, run, dispatch, 1, stamp, stamp)
	}
	if os.Getenv("RETRY_OUTCOME") == "cancel" {
		request := &wf.RequestCancelActivityExecutionRequest{Namespace: name, ActivityId: req.ActivityId, RunId: first.ActivityRunId, Identity: "operator", RequestId: uuid.NewString(), Reason: "stop <retry> & wait"}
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
		rows, err = standaloneRows(ctx, "global_active", run)
		if err != nil {
			return err
		}
		check := func() error {
			resp, err := client.DescribeActivityExecution(ctx, desc)
			info := resp.GetInfo()
			result := resp.GetOutcome().GetFailure()
			canceled := result.GetCanceledFailureInfo()
			want := &common.Payloads{Payloads: []*common.Payload{payload.EncodeString(request.Reason)}}
			if err != nil || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_CANCELED || info.GetAttempt() != 2 || info.GetCloseTime() == nil || !info.GetCloseTime().AsTime().Before(due) || info.GetCanceledReason() != request.Reason || !proto.Equal(info.GetLastFailure(), cause) || result.GetMessage() != "Activity canceled" || canceled.GetIdentity() != request.Identity || !proto.Equal(canceled.GetDetails(), want) {
				return fmt.Errorf("cancel outcome %v: %v", resp, err)
			}
			if !proto.Equal(info.GetCloseTime(), closed.GetInfo().GetCloseTime()) || !proto.Equal(resp.GetOutcome(), closed.GetOutcome()) {
				return fmt.Errorf("cancellation changed after replay: %v", resp)
			}
			if err := stale(first.TaskToken, "activity not found for ID: "+req.ActivityId); err != nil {
				return err
			}
			return retryStamp(ctx, db, run, due, 2, 1)
		}
		if err := check(); err != nil {
			return err
		}
		initial := os.Getenv("RESTORE_RUST_PEERS")
		if returnCanceled {
			if err := stopRestoreServer(cell.peers[0]); err != nil {
				return err
			}
			cell.peers[0] = nil
			binary := os.Getenv("GO_SERVER")
			if initial == "history" {
				binary = os.Getenv("RUST_SERVER")
			}
			cell.peers[0], err = cell.launch(ctx, binary, "retry-cancel-return", "history")
			if err != nil {
				return err
			}
			if err := awaitRestoreFor(ctx, time.Until(due), "return before canceled retry", func(call context.Context) error {
				resp, err := client.DescribeActivityExecution(call, desc)
				if err != nil || resp.GetInfo().GetRunId() != first.ActivityRunId || resp.GetInfo().GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_CANCELED || !proto.Equal(resp.GetOutcome(), closed.GetOutcome()) || !proto.Equal(resp.GetInfo().GetCloseTime(), closed.GetInfo().GetCloseTime()) {
					return fmt.Errorf("lost cancellation %v: %v", resp, err)
				}
				return nil
			}); err != nil {
				return err
			}
			want, err := os.Stat(binary)
			if err != nil {
				return err
			}
			got, err := os.Stat(fmt.Sprintf("/proc/%d/exe", cell.peers[0].Process.Pid))
			if err != nil || !os.SameFile(got, want) {
				return fmt.Errorf("unexpected returning History: %v", err)
			}
			if err := check(); err != nil {
				return err
			}
			if _, err := client.RequestCancelActivityExecution(ctx, request); err != nil {
				return fmt.Errorf("return cancellation replay: %w", err)
			}
			rows, err = standaloneRows(ctx, "global_active", run)
			if err != nil {
				return err
			}
			if err := check(); err != nil {
				return err
			}
			if !time.Now().Before(due) {
				return fmt.Errorf("missed canceled retry eligibility")
			}
		}
		if err := quietRetry(ctx, client, poll, time.Until(due)+7*time.Second); err != nil {
			return err
		}
		if err := check(); err != nil {
			return err
		}
		if returnCanceled {
			if time.Now().Before(due.Add(7 * time.Second)) {
				return fmt.Errorf("short canceled retry observation")
			}
			fmt.Printf("cancel-return=%s->%s->%s persisted=unchanged replay=stable delivery=0\n", initial, os.Getenv("RETRY_RESTART"), initial)
		}
		fmt.Printf("retry %s canceled before %s; both timers fenced through %s\n", run, due, time.Now())
		return nil
	}
	var resumed, acknowledged time.Time
	initial := os.Getenv("RESTORE_RUST_PEERS")
	if paused {
		if pauseReturn {
			binary := os.Getenv("GO_SERVER")
			if os.Getenv("RETRY_RESTART") == "history" {
				binary = os.Getenv("RUST_SERVER")
			}
			verifyOwner := func(path string) error {
				want, err := os.Stat(path)
				if err != nil {
					return err
				}
				got, err := os.Stat(fmt.Sprintf("/proc/%d/exe", cell.peers[0].Process.Pid))
				if err != nil || !os.SameFile(got, want) {
					return fmt.Errorf("unexpected paused History owner: %v", err)
				}
				return nil
			}
			if err := verifyOwner(binary); err != nil {
				return err
			}
			if err := stopRestoreServer(cell.peers[0]); err != nil {
				return err
			}
			cell.peers[0] = nil
			if err := retryStamp(ctx, db, run, due, 3, 1); err != nil {
				return err
			}
			returnBinary := os.Getenv("GO_SERVER")
			if initial == "history" {
				returnBinary = os.Getenv("RUST_SERVER")
			}
			cell.peers[0], err = cell.launch(ctx, returnBinary, "paused-return", "history")
			if err != nil {
				return err
			}
			if err := awaitRestoreFor(ctx, time.Until(due), "returned paused retry", backoff); err != nil {
				return err
			}
			if err := verifyOwner(returnBinary); err != nil {
				return err
			}
			if err := stale(first.TaskToken, "activity not found for ID: "+req.ActivityId); err != nil {
				return err
			}
		}
		if !time.Now().Before(due) {
			return fmt.Errorf("missed paused handoff deadline %s", due)
		}
		window := time.Until(due) + 7*time.Second
		if early {
			window = 3 * time.Second
		}
		if err := quietRetry(ctx, client, poll, window); err != nil {
			return err
		}
		if err := backoff(ctx); err != nil {
			return err
		}
		if pauseReturn && time.Now().Before(due.Add(7*time.Second)) {
			return fmt.Errorf("paused observation ended early")
		}
		resume := &wf.UnpauseActivityExecutionRequest{Namespace: name, ActivityId: req.ActivityId, RunId: first.ActivityRunId, Identity: pause.Identity, RequestId: uuid.NewString()}
		resumed = time.Now()
		if _, err := client.UnpauseActivityExecution(ctx, resume); err != nil {
			return fmt.Errorf("resume retry: %w", err)
		}
		acknowledged = time.Now()
		if _, err := client.PauseActivityExecution(ctx, pause); err != nil {
			return fmt.Errorf("delayed pause replay: %w", err)
		}
		if _, err := client.UnpauseActivityExecution(ctx, resume); err != nil {
			return fmt.Errorf("resume replay: %w", err)
		}
		stamp = 4
		if early {
			if err := scheduledRetry(ctx); err != nil {
				return fmt.Errorf("resumed backoff: %w", err)
			}
			fmt.Printf("retry resumed early at %s original due=%s\n", acknowledged, due)
		}
	}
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
	if early {
		if !second.CurrentAttemptScheduledTime.AsTime().Equal(due) {
			return fmt.Errorf("resume moved retry deadline from %s to %v", due, second.CurrentAttemptScheduledTime)
		}
	} else if paused {
		scheduled := second.CurrentAttemptScheduledTime.AsTime()
		if scheduled.Before(resumed) || scheduled.After(acknowledged) {
			return fmt.Errorf("resume dispatch %s outside RPC [%s,%s]", scheduled, resumed, acknowledged)
		}
		fmt.Printf("retry paused through due=%s resumed=%s scheduled=%s\n", due, resumed, scheduled)
		due = scheduled
	}
	if err := proto.Unmarshal(second.TaskToken, &token); err != nil || second.ActivityRunId != first.ActivityRunId || second.Attempt != 2 || token.ActivityAttemptStamp != stamp || second.StartedTime.AsTime().Before(due) {
		return fmt.Errorf("retry delivery %v token %v: %v", second, &token, err)
	}
	if err := retryStamp(ctx, db, run, due, stamp, stamp); err != nil {
		return err
	}
	rows, err = standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	if early {
		if err := quietRetry(ctx, client, poll, 5*time.Second); err != nil {
			return err
		}
	}
	token.ActivityAttemptStamp = stamp - 1
	wrong, err := proto.Marshal(&token)
	if err != nil {
		return err
	}
	if err := stale(wrong, "activity not found for ID: "+req.ActivityId); err != nil {
		return err
	}
	wantStatus := enums.ACTIVITY_EXECUTION_STATUS_FAILED
	if heartbeat {
		wantStatus = enums.ACTIVITY_EXECUTION_STATUS_TIMED_OUT
		cause.Cause = proto.Clone(cause).(*failure.Failure)
		expiry := second.StartedTime.AsTime().Add(req.HeartbeatTimeout.AsDuration())
		if err := awaitRestoreFor(ctx, time.Until(expiry)+20*time.Second, "heartbeat exhaustion", func(call context.Context) error {
			resp, err := client.DescribeActivityExecution(call, desc)
			if err != nil || resp.GetInfo().GetCloseTime().AsTime().Before(expiry) {
				return fmt.Errorf("expected close at or after %s: %v %v", expiry, resp, err)
			}
			return nil
		}); err != nil {
			return err
		}
	} else if err := fail(second.TaskToken); err != nil {
		return err
	}
	final, err := client.DescribeActivityExecution(ctx, desc)
	if err != nil || final.GetInfo().GetStatus() != wantStatus || final.GetInfo().GetAttempt() != 2 || final.GetOutcome().GetRetryState() != enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || !proto.Equal(final.GetOutcome().GetFailure(), cause) || (heartbeat && !proto.Equal(final.GetInfo().GetLastFailure(), cause)) {
		return fmt.Errorf("exhaustion %v: %v", final, err)
	}
	rows, err = standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	if err := stale(second.TaskToken, "activity not found for ID: "+req.ActivityId); err != nil {
		return err
	}
	if err := quietRetry(ctx, client, poll, 5*time.Second); err != nil {
		return err
	}
	after, err := standaloneRows(ctx, "global_active", run)
	if err != nil || rows != after {
		return fmt.Errorf("post-exhaustion CHASM changed: %v", err)
	}
	fmt.Printf("retry %s started=%s stamp=%d exhausted; stale tokens and duplicate poll fenced\n", run, second.StartedTime.AsTime(), stamp)
	if err := retryStamp(ctx, db, run, due, stamp, stamp); err != nil {
		return err
	}
	if pauseReturn {
		fmt.Printf("pause-return=%s->%s->%s premature=0 attempt=2 stamp=4 duplicate=0\n", initial, os.Getenv("RETRY_RESTART"), initial)
	}
	return nil
}

func launchRetryHistory(ctx context.Context, cell *restoreCluster) error {
	restart := os.Getenv("RETRY_RESTART")
	if restart == "" {
		restart = os.Getenv("RESTORE_RUST_PEERS")
	}
	fmt.Printf("retry ownership %s -> %s\n", os.Getenv("RESTORE_RUST_PEERS"), restart)
	binary := os.Getenv("GO_SERVER")
	if restart == "history" {
		binary = os.Getenv("RUST_SERVER")
	} else if restart != "go" {
		return fmt.Errorf("unknown restart owner %q", restart)
	}
	var err error
	cell.peers[0], err = cell.launch(ctx, binary, "retry-restart", "history")
	return err
}

func quietRetry(ctx context.Context, client wf.WorkflowServiceClient, poll *wf.PollActivityTaskQueueRequest, duration time.Duration) error {
	quiet, stop := context.WithTimeout(ctx, duration+25*time.Second)
	defer stop()
	window := time.AfterFunc(duration, stop)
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
	return nil
}
