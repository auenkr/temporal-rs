package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	errorpb "go.temporal.io/api/errordetails/v1"
	failure "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	serverenums "go.temporal.io/server/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	tokens "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm/lib/activity"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/payload"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func promotedTimeout(ctx context.Context, active, standby *restoreCluster, name, namespaceID string, held *failoverActivity, promote, failback func() error) error {
	interval := 20 * time.Second
	startTimeout := interval
	var heartbeat *durationpb.Duration
	renew := os.Getenv("FAILBACK_RENEWED_HEARTBEAT") == "true"
	cold := os.Getenv("FAILBACK_COLD_RENEWALS") == "true"
	if renew {
		interval = 30 * time.Second
		if cold {
			interval = 55 * time.Second
		}
		startTimeout = 2 * time.Minute
		heartbeat = durationpb.New(interval)
	}
	id := "promote-timeout-" + uuid.NewString()
	policy := &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 1}
	poll := proto.Clone(held.poll).(*wf.PollActivityTaskQueueRequest)
	if os.Getenv("FAILBACK_HEARTBEAT_RETRY") == "true" {
		policy.MaximumAttempts = 2
		policy.InitialInterval = durationpb.New(10 * time.Second)
		poll.Namespace, poll.TaskQueue.Name = name, id
	}
	start, err := active.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{
		Namespace: name, ActivityId: id, RequestId: uuid.NewString(), Identity: held.poll.Identity,
		ActivityType: &common.ActivityType{Name: "promotion"}, TaskQueue: poll.TaskQueue,
		HeartbeatTimeout: heartbeat, StartToCloseTimeout: durationpb.New(startTimeout), ScheduleToCloseTimeout: durationpb.New(5 * time.Minute),
		RetryPolicy: policy, RequestEagerExecution: true,
	})
	task := start.GetEagerActivityTask()
	if err != nil || task.GetActivityId() != id || task.GetActivityRunId() != start.GetRunId() || task.GetAttempt() != 1 || task.GetStartedTime() == nil || len(task.GetTaskToken()) == 0 {
		return fmt.Errorf("invalid eager start %v: %v", start, err)
	}
	run := uuid.MustParse(start.RunId)
	due := task.StartedTime.AsTime().Add(interval)
	visibility := due.Add(time.Millisecond).Truncate(time.Millisecond)
	query := &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: start.RunId, IncludeOutcome: true}
	if err := awaitRestore(ctx, "replicated running attempt", func(ctx context.Context) error {
		desc, err := standby.workflow.DescribeActivityExecution(ctx, query)
		info := desc.GetInfo()
		if err != nil || info.GetRunId() != start.RunId || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || !proto.Equal(info.GetLastStartedTime(), task.StartedTime) || desc.GetOutcome() != nil {
			return fmt.Errorf("standby start %v: %v", desc, err)
		}
		return nil
	}); err != nil {
		return err
	}
	db := workerCluster{restoreCluster: standby}
	pendingTimer := func() (string, error) {
		rows, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM timer_tasks WHERE position(convert_to('%s','UTF8') IN data)>0`, run))
		if err != nil {
			return "", err
		}
		matched := 0
		var timerHex string
		for _, row := range strings.Fields(rows) {
			data, err := hex.DecodeString(row)
			if err != nil {
				return "", err
			}
			var timer persistence.TimerTaskInfo
			if err := proto.Unmarshal(data, &timer); err != nil {
				return "", err
			}
			fmt.Printf("passive timer %v due=%s\n", &timer, due)
			if timer.TaskType == serverenums.TASK_TYPE_CHASM_PURE && timer.GetChasmTaskInfo().GetArchetypeId() == activity.ArchetypeID && timer.NamespaceId == namespaceID && timer.WorkflowId == id && timer.RunId == start.RunId && timer.VisibilityTime.AsTime().Equal(visibility) {
				matched++
				timerHex = row
			}
		}
		if matched != 1 {
			return "", fmt.Errorf("expected one passive pure timer for %s at %s, got %d", run, due, matched)
		}
		return timerHex, nil
	}
	timerHex, err := pendingTimer()
	if err != nil {
		return err
	}
	overdue := os.Getenv("FAILBACK_OVERDUE") == "true"
	original := due
	var details *common.Payloads
	var recorded time.Time
	var offsets []time.Duration
	if os.Getenv("FAILBACK_REPEATED_HEARTBEAT") == "true" {
		offsets = []time.Duration{9 * time.Second, 18 * time.Second}
	} else if renew {
		offsets = []time.Duration{12 * time.Second}
	}
	var superseded []time.Time
	var staleTimers []string
	for index, offset := range offsets {
		superseded = append(superseded, due)
		staleTimers = append(staleTimers, timerHex)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(task.StartedTime.AsTime().Add(offset))):
		}
		details = &common.Payloads{Payloads: []*common.Payload{{Data: []byte(fmt.Sprintf("renew-%d-%s", index+1, start.RunId))}}}
		if _, err := active.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: task.TaskToken, Identity: held.poll.Identity, Details: details}); err != nil {
			return err
		}
		query.IncludeHeartbeatDetails = true
		source, err := active.workflow.DescribeActivityExecution(ctx, query)
		beat := source.GetInfo().GetLastHeartbeatTime()
		if err != nil || beat == nil || !beat.AsTime().After(recorded) || !beat.AsTime().Before(original) || int(source.GetInfo().GetTotalHeartbeatCount()) != index+1 || !proto.Equal(source.GetInfo().GetHeartbeatDetails(), details) {
			return fmt.Errorf("invalid renewal %v: %v", source, err)
		}
		recorded = beat.AsTime()
		due = recorded.Add(interval)
		if err := awaitRestore(ctx, "replicated heartbeat before promotion", func(ctx context.Context) error {
			desc, err := standby.workflow.DescribeActivityExecution(ctx, query)
			i := desc.GetInfo()
			if err != nil || i.GetAttempt() != 1 || i.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || int(i.GetTotalHeartbeatCount()) != index+1 || !proto.Equal(i.GetLastHeartbeatTime(), beat) || !proto.Equal(i.GetHeartbeatDetails(), details) || desc.GetOutcome() != nil {
				return fmt.Errorf("invalid replicated renewal %v: %v", desc, err)
			}
			return nil
		}); err != nil {
			return err
		}
		for n, stale := range staleTimers {
			if count, err := db.sql(ctx, fmt.Sprintf(`SELECT count(*) FROM timer_tasks WHERE data=decode('%s','hex')`, stale)); err != nil || count != "1" {
				return fmt.Errorf("superseded timer %d count %q: %v", n, count, err)
			}
		}
		root, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(metadata,'hex') FROM chasm_node_maps WHERE run_id=decode('%x','hex') AND chasm_path=''::bytea`, run[:]))
		if err != nil {
			return err
		}
		data, err := hex.DecodeString(root)
		if err != nil {
			return err
		}
		var metadata persistence.ChasmNodeMetadata
		if err := proto.Unmarshal(data, &metadata); err != nil {
			return err
		}
		timers := metadata.GetComponentAttributes().GetPureTasks()
		if len(timers) == 0 || timers[0].GetPhysicalTaskStatus() != 1 || timers[0].GetScheduledTime().AsTime().Before(due) || !timers[0].GetScheduledTime().AsTime().Before(task.StartedTime.AsTime().Add(startTimeout)) {
			return fmt.Errorf("missing renewed logical timer %v", timers)
		}
		due = timers[0].ScheduledTime.AsTime()
		visibility = due.Add(time.Millisecond).Truncate(time.Millisecond)
		timerHex, err = pendingTimer()
		if err != nil {
			return err
		}
		fmt.Printf("renewed run=%s count=%d original=%s recorded=%s due=%s\n", run, index+1, original, beat.AsTime(), due)
	}
	receiver := os.Getenv("FAILBACK_REVERSE_RECEIVER")
	if cold && receiver == "" {
		if len(staleTimers) != 2 || len(standby.peers) != 2 || os.Getenv("GITHUB_ACTIONS") != "true" {
			return fmt.Errorf("cold renewal requires two replicated checkpoints and isolated standby History")
		}
		before, err := standaloneRows(ctx, "global_"+standby.name, run)
		if err != nil {
			return err
		}
		impl := "go"
		if os.Getenv("RESTORE_RUST_PEERS") == "receiver" {
			impl = "rust"
		}
		timerRows := func() (string, error) {
			return db.sql(ctx, fmt.Sprintf(`SELECT shard_id,visibility_timestamp,task_id,data_encoding,encode(data,'hex') FROM timer_tasks WHERE position(convert_to('%s','UTF8') IN data)>0 ORDER BY shard_id,visibility_timestamp,task_id`, run))
		}
		timers, err := timerRows()
		if err != nil || timers == "" {
			return fmt.Errorf("missing pre-restart timer rows: %v", err)
		}
		next := impl
		if os.Getenv("FAILBACK_SWAP_RENEWALS") == "true" {
			if impl == "go" {
				next = "rust"
			} else {
				next = "go"
			}
		}
		if err := replacePromotedHistory(ctx, standby, impl, next, "history-cold-renewals"); err != nil {
			return err
		}
		if err := awaitRestore(ctx, "cold checkpoint readable before promotion", func(ctx context.Context) error {
			desc, err := standby.workflow.DescribeActivityExecution(ctx, query)
			info := desc.GetInfo()
			if err != nil || info.GetRunId() != start.RunId || info.GetAttempt() != 1 || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || info.GetTotalHeartbeatCount() != 2 || !proto.Equal(info.GetHeartbeatDetails(), details) || !info.GetLastHeartbeatTime().AsTime().Equal(recorded) || info.GetCloseTime() != nil || desc.GetOutcome() != nil {
				return fmt.Errorf("cold checkpoint mismatch %v: %v", desc, err)
			}
			return nil
		}); err != nil {
			return err
		}
		if current, err := standaloneRows(ctx, "global_"+standby.name, run); err != nil || current != before {
			return fmt.Errorf("cold restart changed CHASM or record version: %v", err)
		}
		if current, err := timerRows(); err != nil || current != timers {
			return fmt.Errorf("cold restart changed physical timer rows: %v", err)
		}
		if current, err := pendingTimer(); err != nil || current != timerHex {
			return fmt.Errorf("cold restart changed final timer: %v", err)
		}
		for index, stale := range staleTimers {
			if count, err := db.sql(ctx, fmt.Sprintf(`SELECT count(*) FROM timer_tasks WHERE data=decode('%s','hex')`, stale)); err != nil || count != "1" {
				return fmt.Errorf("cold superseded timer %d count %q: %v", index, count, err)
			}
		}
		fmt.Printf("cold renewal impl=%s->%s run=%s count=2 checkpoint=%s timers=3 rows=unchanged\n", impl, next, run, recorded)
	}
	if overdue {
		before := map[*restoreCluster]string{}
		for _, cell := range []*restoreCluster{active, standby} {
			before[cell], err = standaloneRows(ctx, "global_"+cell.name, run)
			if err != nil {
				return err
			}
		}
		if !time.Now().Before(due) {
			return fmt.Errorf("missed passive baseline before %s", due)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(due.Add(5 * time.Second))):
		}
		for cell, previous := range before {
			desc, err := cell.workflow.DescribeActivityExecution(ctx, query)
			info := desc.GetInfo()
			if err != nil || info.GetRunId() != start.RunId || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || info.GetCloseTime() != nil || desc.GetOutcome() != nil {
				return fmt.Errorf("premature close on %s: %v: %v", cell.name, desc, err)
			}
			if current, err := standaloneRows(ctx, "global_"+cell.name, run); err != nil || current != previous {
				return fmt.Errorf("overdue rows changed on %s: %v", cell.name, err)
			}
			fmt.Printf("overdue run=%s cell=%s running unchanged after %s\n", run, cell.name, time.Since(due))
		}
	}
	promotion := time.Now()
	if err := promote(); err != nil {
		return err
	}
	if receiver != "" {
		if err := restartHeartbeatReceiver(ctx, active, standby, receiver, query, details, recorded, original); err != nil {
			return err
		}
	}
	if !overdue && !time.Now().Before(original) {
		return fmt.Errorf("promotion missed deadline %s", original)
	}
	want := &failure.Failure{Message: "activity StartToClose timeout", FailureInfo: &failure.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failure.TimeoutFailureInfo{TimeoutType: enums.TIMEOUT_TYPE_START_TO_CLOSE}}}
	transition := int64(2)
	if renew {
		transition += int64(len(offsets))
		want.Message = "activity Heartbeat timeout"
		want.GetTimeoutFailureInfo().TimeoutType = enums.TIMEOUT_TYPE_HEARTBEAT
		want.GetTimeoutFailureInfo().LastHeartbeatDetails = details
	}
	for n, stale := range superseded {
		next := due
		if n+1 < len(superseded) {
			next = superseded[n+1]
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(stale.Add(5 * time.Second))):
		}
		desc, err := standby.workflow.DescribeActivityExecution(ctx, query)
		i := desc.GetInfo()
		if err != nil || !time.Now().Before(next) || i.GetAttempt() != 1 || i.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || int(i.GetTotalHeartbeatCount()) != len(offsets) || !proto.Equal(i.GetHeartbeatDetails(), details) || !i.GetLastHeartbeatTime().AsTime().Equal(recorded) || i.GetCloseTime() != nil || desc.GetOutcome() != nil {
			return fmt.Errorf("renewed attempt after stale wake %v: %v", desc, err)
		}
		fmt.Printf("renewed attempt still running run=%s after deadline %d by %s count=%d\n", run, n, time.Since(stale), len(offsets))
	}
	if policy.MaximumAttempts == 2 {
		return promotedHeartbeatRetry(ctx, &db, active, query, poll, due, want, policy.InitialInterval.AsDuration(), failback)
	}
	var timeoutClose time.Time
	check := func(ctx context.Context) error {
		desc, err := standby.workflow.DescribeActivityExecution(ctx, query)
		info, outcome := desc.GetInfo(), desc.GetOutcome()
		if err != nil || info.GetRunId() != start.RunId || info.GetAttempt() != 1 || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_TIMED_OUT || info.GetCloseTime().AsTime().Before(due) || info.GetCloseTime().AsTime().Before(promotion) || outcome.GetRetryState() != enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || !proto.Equal(outcome.GetFailure(), want) {
			return fmt.Errorf("promoted outcome %v: %v", desc, err)
		}
		if !timeoutClose.IsZero() && !info.CloseTime.AsTime().Equal(timeoutClose) {
			return fmt.Errorf("timeout close time changed from %s to %s", timeoutClose, info.CloseTime.AsTime())
		}
		timeoutClose = info.CloseTime.AsTime()
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(metadata,'hex') FROM chasm_node_maps WHERE run_id=decode('%x','hex') AND chasm_path=convert_to('Outcome','UTF8')`, run[:]))
		if err != nil {
			return err
		}
		data, err := hex.DecodeString(row)
		if err != nil {
			return err
		}
		var metadata persistence.ChasmNodeMetadata
		if err := proto.Unmarshal(data, &metadata); err != nil || metadata.GetLastUpdateVersionedTransition().GetNamespaceFailoverVersion() != 2 || metadata.GetLastUpdateVersionedTransition().GetTransitionCount() != transition {
			return fmt.Errorf("wrong timeout owner %v: %v", &metadata, err)
		}
		fmt.Printf("promoted timeout run=%s due=%s closed=%s transition=%v retry=%s\n", run, due, info.CloseTime.AsTime(), metadata.LastUpdateVersionedTransition, outcome.RetryState)
		return nil
	}
	if err := awaitRestore(ctx, "promoted timeout persisted", check); err != nil || (!overdue && !renew) {
		return err
	}
	closed, err := standaloneRows(ctx, "global_"+standby.name, run)
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(12 * time.Second):
	}
	if err := check(ctx); err != nil {
		return err
	}
	if current, err := standaloneRows(ctx, "global_"+standby.name, run); err != nil || closed != current {
		return fmt.Errorf("duplicate timeout write for %s: %v", run, err)
	}
	fmt.Printf("overdue run=%s single outcome stable for 12s\n", run)
	return nil
}

func replacePromotedHistory(ctx context.Context, standby *restoreCluster, impl, next, label string) error {
	old := standby.peers[0]
	if _, err := verifiedExecutable(old.Process.Pid, impl); err != nil {
		return err
	}
	if err := old.Process.Kill(); err != nil {
		return err
	}
	standby.peers[0] = nil
	if err := old.Wait(); err == nil || old.ProcessState.Success() {
		return fmt.Errorf("standby History did not crash")
	}
	restarted, err := standby.launch(ctx, os.Getenv(strings.ToUpper(next)+"_SERVER"), label, "history")
	if err != nil {
		return err
	}
	standby.peers[0] = restarted
	if restarted.Process.Pid == old.Process.Pid {
		return fmt.Errorf("unchanged standby History PID")
	}
	fmt.Printf("%s impl=%s->%s pid=%d->%d\n", label, impl, next, old.Process.Pid, restarted.Process.Pid)
	_, err = verifiedExecutable(restarted.Process.Pid, next)
	return err
}

func promotedHeartbeatRetry(ctx context.Context, db *workerCluster, source *restoreCluster, query *wf.DescribeActivityExecutionRequest, poll *wf.PollActivityTaskQueueRequest, due time.Time, want *failure.Failure, delay time.Duration, failback func() error) error {
	client := db.restoreCluster.workflow
	run := uuid.MustParse(query.RunId)
	requestData, err := db.sql(ctx, fmt.Sprintf(`SELECT data_encoding,coalesce(octet_length(data),-1) FROM chasm_node_maps WHERE run_id=decode('%x','hex') AND chasm_path=convert_to('RequestData','UTF8')`, run[:]))
	if err != nil || requestData == "" {
		return fmt.Errorf("missing request data row: %v", err)
	}
	fmt.Printf("promoted retry RequestData encoding|bytes=%s (-1 means NULL)\n", requestData)
	query.IncludeLastFailure = true
	details := want.GetTimeoutFailureInfo().LastHeartbeatDetails
	want.GetTimeoutFailureInfo().LastHeartbeatDetails = nil
	var dispatch time.Time
	if err := awaitRestore(ctx, "promoted heartbeat backoff", func(call context.Context) error {
		desc, err := client.DescribeActivityExecution(call, query)
		info := desc.GetInfo()
		if err != nil || info.GetRunId() != query.RunId || info.GetAttempt() != 2 || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_SCHEDULED || info.GetCurrentRetryInterval().AsDuration() != delay || !proto.Equal(info.GetLastFailure(), want) || !proto.Equal(info.GetHeartbeatDetails(), details) || info.GetTotalHeartbeatCount() != 2 || desc.GetOutcome() != nil {
			return fmt.Errorf("retry state %v: %v", desc, err)
		}
		dispatch = info.GetNextAttemptScheduleTime().AsTime()
		if info.LastAttemptCompleteTime.AsTime().Before(due) || !dispatch.Equal(info.LastAttemptCompleteTime.AsTime().Add(delay)) || !time.Now().Before(dispatch) {
			return fmt.Errorf("wrong retry schedule %v", info)
		}
		return retryStamp(call, db, run, dispatch, 2, 1)
	}); err != nil {
		return err
	}
	if os.Getenv("FAILBACK_HEARTBEAT_CANCEL") == "true" {
		return cancelPromotedRetry(ctx, db, source, query, poll, dispatch, details, want)
	}
	reverse := os.Getenv("FAILBACK_HEARTBEAT_REVERSE") == "true"
	if reverse {
		if _, err := reverseHeartbeat(ctx, db.restoreCluster, source, query, "backoff", dispatch); err != nil {
			return err
		}
	}
	wait, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	var second *wf.PollActivityTaskQueueResponse
	for len(second.GetTaskToken()) == 0 {
		var err error
		second, err = client.PollActivityTaskQueue(wait, poll)
		if err != nil {
			return fmt.Errorf("replacement poll: %w", err)
		}
	}
	var token tokens.Task
	if err := proto.Unmarshal(second.TaskToken, &token); err != nil || token.ActivityAttemptStamp != 2 || second.ActivityRunId != query.RunId || second.ActivityId != query.ActivityId || second.Attempt != 2 || second.StartedTime.AsTime().Before(dispatch) || !proto.Equal(second.GetHeartbeatDetails(), details) {
		return fmt.Errorf("wrong replacement run=%s attempt=%d stamp=%d details=%v: %v", second.ActivityRunId, second.Attempt, token.ActivityAttemptStamp, second.GetHeartbeatDetails(), err)
	}
	if err := retryStamp(ctx, db, run, dispatch, 2, 2); err != nil {
		return err
	}
	if reverse {
		if _, err := reverseHeartbeat(ctx, db.restoreCluster, source, query, "pickup", second.StartedTime.AsTime().Add(second.HeartbeatTimeout.AsDuration())); err != nil {
			return err
		}
	}
	result := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("success-" + query.RunId)}}}
	if os.Getenv("FAILBACK_HEARTBEAT_INFLIGHT") == "true" {
		return inflightHeartbeat(ctx, db.restoreCluster, source, query, poll, second, result, want, failback)
	}
	limit := os.Getenv("FAILBACK_HEARTBEAT_LIMIT") == "true"
	var closed time.Time
	if limit {
		if second.GetHeartbeatTimeout().AsDuration() != 55*time.Second {
			return fmt.Errorf("unexpected replacement heartbeat interval %v", second.GetHeartbeatTimeout())
		}
		due = second.StartedTime.AsTime().Add(second.HeartbeatTimeout.AsDuration())
		want.Cause = proto.Clone(want).(*failure.Failure)
		want.GetTimeoutFailureInfo().LastHeartbeatDetails = details
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(due.Add(-5 * time.Second))):
		}
		desc, err := client.DescribeActivityExecution(ctx, query)
		info := desc.GetInfo()
		if err != nil || !time.Now().Before(due) || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || info.GetAttempt() != 2 || !proto.Equal(info.GetLastStartedTime(), second.StartedTime) || !proto.Equal(info.GetLastFailure(), want.Cause) || !proto.Equal(info.GetHeartbeatDetails(), details) || info.GetTotalHeartbeatCount() != 2 || desc.GetOutcome() != nil {
			return fmt.Errorf("replacement before expiry %v: %v", desc, err)
		}
	} else if _, err := client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: query.Namespace, Identity: poll.Identity, TaskToken: second.TaskToken, Result: result}); err != nil {
		return err
	}
	check := func(call context.Context) (string, error) {
		desc, err := client.DescribeActivityExecution(call, query)
		info, outcome := desc.GetInfo(), desc.GetOutcome()
		if err != nil || info.GetRunId() != query.RunId || info.GetAttempt() != 2 || info.GetCloseTime().AsTime().Before(second.StartedTime.AsTime()) {
			return "", fmt.Errorf("replacement result %v: %v", desc, err)
		}
		if limit {
			if info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_TIMED_OUT || info.CloseTime.AsTime().Before(due) || outcome.GetRetryState() != enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || !proto.Equal(outcome.GetFailure(), want) || !proto.Equal(info.GetHeartbeatDetails(), details) || info.GetTotalHeartbeatCount() != 2 || (!closed.IsZero() && !closed.Equal(info.CloseTime.AsTime())) {
				return "", fmt.Errorf("replacement terminal mismatch %v", desc)
			}
			closed = info.CloseTime.AsTime()
		} else if info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_COMPLETED || !proto.Equal(outcome.GetResult(), result) || outcome.GetFailure() != nil {
			return "", fmt.Errorf("replacement completion mismatch %v", desc)
		}
		return standaloneRows(call, "global_"+db.restoreCluster.name, run)
	}
	if limit {
		if err := awaitRestore(ctx, "replacement expiry", func(call context.Context) error {
			_, err := check(call)
			return err
		}); err != nil {
			return err
		}
	}
	before, err := check(ctx)
	if err != nil {
		return err
	}
	var replica string
	if reverse {
		replica, err = reverseHeartbeat(ctx, db.restoreCluster, source, query, "closed", time.Now().Add(30*time.Second))
		if err != nil {
			return err
		}
	}
	if err := noPromotedDelivery(ctx, client, poll, 12*time.Second); err != nil {
		return err
	}
	after, err := check(ctx)
	if err != nil || after != before {
		return fmt.Errorf("unstable replacement outcome: %v %v", ctx.Err(), err)
	}
	if reverse {
		if rows, err := standaloneRows(ctx, "global_"+source.name, run); err != nil || rows != replica {
			return fmt.Errorf("reverse replica changed during duplicate observation: %v", err)
		}
		fmt.Printf("reverse heartbeat stable run=%s both databases unchanged for 12s\n", run)
		if err := failback(); err != nil {
			return err
		}
		if err := noPromotedDelivery(ctx, source.workflow, poll, 12*time.Second); err != nil {
			return fmt.Errorf("after failback: %w", err)
		}
		if rows, err := check(ctx); err != nil || rows != before {
			return fmt.Errorf("former promoted owner changed after failback: %v", err)
		}
		rows, err := reverseHeartbeat(ctx, db.restoreCluster, source, query, "closed", time.Now().Add(30*time.Second))
		if err != nil || rows != replica {
			return fmt.Errorf("returned owner changed after failback: %v", err)
		}
		if os.Getenv("FAILBACK_RUST_PAIR") == "true" {
			if err := verifyHeartbeatPair(source, db.restoreCluster); err != nil {
				return err
			}
		}
		fmt.Printf("heartbeat failback version=11 run=%s terminal rows unchanged no extra token for 12s\n", run)
	}
	if limit {
		fmt.Printf("promoted heartbeat limit run=%s started=%s due=%s closed=%s stamp=2 checkpoint=2 MaximumAttemptsReached exact cause no extra token for 12s\n", run, second.StartedTime.AsTime(), due, closed)
	} else {
		fmt.Printf("promoted heartbeat retry run=%s due=%s dispatch=%s started=%s stamp=2 checkpoint=2 success no extra token for 12s\n", run, due, dispatch, second.StartedTime.AsTime())
	}
	return nil
}

func noPromotedDelivery(ctx context.Context, client wf.WorkflowServiceClient, poll *wf.PollActivityTaskQueueRequest, duration time.Duration) error {
	quiet, stop := context.WithTimeout(ctx, duration+30*time.Second)
	defer stop()
	window := time.AfterFunc(duration, stop)
	defer window.Stop()
	for quiet.Err() == nil {
		extra, err := client.PollActivityTaskQueue(quiet, poll)
		if len(extra.GetTaskToken()) != 0 || (err != nil && !(quiet.Err() == context.Canceled && status.Code(err) == codes.Canceled)) {
			return fmt.Errorf("unexpected replacement: %v %v", extra, err)
		}
	}
	if ctx.Err() != nil || quiet.Err() != context.Canceled {
		return fmt.Errorf("delivery observation interrupted: %v", quiet.Err())
	}
	return nil
}

func cancelPromotedRetry(ctx context.Context, db *workerCluster, source *restoreCluster, query *wf.DescribeActivityExecutionRequest, poll *wf.PollActivityTaskQueueRequest, dispatch time.Time, checkpoint *common.Payloads, prior *failure.Failure) error {
	client := db.restoreCluster.workflow
	run := uuid.MustParse(query.RunId)
	req := &wf.RequestCancelActivityExecutionRequest{Namespace: query.Namespace, ActivityId: query.ActivityId, RunId: query.RunId, Identity: "backoff-requester", RequestId: uuid.NewString(), Reason: "cancel before retry"}
	want := &failure.Failure{Message: "Activity canceled", FailureInfo: &failure.Failure_CanceledFailureInfo{CanceledFailureInfo: &failure.CanceledFailureInfo{Identity: req.Identity, Details: &common.Payloads{Payloads: []*common.Payload{payload.EncodeString(req.Reason)}}}}}
	var closed time.Time
	replica := &workerCluster{restoreCluster: source}
	var firstToken, replayToken []byte
	check := func(expected int64) (string, error) {
		desc, err := client.DescribeActivityExecution(ctx, query)
		info, outcome := desc.GetInfo(), desc.GetOutcome()
		if err != nil || info.GetRunId() != query.RunId || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_CANCELED || info.GetAttempt() != 2 || info.GetCloseTime() == nil || !info.CloseTime.AsTime().Before(dispatch) || info.GetNextAttemptScheduleTime() != nil || info.GetCurrentRetryInterval() != nil || !proto.Equal(info.GetLastFailure(), prior) || info.GetTotalHeartbeatCount() != 2 || !proto.Equal(info.GetHeartbeatDetails(), checkpoint) || outcome.GetRetryState() != enums.RETRY_STATE_UNSPECIFIED || !proto.Equal(outcome.GetFailure(), want) {
			return "", fmt.Errorf("canceled backoff mismatch %v: %v", desc, err)
		}
		if !closed.IsZero() && !closed.Equal(info.CloseTime.AsTime()) {
			return "", fmt.Errorf("cancellation close changed")
		}
		closed = info.CloseTime.AsTime()
		if err := retryStamp(ctx, db, run, dispatch, 2, 1); err != nil {
			return "", err
		}
		var ref persistence.ChasmComponentRef
		if err := proto.Unmarshal(desc.LongPollToken, &ref); err != nil {
			return "", err
		}
		fmt.Printf("cancel describe transitions=%d tokenBytes=%d tokenVT=%v\n", info.StateTransitionCount, len(desc.LongPollToken), ref.ExecutionVersionedTransition)
		if info.StateTransitionCount != expected+1 || ref.BusinessId != query.ActivityId || ref.RunId != query.RunId || ref.NamespaceId == "" || ref.ArchetypeId != activity.ArchetypeID || ref.ExecutionVersionedTransition.GetNamespaceFailoverVersion() != 2 || ref.ExecutionVersionedTransition.GetTransitionCount() != expected {
			return "", fmt.Errorf("expected canceled transition 2:%d, got count=%d ref=%v", expected, info.StateTransitionCount, &ref)
		}
		if firstToken == nil {
			firstToken = desc.LongPollToken
		}
		if expected == 6 && replayToken == nil {
			replayToken = desc.LongPollToken
		}
		if err := verifyCancelVersion(ctx, db, run, expected, info.StateTransitionCount); err != nil {
			return "", err
		}
		return standaloneRows(ctx, "global_"+db.restoreCluster.name, run)
	}
	if _, err := client.RequestCancelActivityExecution(ctx, req); err != nil {
		return err
	}
	before, err := check(5)
	if err != nil {
		return err
	}
	if _, err := client.RequestCancelActivityExecution(ctx, req); err != nil {
		return fmt.Errorf("cancel replay: %w", err)
	}
	replayed, err := check(6)
	if err != nil {
		return err
	}
	if err := compareCanceledNodes("replay", before, replayed); err != nil {
		return err
	}
	if !time.Now().Before(dispatch) {
		return fmt.Errorf("missed backoff window %s", dispatch)
	}
	if err := noPromotedDelivery(ctx, client, poll, time.Until(dispatch.Add(12*time.Second))); err != nil {
		return err
	}
	after, err := check(6)
	if err != nil {
		return err
	}
	if err := compareCanceledNodes("timer", replayed, after); err != nil {
		return err
	}
	if err := verifyCancelVersion(ctx, replica, run, 6, 0); err != nil {
		return err
	}
	fmt.Printf("promoted cancel run=%s closed=%s dispatch=%s checkpoint=2 startedStamp=1 replay stable no delivery through %s\n", run, closed, dispatch, time.Now().UTC())
	if os.Getenv("FAILBACK_SWAP_RENEWALS") != "true" || os.Getenv("GITHUB_ACTIONS") != "true" {
		return fmt.Errorf("cancel takeover requires isolated swapped History")
	}
	impl, next := "rust", "go"
	if os.Getenv("RESTORE_RUST_PEERS") == "receiver" {
		impl, next = next, impl
	}
	if err := replacePromotedHistory(ctx, db.restoreCluster, impl, next, "history-cancel-replay"); err != nil {
		return err
	}
	if err := awaitRestore(ctx, "canceled run readable", func(ctx context.Context) error {
		_, err := client.DescribeActivityExecution(ctx, query)
		return err
	}); err != nil {
		return err
	}
	reloaded, err := check(6)
	if err != nil || reloaded != after {
		return fmt.Errorf("takeover changed canceled state: %v", err)
	}
	stale := proto.Clone(query).(*wf.DescribeActivityExecutionRequest)
	stale.LongPollToken = firstToken
	read, cancel := context.WithTimeout(ctx, 5*time.Second)
	changed, err := client.DescribeActivityExecution(read, stale)
	cancel()
	if err != nil || changed.GetInfo().GetStateTransitionCount() != 7 || changed.GetInfo().GetRunId() != query.RunId {
		return fmt.Errorf("takeover did not expose replay to old token: %v %v", changed, err)
	}
	if err := pollCancelReplay(ctx, client, query, replayToken, req, changed); err != nil {
		return err
	}
	final, err := check(7)
	if err != nil {
		return err
	}
	if err := compareCanceledNodes("takeover", reloaded, final); err != nil {
		return err
	}
	return awaitRestoreFor(ctx, 30*time.Second, "takeover cancellation replay replicated", func(ctx context.Context) error {
		return verifyCancelVersion(ctx, replica, run, 7, 0)
	})
}

func pollCancelReplay(ctx context.Context, client wf.WorkflowServiceClient, query *wf.DescribeActivityExecutionRequest, token []byte, req *wf.RequestCancelActivityExecutionRequest, before *wf.DescribeActivityExecutionResponse) error {
	poll := proto.Clone(query).(*wf.DescribeActivityExecutionRequest)
	poll.LongPollToken = token
	expiry, cancel := context.WithTimeout(ctx, 4*time.Second)
	start := time.Now()
	empty, err := client.DescribeActivityExecution(expiry, poll)
	elapsed := time.Since(start)
	cancel()
	if err != nil || !proto.Equal(empty, &wf.DescribeActivityExecutionResponse{}) || elapsed < 2500*time.Millisecond || elapsed >= 4*time.Second {
		return fmt.Errorf("unchanged Describe expiry elapsed=%v response=%v error=%v", elapsed, empty, err)
	}
	fmt.Printf("unchanged Describe run=%s empty expiry=%v budget=4s\n", query.RunId, elapsed)
	watch, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	type result struct {
		waiter   int
		response *wf.DescribeActivityExecutionResponse
		err      error
	}
	abandoned, abandon := context.WithCancel(watch)
	defer abandon()
	const waiters = 3
	started := make(chan struct{}, waiters)
	done := make(chan result, waiters)
	for waiter := range waiters {
		call := watch
		if waiter == 0 {
			call = abandoned
		}
		go func() {
			request := proto.Clone(poll).(*wf.DescribeActivityExecutionRequest)
			started <- struct{}{}
			response, err := client.DescribeActivityExecution(call, request)
			done <- result{waiter, response, err}
		}()
	}
	for range waiters {
		<-started
	}
	select {
	case early := <-done:
		return fmt.Errorf("Describe waiter %d returned before cancellation: %v %v", early.waiter, early.response, early.err)
	case <-time.After(time.Second):
	case <-watch.Done():
		return watch.Err()
	}
	abandon()
	select {
	case canceled := <-done:
		if canceled.waiter != 0 || status.Code(canceled.err) != codes.Canceled || canceled.response != nil || watch.Err() != nil {
			return fmt.Errorf("unexpected waiter %d cancellation: %v %v", canceled.waiter, canceled.response, canceled.err)
		}
	case <-time.After(2 * time.Second):
		return fmt.Errorf("Describe waiter did not cancel")
	}
	select {
	case early := <-done:
		return fmt.Errorf("Describe survivor %d returned before replay: %v %v", early.waiter, early.response, early.err)
	case <-time.After(time.Second):
	case <-watch.Done():
		return watch.Err()
	}
	fmt.Printf("concurrent Describe run=%s blocked=3 canceled=0:Canceled survivors=2 still waiting after 1s\n", query.RunId)
	sent := time.Now()
	if _, err := client.RequestCancelActivityExecution(watch, req); err != nil {
		return fmt.Errorf("takeover replay: %w", err)
	}
	var first *wf.DescribeActivityExecutionResponse
	for range waiters - 1 {
		var woke result
		select {
		case woke = <-done:
		case <-watch.Done():
			return watch.Err()
		}
		desc := woke.response
		var ref persistence.ChasmComponentRef
		if woke.err != nil || desc.GetRunId() != query.RunId || desc.GetInfo().GetRunId() != query.RunId || desc.GetInfo().GetStateTransitionCount() != 8 || !proto.Equal(desc.GetOutcome(), before.GetOutcome()) || !proto.Equal(desc.GetInfo().GetCloseTime(), before.GetInfo().GetCloseTime()) || proto.Unmarshal(desc.GetLongPollToken(), &ref) != nil || ref.RunId != query.RunId || ref.ExecutionVersionedTransition.GetNamespaceFailoverVersion() != 2 || ref.ExecutionVersionedTransition.GetTransitionCount() != 7 || time.Since(sent) > 4*time.Second {
			return fmt.Errorf("unexpected replay wake after %v: %v %v", time.Since(sent), desc, woke.err)
		}
		if first != nil && !proto.Equal(first, desc) {
			return fmt.Errorf("Describe survivors disagree on replay response")
		}
		first = desc
		fmt.Printf("concurrent Describe run=%s survivor=%d replay wake=%v count=8 VT=2:7\n", query.RunId, woke.waiter, time.Since(sent))
	}
	return nil
}

func verifyCancelVersion(ctx context.Context, cell *workerCluster, run uuid.UUID, expected, count int64) error {
	row, err := cell.sql(ctx, fmt.Sprintf(`SELECT encode(e.data,'hex'),encode(n.metadata,'hex'),encode(n.data,'hex') FROM executions e JOIN chasm_node_maps n USING(run_id) WHERE e.run_id=decode('%x','hex') AND length(n.chasm_path)=0`, run[:]))
	fields := strings.Split(row, "|")
	if err != nil || len(fields) != 3 {
		return fmt.Errorf("%s missing root: %v", cell.name, err)
	}
	var info persistence.WorkflowExecutionInfo
	var meta persistence.ChasmNodeMetadata
	var root activitypb.ActivityState
	for index, message := range []proto.Message{&info, &meta, &root} {
		data, err := hex.DecodeString(fields[index])
		if err != nil || proto.Unmarshal(data, message) != nil {
			return fmt.Errorf("invalid %s field %d", cell.name, index)
		}
	}
	fmt.Printf("cancel database=%s status=%v count=%d history=%v rootInitial=%v rootLast=%v\n", cell.name, root.Status, info.StateTransitionCount, info.TransitionHistory, meta.InitialVersionedTransition, meta.LastUpdateVersionedTransition)
	attrs := meta.GetComponentAttributes()
	if attrs == nil || len(attrs.PureTasks) != 0 || len(attrs.SideEffectTasks) != 0 {
		return fmt.Errorf("%s canceled root retained tasks: %v", cell.name, attrs)
	}
	want := &persistence.VersionedTransition{NamespaceFailoverVersion: 2, TransitionCount: expected}
	if root.Status != activitypb.ACTIVITY_EXECUTION_STATUS_CANCELED || (count != 0 && info.StateTransitionCount != count) || len(info.TransitionHistory) != 2 || !proto.Equal(info.TransitionHistory[1], want) || !proto.Equal(meta.LastUpdateVersionedTransition, want) {
		return fmt.Errorf("%s expected canceled root and execution transition %v", cell.name, want)
	}
	return nil
}

func compareCanceledNodes(stage, before, after string) error {
	split := func(rows string) (string, int64, error) {
		rows = strings.TrimSpace(rows)
		index := strings.LastIndexByte(rows, '\n')
		if index < 0 {
			return "", 0, fmt.Errorf("missing execution record version")
		}
		version, err := strconv.ParseInt(rows[index+1:], 10, 64)
		return rows[:index], version, err
	}
	before, previous, err := split(before)
	if err != nil {
		return err
	}
	after, version, err := split(after)
	want, ok := map[string][2]int64{"replay": {6, 7}, "timer": {7, 7}, "takeover": {7, 8}}[stage]
	if err != nil || !ok || previous != want[0] || version != want[1] {
		return fmt.Errorf("cancel %s record %d -> %d: %v", stage, previous, version, err)
	}
	if stage == "timer" && before != after {
		return fmt.Errorf("cancel timer changed durable nodes")
	}
	decode := func(rows string) (map[string][]string, error) {
		nodes := make(map[string][]string)
		for _, row := range strings.Split(strings.TrimSpace(rows), "\n") {
			parts := strings.Split(row, "|")
			path, err := hex.DecodeString(parts[0])
			if err != nil || len(parts) != 3 || nodes[string(path)] != nil {
				return nil, fmt.Errorf("invalid CHASM row for %q", path)
			}
			nodes[string(path)] = parts
		}
		return nodes, nil
	}
	old, err := decode(before)
	if err != nil {
		return err
	}
	next, err := decode(after)
	if err != nil {
		return err
	}
	if len(old) != len(next) {
		return fmt.Errorf("cancel %s changed node count", stage)
	}
	for _, path := range []string{"", "LastAttempt", "LastHeartbeat", "Outcome"} {
		if old[path] == nil || old[path][2] == "" {
			return fmt.Errorf("missing canceled node %q", path)
		}
	}
	for path, parts := range old {
		current := next[path]
		if current == nil || parts[2] != current[2] || (path != "" && parts[1] != current[1]) {
			return fmt.Errorf("cancel %s changed data or child metadata at %q", stage, path)
		}
	}
	var roots [2]persistence.ChasmNodeMetadata
	for i, encoded := range []string{old[""][1], next[""][1]} {
		data, err := hex.DecodeString(encoded)
		if err != nil || proto.Unmarshal(data, &roots[i]) != nil {
			return fmt.Errorf("cancel %s invalid root metadata", stage)
		}
		expected := &persistence.VersionedTransition{NamespaceFailoverVersion: 2, TransitionCount: want[i] - 1}
		if !proto.Equal(roots[i].LastUpdateVersionedTransition, expected) {
			return fmt.Errorf("cancel %s expected root transition %v", stage, expected)
		}
		roots[i].LastUpdateVersionedTransition = nil
	}
	if !proto.Equal(&roots[0], &roots[1]) {
		return fmt.Errorf("cancel %s changed other root metadata: %v -> %v", stage, &roots[0], &roots[1])
	}
	fmt.Printf("cancel %s record=%d->%d root transition=2:%d->2:%d data and children unchanged\n", stage, previous, version, previous-1, version-1)
	return nil
}

// Check the original owner's local database as well as its public response.
// Bound intermediate reads by the already scheduled dispatch or timeout.
func reverseHeartbeat(ctx context.Context, owner, former *restoreCluster, query *wf.DescribeActivityExecutionRequest, phase string, deadline time.Time) (string, error) {
	return reverseHeartbeatAt(ctx, owner, former, query, phase, deadline, 2)
}

func reverseHeartbeatAt(ctx context.Context, owner, former *restoreCluster, query *wf.DescribeActivityExecutionRequest, phase string, deadline time.Time, expectedVersion int64) (string, error) {
	run := uuid.MustParse(query.RunId)
	source, err := owner.workflow.DescribeActivityExecution(ctx, query)
	if err != nil {
		return "", err
	}
	want := source.GetInfo()
	if want.GetRunId() != query.RunId || want.GetAttempt() != 2 || want.GetTotalHeartbeatCount() != 2 || (source.GetOutcome() != nil) != (phase == "closed") {
		return "", fmt.Errorf("unexpected reverse source %s: %v", phase, source)
	}
	rows, err := standaloneRows(ctx, "global_"+owner.name, run)
	if err != nil {
		return "", err
	}
	paths := []string{"LastAttempt", "LastHeartbeat"}
	if phase == "closed" {
		paths = append(paths, "Outcome")
	}
	nodes := make(map[string]*persistence.ChasmNode)
	for _, line := range strings.Split(rows, "\n") {
		fields := strings.Split(line, "|")
		if len(fields) != 3 {
			continue
		}
		path, err := hex.DecodeString(fields[0])
		if err != nil {
			return "", err
		}
		for _, key := range paths {
			if key != string(path) {
				continue
			}
			var metadata persistence.ChasmNodeMetadata
			raw, err := hex.DecodeString(fields[1])
			if err != nil || proto.Unmarshal(raw, &metadata) != nil {
				return "", fmt.Errorf("invalid %s metadata", key)
			}
			data, err := hex.DecodeString(fields[2])
			if err != nil || len(data) == 0 {
				return "", fmt.Errorf("empty %s data", key)
			}
			nodes[key] = &persistence.ChasmNode{Metadata: &metadata, Data: &common.DataBlob{Data: data}}
		}
	}
	// Dispatch alone must not rewrite the scheduled activity between backoff and pickup.
	count := map[string]int64{"backoff": 4, "pickup": 5, "closed": 6}[phase]
	version := nodes["LastAttempt"].GetMetadata().GetLastUpdateVersionedTransition()
	if phase == "closed" {
		version = nodes["Outcome"].GetMetadata().GetLastUpdateVersionedTransition()
	}
	if len(nodes) != len(paths) || version.GetNamespaceFailoverVersion() != expectedVersion || version.GetTransitionCount() != count {
		return "", fmt.Errorf("invalid reverse %s source nodes=%d transition=%v", phase, len(nodes), version)
	}
	var replica string
	err = awaitRestoreFor(ctx, time.Until(deadline), "reverse heartbeat "+phase, func(call context.Context) error {
		local, err := standaloneRows(call, "global_"+former.name, run)
		if err != nil {
			return err
		}
		for _, key := range paths {
			if err := checkOutboundRow(local, key, nodes[key]); err != nil {
				return fmt.Errorf("reverse %s: %w", phase, err)
			}
		}
		response, err := former.workflow.DescribeActivityExecution(call, query)
		got := response.GetInfo()
		if err != nil || got.GetRunId() != query.RunId || got.GetAttempt() != 2 || got.GetRunState() != want.GetRunState() || got.GetStatus() != want.GetStatus() ||
			got.GetTotalHeartbeatCount() != 2 || !proto.Equal(got.GetHeartbeatDetails(), want.GetHeartbeatDetails()) || !proto.Equal(got.GetLastHeartbeatTime(), want.GetLastHeartbeatTime()) ||
			!proto.Equal(got.GetLastStartedTime(), want.GetLastStartedTime()) || !proto.Equal(got.GetNextAttemptScheduleTime(), want.GetNextAttemptScheduleTime()) ||
			!proto.Equal(got.GetCloseTime(), want.GetCloseTime()) || !proto.Equal(got.GetLastFailure(), want.GetLastFailure()) || !proto.Equal(response.GetOutcome(), source.GetOutcome()) {
			return fmt.Errorf("reverse %s mismatch source=%v replica=%v err=%v", phase, source, response, err)
		}
		replica = local
		fmt.Printf("reverse heartbeat run=%s phase=%s transition=%v nodes=%v matched\n", run, phase, version, paths)
		return nil
	})
	return replica, err
}

func verifyHeartbeatPair(former, sender *restoreCluster) error {
	for _, cell := range []*restoreCluster{former, sender} {
		if _, err := verifiedExecutable(cell.peers[0].Process.Pid, "rust"); err != nil {
			return err
		}
		if _, err := verifiedExecutable(cell.peers[1].Process.Pid, "go"); err != nil {
			return err
		}
	}
	fmt.Printf("Rust History pair sender=%d receiver=%d Go peer groups=%d,%d\n", sender.peers[0].Process.Pid, former.peers[0].Process.Pid, sender.peers[1].Process.Pid, former.peers[1].Process.Pid)
	return nil
}

// The namespace has moved to the promoted sender. Only restart the old
// owner's History, leaving both databases and every other process in place.
func restartHeartbeatReceiver(ctx context.Context, former, sender *restoreCluster, impl string, query *wf.DescribeActivityExecutionRequest, details *common.Payloads, recorded, original time.Time) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || (impl != "go" && impl != "rust") || len(former.peers) != 2 || len(sender.peers) != 2 {
		return fmt.Errorf("reverse receiver needs two isolated History processes")
	}
	old := former.peers[0]
	if _, err := verifiedExecutable(old.Process.Pid, "go"); err != nil {
		return err
	}
	source := "go"
	if os.Getenv("FAILBACK_RUST_PAIR") == "true" {
		source = "rust"
	}
	if _, err := verifiedExecutable(sender.peers[0].Process.Pid, source); err != nil {
		return err
	}
	run := uuid.MustParse(query.RunId)
	db := workerCluster{restoreCluster: former}
	timers := func() (string, error) {
		return db.sql(ctx, fmt.Sprintf(`SELECT shard_id,visibility_timestamp,task_id,data_encoding,encode(data,'hex') FROM timer_tasks WHERE position(convert_to('%s','UTF8') IN data)>0 ORDER BY shard_id,visibility_timestamp,task_id`, run))
	}
	before, err := standaloneRows(ctx, "global_"+former.name, run)
	if err != nil {
		return err
	}
	pending, err := timers()
	if err != nil || pending == "" {
		return fmt.Errorf("missing former owner timers: %v", err)
	}
	if err := old.Process.Kill(); err != nil {
		return err
	}
	former.peers[0] = nil
	if err := old.Wait(); err == nil || old.ProcessState.Success() {
		return fmt.Errorf("former owner did not crash")
	}
	next, err := former.launch(ctx, os.Getenv(strings.ToUpper(impl)+"_SERVER"), "reverse-receiver-"+impl, "history")
	if err != nil {
		return err
	}
	former.peers[0] = next
	if _, err := verifiedExecutable(next.Process.Pid, impl); err != nil || next.Process.Pid == old.Process.Pid {
		return fmt.Errorf("invalid reverse receiver pid=%d: %v", next.Process.Pid, err)
	}
	if err := awaitRestoreFor(ctx, time.Until(original), "reverse receiver reloaded before first deadline", func(call context.Context) error {
		desc, err := former.workflow.DescribeActivityExecution(call, query)
		i := desc.GetInfo()
		if err != nil || i.GetRunId() != query.RunId || i.GetAttempt() != 1 || i.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || i.GetTotalHeartbeatCount() != 2 ||
			!i.GetLastHeartbeatTime().AsTime().Equal(recorded) || !proto.Equal(i.GetHeartbeatDetails(), details) || desc.GetOutcome() != nil || i.GetCloseTime() != nil {
			return fmt.Errorf("former owner checkpoint: %v %v", desc, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if after, err := standaloneRows(ctx, "global_"+former.name, run); err != nil || after != before {
		return fmt.Errorf("receiver restart changed activity rows: %v", err)
	}
	if after, err := timers(); err != nil || after != pending {
		return fmt.Errorf("receiver restart changed physical timer rows: %v", err)
	}
	fmt.Printf("reverse receiver=%s pid=%d->%d sender=%s pid=%d run=%s checkpoint=2 rows and timers unchanged\n", impl, old.Process.Pid, next.Process.Pid, source, sender.peers[0].Process.Pid, run)
	if source == "rust" {
		return verifyHeartbeatPair(former, sender)
	}
	return nil
}

func inflightHeartbeat(ctx context.Context, outgoing, returning *restoreCluster, query *wf.DescribeActivityExecutionRequest, poll *wf.PollActivityTaskQueueRequest, second *wf.PollActivityTaskQueueResponse, result *common.Payloads, first *failure.Failure, failback func() error) error {
	run := uuid.MustParse(query.RunId)
	due := second.StartedTime.AsTime().Add(55 * time.Second)
	if second.GetHeartbeatTimeout().AsDuration() != 55*time.Second || !time.Now().Before(due) {
		return fmt.Errorf("invalid live retry deadline %v", due)
	}
	snapshot := func() ([2]string, error) {
		var rows [2]string
		for i, cell := range []*restoreCluster{outgoing, returning} {
			data, err := standaloneRows(ctx, "global_"+cell.name, run)
			if err != nil || data == "" {
				return rows, fmt.Errorf("snapshot %s: %v", cell.name, err)
			}
			rows[i] = data
		}
		return rows, nil
	}
	live, err := snapshot()
	if err != nil {
		return err
	}
	if err := failback(); err != nil {
		return err
	}
	complete := &wf.RespondActivityTaskCompletedRequest{Namespace: query.Namespace, Identity: poll.Identity, TaskToken: second.TaskToken, Result: result}
	stale := proto.Clone(complete).(*wf.RespondActivityTaskCompletedRequest)
	stale.Result.Payloads[0].Data = []byte("stale")
	_, err = outgoing.workflow.RespondActivityTaskCompleted(ctx, stale)
	if status.Code(err) != codes.FailedPrecondition || len(status.Convert(err).Details()) != 1 {
		return fmt.Errorf("outgoing completion: %v", err)
	}
	d, ok := status.Convert(err).Details()[0].(*errorpb.NamespaceNotActiveFailure)
	if !ok || d.Namespace != query.Namespace || d.CurrentCluster != outgoing.name || d.ActiveCluster != returning.name {
		return fmt.Errorf("outgoing ownership detail: %v", status.Convert(err).Details())
	}
	if err := noPromotedDelivery(ctx, returning.workflow, poll, 12*time.Second); err != nil {
		return err
	}
	if rows, err := snapshot(); err != nil || rows != live {
		return fmt.Errorf("in-flight rows changed: %v", err)
	}
	desc, err := returning.workflow.DescribeActivityExecution(ctx, query)
	info := desc.GetInfo()
	if err != nil || info.GetRunId() != query.RunId || info.GetAttempt() != 2 || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_STARTED || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || !proto.Equal(info.GetLastStartedTime(), second.StartedTime) || !proto.Equal(info.GetHeartbeatDetails(), second.HeartbeatDetails) || info.GetTotalHeartbeatCount() != 2 || desc.GetOutcome() != nil || !time.Now().Before(due) {
		return fmt.Errorf("returned live retry due=%v state=%v: %v", due, desc, err)
	}
	expire := os.Getenv("FAILBACK_HEARTBEAT_LIMIT") == "true"
	if expire {
		remaining := time.Until(due.Add(-5 * time.Second))
		if remaining <= 0 {
			return fmt.Errorf("missed pre-expiry observation due=%v", due)
		}
		if err := noPromotedDelivery(ctx, returning.workflow, poll, remaining); err != nil {
			return err
		}
		if rows, err := snapshot(); err != nil || rows != live || !time.Now().Before(due) || !proto.Equal(info.GetLastFailure(), first) {
			return fmt.Errorf("retry changed before expiry due=%v state=%v: %v", due, desc, err)
		}
		want := proto.Clone(first).(*failure.Failure)
		want.Cause = first
		want.GetTimeoutFailureInfo().LastHeartbeatDetails = second.HeartbeatDetails
		if err := awaitRestore(ctx, "returned retry expiry", func(call context.Context) error {
			desc, err = returning.workflow.DescribeActivityExecution(call, query)
			info = desc.GetInfo()
			if err != nil || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_TIMED_OUT || info.GetCloseTime().AsTime().Before(due) || !proto.Equal(info.GetHeartbeatDetails(), second.HeartbeatDetails) || desc.GetOutcome().GetRetryState() != enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || !proto.Equal(desc.GetOutcome().GetFailure(), want) {
				return fmt.Errorf("returned expiry due=%v state=%v: %v", due, desc, err)
			}
			return nil
		}); err != nil {
			return err
		}
	} else {
		if _, err := returning.workflow.RespondActivityTaskCompleted(ctx, complete); err != nil {
			return fmt.Errorf("returned completion: %w", err)
		}
		desc, err = returning.workflow.DescribeActivityExecution(ctx, query)
		info = desc.GetInfo()
		if err != nil || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_COMPLETED || info.GetCloseTime().AsTime().Before(second.StartedTime.AsTime()) || !info.GetCloseTime().AsTime().Before(due) || !proto.Equal(info.GetHeartbeatDetails(), second.HeartbeatDetails) || !proto.Equal(desc.GetOutcome().GetResult(), result) || desc.GetOutcome().GetFailure() != nil {
			return fmt.Errorf("returned outcome %v: %v", desc, err)
		}
	}
	if _, err := reverseHeartbeatAt(ctx, returning, outgoing, query, "closed", time.Now().Add(30*time.Second), 11); err != nil {
		return err
	}
	closed, err := snapshot()
	if err != nil {
		return err
	}
	_, err = returning.workflow.RespondActivityTaskCompleted(ctx, complete)
	replay := status.Convert(err)
	if status.Code(err) != codes.NotFound || replay.Message() != "activity not found for ID: "+query.ActivityId || len(replay.Details()) != 1 || !replay.Proto().Details[0].MessageIs(&errorpb.NotFoundFailure{}) || len(replay.Proto().Details[0].Value) != 0 {
		return fmt.Errorf("returned replay: %v", err)
	}
	if err := noPromotedDelivery(ctx, returning.workflow, poll, 12*time.Second); err != nil {
		return err
	}
	if rows, err := snapshot(); err != nil || rows != closed {
		return fmt.Errorf("returned terminal rows changed: %v", err)
	}
	if os.Getenv("FAILBACK_RUST_PAIR") == "true" {
		if err := verifyHeartbeatPair(returning, outgoing); err != nil {
			return err
		}
	}
	if expire {
		fmt.Printf("in-flight expiry run=%s stamp=2 checkpoint=2 due=%v closed=%v MaximumAttemptsReached exact cause stale and late token rejected both databases stable no extra token for 12s closed\n", run, due, info.GetCloseTime().AsTime())
	} else {
		fmt.Printf("in-flight failback run=%s stamp=2 checkpoint=2 original token completed before %v stale and replay rejected both databases stable no extra token for 12s live and 12s closed\n", run, due)
	}
	return nil
}
