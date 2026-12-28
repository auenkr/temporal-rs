package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	tokens "go.temporal.io/server/api/token/v1"
	activity "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/payload"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func runningReset(ctx context.Context, cell *restoreCluster, req *wf.StartActivityExecutionRequest, first *wf.PollActivityTaskQueueResponse, desc *wf.DescribeActivityExecutionRequest, outcome string) error {
	clear := strings.HasSuffix(outcome, "-clear")
	success := strings.HasPrefix(outcome, "reset-success-")
	canceling := strings.HasPrefix(outcome, "reset-cancel-")
	terminating := strings.HasPrefix(outcome, "reset-terminate-")
	heartbeatExpiry := strings.HasPrefix(outcome, "reset-heartbeat-")
	timeout := heartbeatExpiry || strings.HasPrefix(outcome, "reset-timeout-")
	client := cell.workflow
	db := &workerCluster{restoreCluster: cell}
	run := uuid.MustParse(first.ActivityRunId)
	desc.IncludeHeartbeatDetails = true
	beat := func(details *common.Payloads, reset, cancel bool) error {
		resp, err := client.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: req.Namespace, TaskToken: first.TaskToken, Identity: req.Identity, Details: details})
		if err != nil || resp.GetActivityReset() != reset || resp.GetActivityPaused() || resp.GetCancelRequested() != cancel {
			return fmt.Errorf("heartbeat want reset=%t cancel=%t got %v: %v", reset, cancel, resp, err)
		}
		return nil
	}
	var checkpoint time.Time
	termination := &wf.TerminateActivityExecutionRequest{Namespace: req.Namespace, ActivityId: req.ActivityId, RunId: first.ActivityRunId, RequestId: uuid.NewString(), Identity: "operator", Reason: "terminate pending reset"}
	result := &common.Payloads{Payloads: []*common.Payload{payload.EncodeString("worker complete")}}
	cancellation := &wf.RequestCancelActivityExecutionRequest{Namespace: req.Namespace, ActivityId: req.ActivityId, RunId: first.ActivityRunId, RequestId: uuid.NewString(), Identity: "canceler", Reason: "cancel pending reset"}
	workerDetails := &common.Payloads{Payloads: []*common.Payload{payload.EncodeString("worker acknowledged")}}
	check := func(call context.Context, details *common.Payloads, count int64, state enums.PendingActivityState) error {
		resp, err := client.DescribeActivityExecution(call, desc)
		info := resp.GetInfo()
		if err != nil || info.GetRunState() != state || info.GetAttempt() != 1 || info.GetTotalHeartbeatCount() != count || !proto.Equal(info.GetHeartbeatDetails(), details) || (info.GetLastHeartbeatTime() == nil) != (details == nil) {
			return fmt.Errorf("reset heartbeat describe %v: %v", resp, err)
		}
		if state == enums.PENDING_ACTIVITY_STATE_UNSPECIFIED {
			if info.GetCloseTime() == nil || !info.GetLastHeartbeatTime().AsTime().Equal(checkpoint) {
				return fmt.Errorf("reset terminal checkpoint: %v", resp)
			}
			if terminating {
				want := &failure.Failure{Message: termination.Reason, FailureInfo: &failure.Failure_TerminatedFailureInfo{TerminatedFailureInfo: &failure.TerminatedFailureInfo{Identity: termination.Identity}}}
				if info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_TERMINATED || !proto.Equal(resp.GetOutcome().GetFailure(), want) {
					return fmt.Errorf("pending reset termination outcome: %v", resp)
				}
			} else if canceling {
				want := &failure.Failure{Message: "Activity canceled", FailureInfo: &failure.Failure_CanceledFailureInfo{CanceledFailureInfo: &failure.CanceledFailureInfo{Details: workerDetails, Identity: cancellation.Identity}}}
				if info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_CANCELED || info.GetCanceledReason() != cancellation.Reason || !proto.Equal(resp.GetOutcome().GetFailure(), want) {
					return fmt.Errorf("pending reset cancellation outcome: %v", resp)
				}
			} else if info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_COMPLETED || !proto.Equal(resp.GetOutcome().GetResult(), result) {
				return fmt.Errorf("reset success lost result: %v", resp)
			}
		} else if resp.GetOutcome() != nil {
			return fmt.Errorf("premature reset outcome: %v", resp)
		} else if state == enums.PENDING_ACTIVITY_STATE_STARTED || state == enums.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED {
			checkpoint = info.GetLastHeartbeatTime().AsTime()
		}
		row, err := db.sql(call, fmt.Sprintf(`SELECT encode(data,'hex') FROM chasm_node_maps WHERE run_id=decode('%x','hex') AND chasm_path=convert_to('LastHeartbeat','UTF8')`, run[:]))
		if err != nil {
			return err
		}
		data, err := hex.DecodeString(row)
		if err != nil {
			return err
		}
		var stored activity.ActivityHeartbeatState
		if err := proto.Unmarshal(data, &stored); err != nil || stored.TotalHeartbeatCount != count || !proto.Equal(stored.Details, details) || !proto.Equal(stored.RecordedTime, info.LastHeartbeatTime) {
			return fmt.Errorf("reset stored heartbeat %v: %v", &stored, err)
		}
		fmt.Printf("reset heartbeat state=%s count=%d details=%t recorded=%v\n", state, count, details != nil, stored.RecordedTime)
		return nil
	}
	initial := &common.Payloads{Payloads: []*common.Payload{payload.EncodeString("before reset")}}
	if err := beat(initial, false, false); err != nil {
		return err
	}
	reset := &wf.ResetActivityExecutionRequest{Namespace: req.Namespace, ActivityId: req.ActivityId, RunId: first.ActivityRunId, RequestId: uuid.NewString(), Identity: "operator", ResetHeartbeat: clear}
	if _, err := client.ResetActivityExecution(ctx, reset); err != nil {
		return fmt.Errorf("running reset: %w", err)
	}
	pending := func(call context.Context) error {
		return check(call, initial, 1, enums.PENDING_ACTIVITY_STATE_STARTED)
	}
	if err := pending(ctx); err != nil {
		return err
	}
	if err := stopRestoreServer(cell.peers[0]); err != nil {
		return err
	}
	cell.peers[0] = nil
	if err := launchRetryHistory(ctx, cell); err != nil {
		return err
	}
	if err := awaitRestore(ctx, "pending running reset", pending); err != nil {
		return err
	}
	var pendingRows string
	if terminating {
		var err error
		pendingRows, err = standaloneRows(ctx, "global_active", run)
		if err != nil {
			return err
		}
	}
	if _, err := client.ResetActivityExecution(ctx, reset); err != nil {
		return fmt.Errorf("reset replay: %w", err)
	}
	if terminating {
		if _, err := checkOperatorReplay(ctx, run, pendingRows, 3); err != nil {
			return fmt.Errorf("pending reset replay: %w", err)
		}
	}
	other := proto.Clone(reset).(*wf.ResetActivityExecutionRequest)
	other.RequestId = uuid.NewString()
	other.ResetHeartbeat = !clear
	if _, err := client.ResetActivityExecution(ctx, other); status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "cannot reset an activity with a pending reset" {
		return fmt.Errorf("competing reset: %v", err)
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, TaskQueue: req.TaskQueue, Identity: req.Identity}
	previousDue := checkpoint.Add(req.HeartbeatTimeout.AsDuration())
	if heartbeatExpiry {
		if err := quietRetry(ctx, client, poll, 5*time.Second); err != nil {
			return err
		}
		if !time.Now().Before(previousDue) {
			return fmt.Errorf("missed heartbeat renewal before %s", previousDue)
		}
	}
	latest := &common.Payloads{Payloads: []*common.Payload{payload.EncodeString("yield checkpoint")}}
	if err := beat(latest, true, false); err != nil {
		return err
	}
	if err := check(ctx, latest, 2, enums.PENDING_ACTIVITY_STATE_STARTED); err != nil {
		return err
	}
	quiet := 3 * time.Second
	if heartbeatExpiry {
		quiet = time.Until(previousDue.Add(2 * time.Second))
	}
	if err := quietRetry(ctx, client, poll, quiet); err != nil {
		return err
	}
	if heartbeatExpiry {
		renewed := checkpoint
		if err := check(ctx, latest, 2, enums.PENDING_ACTIVITY_STATE_STARTED); err != nil {
			return err
		}
		if !checkpoint.Equal(renewed) || !renewed.Before(previousDue) {
			return fmt.Errorf("unexpected renewal %s checkpoint %s previous deadline %s", renewed, checkpoint, previousDue)
		}
		fmt.Printf("stale heartbeat deadline=%s renewed=%s still started\n", previousDue, renewed)
	}
	if success || canceling || terminating {
		count := int64(2)
		respond := func() error {
			_, err := client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: req.Namespace, TaskToken: first.TaskToken, Identity: req.Identity, Result: result})
			return err
		}
		if canceling {
			if _, err := client.RequestCancelActivityExecution(ctx, cancellation); err != nil {
				return fmt.Errorf("cancel pending reset: %w", err)
			}
			if _, err := client.ResetActivityExecution(ctx, reset); err != nil {
				return fmt.Errorf("delayed reset replay: %w", err)
			}
			if _, err := client.ResetActivityExecution(ctx, other); status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "cannot reset an activity with a pending cancellation" {
				return fmt.Errorf("reset competing with cancellation: %v", err)
			}
			latest = &common.Payloads{Payloads: []*common.Payload{payload.EncodeString("cancellation checkpoint")}}
			count++
			if err := beat(latest, false, true); err != nil {
				return err
			}
			if err := check(ctx, latest, count, enums.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED); err != nil {
				return err
			}
			row, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM chasm_node_maps WHERE run_id=decode('%x','hex') AND octet_length(chasm_path)=0`, run[:]))
			if err != nil {
				return err
			}
			data, err := hex.DecodeString(row)
			if err != nil {
				return err
			}
			var root activity.ActivityState
			if err := proto.Unmarshal(data, &root); err != nil || root.Status != activity.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED || root.ResetShouldClearHeartbeat || root.ResetRestoreOptions || root.GetCancelState().GetRequestId() != cancellation.RequestId {
				return fmt.Errorf("stored cancel state %v: %v", &root, err)
			}
			respond = func() error {
				_, err := client.RespondActivityTaskCanceled(ctx, &wf.RespondActivityTaskCanceledRequest{Namespace: req.Namespace, TaskToken: first.TaskToken, Identity: req.Identity, Details: workerDetails})
				return err
			}
		}
		if terminating {
			if _, err := client.TerminateActivityExecution(ctx, termination); err != nil {
				return fmt.Errorf("terminate pending reset: %w", err)
			}
			row, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM chasm_node_maps WHERE run_id=decode('%x','hex') AND octet_length(chasm_path)=0`, run[:]))
			if err != nil {
				return err
			}
			data, err := hex.DecodeString(row)
			if err != nil {
				return err
			}
			var root activity.ActivityState
			if err := proto.Unmarshal(data, &root); err != nil || root.Status != activity.ACTIVITY_EXECUTION_STATUS_TERMINATED || root.GetTerminateState().GetRequestId() != termination.RequestId || root.LastResetRequestId != reset.RequestId || root.ResetShouldClearHeartbeat != clear {
				return fmt.Errorf("stored termination during reset %v: %v", &root, err)
			}
		} else if err := respond(); err != nil {
			return fmt.Errorf("terminal response during pending reset: %w", err)
		}
		if canceling {
			if _, err := client.RequestCancelActivityExecution(ctx, cancellation); err != nil {
				return fmt.Errorf("closed cancellation replay: %w", err)
			}
		}
		if err := check(ctx, latest, count, enums.PENDING_ACTIVITY_STATE_UNSPECIFIED); err != nil {
			return err
		}
		rows, err := standaloneRows(ctx, "global_active", run)
		if err != nil {
			return err
		}
		observe := func(stage string) error {
			observed, err := standaloneRows(ctx, "global_active", run)
			if err != nil {
				return fmt.Errorf("%s snapshot: %w", stage, err)
			}
			if observed != rows {
				reportResetRows(stage, rows, observed)
				return fmt.Errorf("%s changed terminal rows", stage)
			}
			fmt.Printf("reset rows stage=%s unchanged=true\n", stage)
			return nil
		}
		if terminating {
			if _, err := client.TerminateActivityExecution(ctx, termination); err != nil {
				return fmt.Errorf("termination replay: %w", err)
			}
			rows, err = checkOperatorReplay(ctx, run, rows, 6)
			if err != nil {
				return fmt.Errorf("termination replay: %w", err)
			}
			distinct := proto.Clone(termination).(*wf.TerminateActivityExecutionRequest)
			distinct.RequestId = uuid.NewString()
			if _, err := client.TerminateActivityExecution(ctx, distinct); status.Code(err) != codes.NotFound || status.Convert(err).Message() != "activity not found for ID: "+req.ActivityId {
				return fmt.Errorf("distinct termination: %v", err)
			}
			if err := observe("distinct-ID"); err != nil {
				return err
			}
		}
		if err := respond(); status.Code(err) != codes.NotFound || status.Convert(err).Message() != "activity not found for ID: "+req.ActivityId {
			return fmt.Errorf("terminal token replay: %v", err)
		}
		if terminating {
			if err := observe("stale-completion"); err != nil {
				return err
			}
		}
		if err := quietRetry(ctx, client, poll, req.RetryPolicy.InitialInterval.AsDuration()+5*time.Second); err != nil {
			return err
		}
		if terminating {
			if err := observe("after-poll"); err != nil {
				return err
			}
		}
		if err := check(ctx, latest, count, enums.PENDING_ACTIVITY_STATE_UNSPECIFIED); err != nil {
			return err
		}
		after, err := standaloneRows(ctx, "global_active", run)
		if err != nil {
			return fmt.Errorf("completed reset snapshot: %w", err)
		}
		if rows != after {
			reportResetRows("after-poll-and-describe", rows, after)
			return fmt.Errorf("completed reset mutated: %s", outcome)
		}
		fmt.Printf("pending reset outcome=%s checkpoint=%s no duplicate through %s\n", outcome, checkpoint, time.Now())
		return nil
	}
	cause := &failure.Failure{Message: "yield reset", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Yield"}}}
	yield := &wf.RespondActivityTaskFailedRequest{Namespace: req.Namespace, TaskToken: first.TaskToken, Identity: req.Identity, Failure: cause}
	before := time.Now()
	var ack time.Time
	if clear {
		latest = nil
	}
	if timeout {
		before = first.StartedTime.AsTime().Add(req.StartToCloseTimeout.AsDuration())
		if heartbeatExpiry {
			before = checkpoint.Add(req.HeartbeatTimeout.AsDuration())
		}
		if !time.Now().Before(before) {
			return fmt.Errorf("missed original attempt deadline %s", before)
		}
		ack = before.Add(20 * time.Second)
		fmt.Printf("waiting for natural reset timeout due=%s\n", before)
	} else {
		if _, err := client.RespondActivityTaskFailed(ctx, yield); err != nil {
			return fmt.Errorf("yield reset: %w", err)
		}
		ack = time.Now()
		if err := check(ctx, latest, 2, enums.PENDING_ACTIVITY_STATE_SCHEDULED); err != nil {
			return err
		}
	}
	deadline := ack.Add(30 * time.Second)
	if timeout {
		deadline = ack
	}
	wait, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	fresh, err := client.PollActivityTaskQueue(wait, poll)
	if err != nil {
		return fmt.Errorf("reset pickup: %w", err)
	}
	dispatch := fresh.CurrentAttemptScheduledTime.AsTime()
	var token tokens.Task
	if err := proto.Unmarshal(fresh.TaskToken, &token); err != nil || fresh.ActivityRunId != first.ActivityRunId || fresh.Attempt != 1 || token.ActivityAttemptStamp != 2 || dispatch.Before(before) || dispatch.After(ack) || fresh.StartedTime.AsTime().Before(dispatch) || !proto.Equal(fresh.HeartbeatDetails, latest) {
		return fmt.Errorf("reset delivery %v token %v: %v", fresh, &token, err)
	}
	if err := checkAttempt(ctx, db, run, dispatch, 1, 2, 2); err != nil {
		return err
	}
	if timeout {
		info, err := client.DescribeActivityExecution(ctx, desc)
		kind := enums.TIMEOUT_TYPE_START_TO_CLOSE
		if heartbeatExpiry {
			kind = enums.TIMEOUT_TYPE_HEARTBEAT
		}
		want := &failure.Failure{Message: fmt.Sprintf("activity %s timeout", kind), FailureInfo: &failure.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failure.TimeoutFailureInfo{TimeoutType: kind}}}
		if err != nil || !proto.Equal(info.GetInfo().GetLastFailure(), want) || !info.GetInfo().GetLastAttemptCompleteTime().AsTime().Equal(dispatch) || (!clear && !info.GetInfo().GetLastHeartbeatTime().AsTime().Equal(checkpoint)) {
			return fmt.Errorf("natural reset timeout state %v: %v", info, err)
		}
		if err := check(ctx, latest, 2, enums.PENDING_ACTIVITY_STATE_STARTED); err != nil {
			return err
		}
		fmt.Printf("natural timeout due=%s dispatch=%s pickup=%s\n", before, dispatch, fresh.StartedTime.AsTime())
	}
	rows, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	if _, err := client.RespondActivityTaskFailed(ctx, yield); status.Code(err) != codes.NotFound || status.Convert(err).Message() != "activity not found for ID: "+req.ActivityId {
		return fmt.Errorf("old token after reset: %v", err)
	}
	window := time.Until(ack.Add(req.RetryPolicy.InitialInterval.AsDuration() + 5*time.Second))
	if timeout {
		window = 5 * time.Second
	}
	if err := quietRetry(ctx, client, poll, window); err != nil {
		return err
	}
	after, err := standaloneRows(ctx, "global_active", run)
	if err != nil || rows != after {
		return fmt.Errorf("replacement mutated: %v", err)
	}
	if _, err := client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: req.Namespace, TaskToken: fresh.TaskToken, Identity: req.Identity, Result: result}); err != nil {
		return err
	}
	closed, err := client.DescribeActivityExecution(ctx, desc)
	if err != nil || closed.GetInfo().GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_COMPLETED || !proto.Equal(closed.GetOutcome().GetResult(), result) {
		return fmt.Errorf("replacement completion %v: %v", closed, err)
	}
	if timeout {
		if err := quietRetry(ctx, client, poll, time.Until(dispatch.Add(req.RetryPolicy.InitialInterval.AsDuration()+5*time.Second))); err != nil {
			return err
		}
		if err := check(ctx, latest, 2, enums.PENDING_ACTIVITY_STATE_UNSPECIFIED); err != nil {
			return err
		}
	}
	fmt.Printf("running reset clear=%t dispatch=%s no duplicate through %s\n", clear, dispatch, time.Now())
	return nil
}

// The root sorts first. Require exact bytes for its data and every child,
// and compare all root metadata fields with only the expected count advanced.
func checkOperatorReplay(ctx context.Context, run uuid.UUID, before string, count int64) (string, error) {
	after, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return "", err
	}
	decode := func(rows string) (*persistence.ChasmNodeMetadata, string, error) {
		fields := strings.SplitN(rows, "|", 3)
		if len(fields) != 3 || fields[0] != "" {
			return nil, "", fmt.Errorf("missing root")
		}
		raw, err := hex.DecodeString(fields[1])
		if err != nil {
			return nil, "", err
		}
		var meta persistence.ChasmNodeMetadata
		if err := proto.Unmarshal(raw, &meta); err != nil {
			return nil, "", err
		}
		return &meta, fields[2], nil
	}
	want, original, err := decode(before)
	if err != nil {
		return "", err
	}
	got, actual, err := decode(after)
	if err != nil {
		return "", err
	}
	if want.GetLastUpdateVersionedTransition().GetTransitionCount() != count {
		return "", fmt.Errorf("expected pre-replay root transition %d, got %v", count, want)
	}
	want.LastUpdateVersionedTransition.TransitionCount++
	if original != actual || !proto.Equal(want, got) {
		reportResetRows("operator-replay", before, after)
		return "", fmt.Errorf("expected transition %d only, want %v got %v", count+1, want, got)
	}
	fmt.Printf("operator replay root=%d->%d data=unchanged children=unchanged\n", count, count+1)
	return after, nil
}

func reportResetRows(stage, before, after string) {
	fmt.Printf("reset rows stage=%s unchanged=%t\n", stage, before == after)
	if before == after {
		return
	}
	parse := func(rows string) map[string][2]string {
		nodes := make(map[string][2]string)
		for _, line := range strings.Split(strings.TrimSpace(rows), "\n") {
			fields := strings.Split(line, "|")
			if len(fields) == 3 {
				nodes[fields[0]] = [2]string{fields[1], fields[2]}
			}
		}
		return nodes
	}
	old, current := parse(before), parse(after)
	for key, previous := range old {
		next, found := current[key]
		delete(current, key)
		if found && previous == next {
			continue
		}
		path, _ := hex.DecodeString(key)
		fmt.Printf("reset stage=%s path=%q present=%t metadataChanged=%t dataChanged=%t\n", stage, path, found, previous[0] != next[0], previous[1] != next[1])
		if found && previous[0] != next[0] {
			for index, encoded := range []string{previous[0], next[0]} {
				var metadata persistence.ChasmNodeMetadata
				data, err := hex.DecodeString(encoded)
				if err == nil && proto.Unmarshal(data, &metadata) == nil {
					fmt.Printf("reset stage=%s path=%q metadata[%d]=%v\n", stage, path, index, &metadata)
				}
			}
		}
	}
	for key := range current {
		fmt.Printf("reset stage=%s added pathHex=%s\n", stage, key)
	}
}
