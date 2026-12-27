package main

import (
	"context"
	"encoding/hex"
	"fmt"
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
)

func runningReset(ctx context.Context, cell *restoreCluster, req *wf.StartActivityExecutionRequest, first *wf.PollActivityTaskQueueResponse, desc *wf.DescribeActivityExecutionRequest, clear, success bool) error {
	client := cell.workflow
	db := &workerCluster{restoreCluster: cell}
	run := uuid.MustParse(first.ActivityRunId)
	desc.IncludeHeartbeatDetails = true
	beat := func(details *common.Payloads, reset bool) error {
		resp, err := client.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: req.Namespace, TaskToken: first.TaskToken, Identity: req.Identity, Details: details})
		if err != nil || resp.GetActivityReset() != reset || resp.GetActivityPaused() || resp.GetCancelRequested() {
			return fmt.Errorf("heartbeat want reset=%t got %v: %v", reset, resp, err)
		}
		return nil
	}
	var checkpoint time.Time
	result := &common.Payloads{Payloads: []*common.Payload{payload.EncodeString("worker complete")}}
	check := func(call context.Context, details *common.Payloads, count int64, state enums.PendingActivityState) error {
		resp, err := client.DescribeActivityExecution(call, desc)
		info := resp.GetInfo()
		if err != nil || info.GetRunState() != state || info.GetAttempt() != 1 || info.GetTotalHeartbeatCount() != count || !proto.Equal(info.GetHeartbeatDetails(), details) || (info.GetLastHeartbeatTime() == nil) != (details == nil) {
			return fmt.Errorf("reset heartbeat describe %v: %v", resp, err)
		}
		if state == enums.PENDING_ACTIVITY_STATE_UNSPECIFIED {
			if info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_COMPLETED || info.GetCloseTime() == nil || !proto.Equal(resp.GetOutcome().GetResult(), result) || !info.GetLastHeartbeatTime().AsTime().Equal(checkpoint) {
				return fmt.Errorf("reset success lost result or checkpoint: %v", resp)
			}
		} else if resp.GetOutcome() != nil {
			return fmt.Errorf("premature reset outcome: %v", resp)
		} else if count == 2 && state == enums.PENDING_ACTIVITY_STATE_STARTED {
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
	if err := beat(initial, false); err != nil {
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
	if _, err := client.ResetActivityExecution(ctx, reset); err != nil {
		return fmt.Errorf("reset replay: %w", err)
	}
	other := proto.Clone(reset).(*wf.ResetActivityExecutionRequest)
	other.RequestId = uuid.NewString()
	other.ResetHeartbeat = !clear
	if _, err := client.ResetActivityExecution(ctx, other); status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "cannot reset an activity with a pending reset" {
		return fmt.Errorf("competing reset: %v", err)
	}
	latest := &common.Payloads{Payloads: []*common.Payload{payload.EncodeString("yield checkpoint")}}
	if err := beat(latest, true); err != nil {
		return err
	}
	if err := check(ctx, latest, 2, enums.PENDING_ACTIVITY_STATE_STARTED); err != nil {
		return err
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, TaskQueue: req.TaskQueue, Identity: req.Identity}
	if err := quietRetry(ctx, client, poll, 3*time.Second); err != nil {
		return err
	}
	if success {
		complete := &wf.RespondActivityTaskCompletedRequest{Namespace: req.Namespace, TaskToken: first.TaskToken, Identity: req.Identity, Result: result}
		if _, err := client.RespondActivityTaskCompleted(ctx, complete); err != nil {
			return fmt.Errorf("complete during pending reset: %w", err)
		}
		if err := check(ctx, latest, 2, enums.PENDING_ACTIVITY_STATE_UNSPECIFIED); err != nil {
			return err
		}
		rows, err := standaloneRows(ctx, "global_active", run)
		if err != nil {
			return err
		}
		if _, err := client.RespondActivityTaskCompleted(ctx, complete); status.Code(err) != codes.NotFound || status.Convert(err).Message() != "activity not found for ID: "+req.ActivityId {
			return fmt.Errorf("completed token replay: %v", err)
		}
		if err := quietRetry(ctx, client, poll, req.RetryPolicy.InitialInterval.AsDuration()+5*time.Second); err != nil {
			return err
		}
		if err := check(ctx, latest, 2, enums.PENDING_ACTIVITY_STATE_UNSPECIFIED); err != nil {
			return err
		}
		after, err := standaloneRows(ctx, "global_active", run)
		if err != nil || rows != after {
			return fmt.Errorf("completed reset mutated: %v", err)
		}
		fmt.Printf("pending reset clear=%t original worker completed checkpoint=%s no duplicate through %s\n", clear, checkpoint, time.Now())
		return nil
	}
	cause := &failure.Failure{Message: "yield reset", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Yield"}}}
	yield := &wf.RespondActivityTaskFailedRequest{Namespace: req.Namespace, TaskToken: first.TaskToken, Identity: req.Identity, Failure: cause}
	before := time.Now()
	if _, err := client.RespondActivityTaskFailed(ctx, yield); err != nil {
		return fmt.Errorf("yield reset: %w", err)
	}
	ack := time.Now()
	if clear {
		latest = nil
	}
	if err := check(ctx, latest, 2, enums.PENDING_ACTIVITY_STATE_SCHEDULED); err != nil {
		return err
	}
	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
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
	rows, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	if _, err := client.RespondActivityTaskFailed(ctx, yield); status.Code(err) != codes.NotFound || status.Convert(err).Message() != "activity not found for ID: "+req.ActivityId {
		return fmt.Errorf("old token after reset: %v", err)
	}
	if err := quietRetry(ctx, client, poll, time.Until(ack.Add(req.RetryPolicy.InitialInterval.AsDuration()+5*time.Second))); err != nil {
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
	fmt.Printf("running reset clear=%t dispatch=%s no duplicate through %s\n", clear, dispatch, time.Now())
	return nil
}
