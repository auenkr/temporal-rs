package main

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func workerDelayBudget(ctx context.Context, cell *restoreCluster, req *wf.StartActivityExecutionRequest, desc *wf.DescribeActivityExecutionRequest, first *wf.PollActivityTaskQueueResponse, owner string, last *failure.Failure, checkpoint *commonpb.Payloads, recorded time.Time) error {
	client := cell.workflow
	var closed, rejected, policyDue time.Time
	terminal := func(call context.Context) error {
		resp, err := client.DescribeActivityExecution(call, desc)
		info := resp.GetInfo()
		if err != nil || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_FAILED || info.GetAttempt() != 1 || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_UNSPECIFIED || info.GetCurrentRetryInterval() != nil || info.GetNextAttemptScheduleTime() != nil {
			return fmt.Errorf("worker budget terminal %v: %v", resp, err)
		}
		if resp.GetOutcome().GetRetryState() != enums.RETRY_STATE_TIMEOUT || !proto.Equal(resp.GetOutcome().GetFailure(), last) || !proto.Equal(info.GetLastFailure(), last) || info.GetTotalHeartbeatCount() != 1 || !proto.Equal(info.GetHeartbeatDetails(), checkpoint) || !info.GetLastHeartbeatTime().AsTime().Equal(recorded) {
			return fmt.Errorf("worker budget outcome or checkpoint changed: %v", resp)
		}
		end := info.LastAttemptCompleteTime.AsTime()
		deadline := info.ScheduleTime.AsTime().Add(req.ScheduleToCloseTimeout.AsDuration())
		due := end.Add(last.GetApplicationFailureInfo().NextRetryDelay.AsDuration())
		if !closed.IsZero() && (!closed.Equal(info.CloseTime.AsTime()) || !rejected.Equal(due)) {
			return fmt.Errorf("worker budget timestamps changed: %v", info)
		}
		closed, rejected, policyDue = info.CloseTime.AsTime(), due, end.Add(req.RetryPolicy.InitialInterval.AsDuration())
		if closed.Before(recorded) || !closed.Before(policyDue) || !policyDue.Before(deadline) || !deadline.Before(rejected) {
			return fmt.Errorf("budget close=%s policy=%s deadline=%s rejected=%s", closed, policyDue, deadline, rejected)
		}
		return nil
	}
	if err := terminal(ctx); err != nil {
		return err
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
	cell.peers[0], err = cell.launch(ctx, to, "worker-delay-budget", "history")
	if err != nil {
		return err
	}
	if err := awaitRestoreFor(ctx, time.Until(policyDue), "cold worker budget", terminal); err != nil {
		return err
	}
	if err := checkHistoryBinary(cell, to); err != nil {
		return err
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, TaskQueue: req.TaskQueue, Identity: req.Identity}
	if !time.Now().Before(policyDue) {
		return fmt.Errorf("missed policy window %s", policyDue)
	}
	if err := observeRetryQueue(ctx, cell, poll, time.Until(rejected.Add(5*time.Second))); err != nil {
		return err
	}
	_, err = client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: req.Namespace, TaskToken: first.TaskToken, Identity: req.Identity})
	if status.Code(err) != codes.NotFound || status.Convert(err).Message() != "activity not found for ID: "+req.ActivityId {
		return fmt.Errorf("late completion: %v", err)
	}
	if err := terminal(ctx); err != nil {
		return err
	}
	after, err := standaloneRows(ctx, "global_active", run)
	if err != nil || before != after {
		return fmt.Errorf("worker budget rows changed: %v", err)
	}
	fmt.Printf("worker close=%s policy=%s rejected=%s observed=%s\n", closed, policyDue, rejected, time.Now())
	fmt.Printf("worker-budget=%s->%s status=Failed retry=Timeout checkpoint=1 stale=NotFound redelivery=0\n", owner, next)
	return nil
}

func timeoutBudget(ctx context.Context, cell *restoreCluster, req *wf.StartActivityExecutionRequest, desc *wf.DescribeActivityExecutionRequest, first *wf.PollActivityTaskQueueResponse, last *failure.Failure, earliest time.Time) error {
	client := cell.workflow
	kind := last.GetTimeoutFailureInfo().GetTimeoutType()
	want := proto.Clone(last).(*failure.Failure)
	want.Message = common.FailureReasonActivityRetryScheduleToCloseTimeout
	want.GetTimeoutFailureInfo().TimeoutType = enums.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE
	var terminal *wf.DescribeActivityExecutionResponse
	var rejected time.Time
	if err := awaitRestoreFor(ctx, time.Until(earliest)+20*time.Second, "retry prevented by remaining budget", func(call context.Context) error {
		resp, err := client.DescribeActivityExecution(call, desc)
		info := resp.GetInfo()
		if err != nil || info.GetRunId() != desc.RunId || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_TIMED_OUT || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_UNSPECIFIED || info.GetAttempt() != 1 || info.GetCurrentRetryInterval() != nil || info.GetNextAttemptScheduleTime() != nil {
			return fmt.Errorf("terminal attempt=%d status=%s state=%s: %v", info.GetAttempt(), info.GetStatus(), info.GetRunState(), err)
		}
		closed := info.GetCloseTime().AsTime()
		deadline := info.GetScheduleTime().AsTime().Add(req.ScheduleToCloseTimeout.AsDuration())
		rejected = info.GetLastAttemptCompleteTime().AsTime().Add(req.RetryPolicy.InitialInterval.AsDuration())
		if closed.Before(earliest.Add(-time.Millisecond)) || !closed.Before(deadline) || !rejected.After(deadline) || !time.Now().Before(rejected) {
			return fmt.Errorf("invalid budget close=%s deadline=%s rejected=%s", closed, deadline, rejected)
		}
		if resp.GetOutcome().GetRetryState() != enums.RETRY_STATE_TIMEOUT || !proto.Equal(resp.GetOutcome().GetFailure(), want) || !proto.Equal(info.GetLastFailure(), last) || !proto.Equal(info.GetHeartbeatDetails(), last.GetTimeoutFailureInfo().GetLastHeartbeatDetails()) {
			return fmt.Errorf("budget outcome=%v last=%v", resp.GetOutcome(), info.GetLastFailure())
		}
		terminal = resp
		return nil
	}); err != nil {
		return err
	}
	run := uuid.MustParse(desc.RunId)
	before, err := budgetRows(ctx, cell, run)
	if err != nil {
		return err
	}
	_, err = client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: req.Namespace, TaskToken: first.TaskToken, Identity: req.Identity})
	if status.Code(err) != codes.NotFound || status.Convert(err).Message() != "activity not found for ID: "+req.ActivityId {
		return fmt.Errorf("late completion: %v", err)
	}
	staleErr := compareBudget(ctx, cell, desc, terminal, before, "after-stale")
	if !time.Now().Before(rejected) {
		return fmt.Errorf("missed rejected retry window")
	}
	quiet, stop := context.WithTimeout(ctx, 35*time.Second)
	defer stop()
	until := rejected.Add(5 * time.Second)
	timer := time.AfterFunc(time.Until(until), stop)
	defer timer.Stop()
	poll := &wf.PollActivityTaskQueueRequest{Namespace: req.Namespace, TaskQueue: req.TaskQueue, Identity: req.Identity}
	for quiet.Err() == nil {
		extra, err := client.PollActivityTaskQueue(quiet, poll)
		if len(extra.GetTaskToken()) != 0 || (err != nil && !(quiet.Err() == context.Canceled && status.Code(err) == codes.Canceled)) {
			return fmt.Errorf("late retry attempt=%d poll error=%v", extra.GetAttempt(), err)
		}
	}
	if ctx.Err() != nil || quiet.Err() != context.Canceled || time.Now().Before(until) {
		return fmt.Errorf("interrupted before rejected retry observation ended")
	}
	finalErr := compareBudget(ctx, cell, desc, terminal, before, "after-poll")
	if staleErr != nil || finalErr != nil {
		return fmt.Errorf("terminal stability after stale=%v after poll=%v", staleErr, finalErr)
	}
	fmt.Printf("timeout-budget=%s attempt=1 retry=Timeout outcome=ScheduleToClose stale=NotFound redelivery=0\n", kind)
	return nil
}

func budgetRows(ctx context.Context, cell *restoreCluster, run uuid.UUID) (map[string]string, error) {
	db := &workerCluster{restoreCluster: cell}
	raw, err := db.sql(ctx, fmt.Sprintf(`WITH fields AS (
SELECT 'execution.' || field.key AS name, field.value::text FROM executions e,
LATERAL jsonb_each(to_jsonb(e)) field WHERE e.run_id=decode('%[1]x','hex')
UNION ALL
SELECT 'node.' || encode(n.chasm_path,'escape') || '.' || field.key, field.value::text
FROM chasm_node_maps n, LATERAL jsonb_each(to_jsonb(n)) field
WHERE n.run_id=decode('%[1]x','hex')) SELECT json_object_agg(name,value) FROM fields`, run[:]))
	if err != nil {
		return nil, err
	}
	var rows map[string]string
	if err := json.Unmarshal([]byte(raw), &rows); err != nil || rows["execution.db_record_version"] == "" || rows["node.LastAttempt.data"] == "" || rows["node.Outcome.data"] == "" {
		return nil, fmt.Errorf("incomplete terminal SQL snapshot: %v", err)
	}
	return rows, nil
}

func budgetFields(before, after proto.Message) []string {
	var changed []string
	fields := before.ProtoReflect().Descriptor().Fields()
	for index := 0; index < fields.Len(); index++ {
		field := fields.Get(index)
		only := func(msg proto.Message) proto.Message {
			copy := msg.ProtoReflect().New()
			if msg.ProtoReflect().Has(field) {
				copy.Set(field, msg.ProtoReflect().Get(field))
			}
			return copy.Interface()
		}
		if !proto.Equal(only(before), only(after)) {
			name := string(field.Name())
			if field.Kind() == protoreflect.Int64Kind {
				name += fmt.Sprintf(":%d->%d", before.ProtoReflect().Get(field).Int(), after.ProtoReflect().Get(field).Int())
			}
			changed = append(changed, name)
		}
	}
	return changed
}

func compareBudget(ctx context.Context, cell *restoreCluster, desc *wf.DescribeActivityExecutionRequest, terminal *wf.DescribeActivityExecutionResponse, before map[string]string, stage string) error {
	again, err := cell.workflow.DescribeActivityExecution(ctx, desc)
	if err != nil || again.GetInfo() == nil || again.GetOutcome() == nil {
		return fmt.Errorf("terminal describe: %v", err)
	}
	after, err := budgetRows(ctx, cell, uuid.MustParse(desc.RunId))
	if err != nil {
		return err
	}
	var changed []string
	for key, value := range before {
		if current, ok := after[key]; !ok || current != value {
			changed = append(changed, key)
		}
	}
	for key := range after {
		if _, ok := before[key]; !ok {
			changed = append(changed, key)
		}
	}
	slices.Sort(changed)
	fmt.Printf("budget-diff stage=%s info=%v outcome=%v sql=[%s] version=%s->%s\n", stage, budgetFields(terminal.Info, again.Info), budgetFields(terminal.Outcome, again.Outcome), strings.Join(changed, ","), before["execution.db_record_version"], after["execution.db_record_version"])
	if len(changed) != 0 || !proto.Equal(terminal.Outcome, again.Outcome) {
		return fmt.Errorf("persisted state or outcome changed")
	}
	if terminal.Info.StateSizeBytes > 0 && again.Info.StateSizeBytes > 0 {
		again.Info.StateSizeBytes = terminal.Info.StateSizeBytes
	}
	if !proto.Equal(terminal.Info, again.Info) {
		return fmt.Errorf("terminal info changed")
	}
	return nil
}
