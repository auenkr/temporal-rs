package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/payload"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func cancelBeforePickup(ctx context.Context, api wf.WorkflowServiceClient, query *wf.DescribeActivityExecutionRequest) error {
	request := &wf.RequestCancelActivityExecutionRequest{Namespace: query.Namespace, ActivityId: query.ActivityId, RunId: query.RunId,
		RequestId: uuid.NewString(), Identity: "replay-canceler", Reason: "canceled before replay pickup"}
	response, err := api.RequestCancelActivityExecution(ctx, request)
	if err != nil || response == nil || proto.Size(response) != 0 {
		return fmt.Errorf("cancel response %v: %v", response, err)
	}
	closed, err := api.DescribeActivityExecution(ctx, query)
	info := closed.GetInfo()
	failure := closed.GetOutcome().GetFailure()
	canceled := failure.GetCanceledFailureInfo()
	details := &commonpb.Payloads{Payloads: []*commonpb.Payload{payload.EncodeString(request.Reason)}}
	if err != nil || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_CANCELED || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_UNSPECIFIED ||
		info.GetRunId() != query.RunId || info.GetAttempt() != 1 || info.GetCloseTime() == nil || info.GetLastStartedTime() != nil ||
		info.GetCanceledReason() != request.Reason || failure.GetMessage() != "Activity canceled" || canceled.GetIdentity() != request.Identity || !proto.Equal(canceled.GetDetails(), details) {
		return fmt.Errorf("cancel before pickup: status=%v state=%v response=%v err=%v", info.GetStatus(), info.GetRunState(), closed, err)
	}
	fmt.Printf("run=%s cancel=OK status=canceled reason=verified identity=verified\n", query.RunId)
	baseline, err := canceledRows(ctx, query)
	if err != nil {
		return err
	}
	var drift error
	observe := func(phase string) error {
		after, err := api.DescribeActivityExecution(ctx, query)
		if err != nil || after.GetInfo() == nil || after.GetOutcome() == nil {
			return fmt.Errorf("%s canceled describe: %v response=%v", phase, err, after)
		}
		current, err := canceledRows(ctx, query)
		if err != nil {
			return err
		}
		var columns []string
		for key, value := range baseline {
			if current[key] != value {
				columns = append(columns, key)
			}
		}
		for key := range current {
			if _, ok := baseline[key]; !ok {
				columns = append(columns, "+"+key)
			}
		}
		slices.Sort(columns)
		observation := fmt.Sprintf("run=%s phase=%s response=%v info=%v outcome=%v SQL=%v version=%s->%s", query.RunId, phase,
			cancelFields(closed, after, false), cancelFields(info, after.GetInfo(), true), cancelFields(closed.GetOutcome(), after.GetOutcome(), true),
			columns, baseline["execution.db_record_version"], current["execution.db_record_version"])
		beforeSize, afterSize := info.GetStateSizeBytes(), after.GetInfo().GetStateSizeBytes()
		fmt.Printf("%s estimated-bytes=%d->%d delta=%+d\n", observation, beforeSize, afterSize, afterSize-beforeSize)
		comparable := proto.Clone(after).(*wf.DescribeActivityExecutionResponse)
		comparable.Info.StateSizeBytes = beforeSize
		if !proto.Equal(comparable, closed) || len(columns) != 0 {
			drift = errors.Join(drift, errors.New(observation))
		}
		return nil
	}
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	for _, phase := range []string{".original", ".replayed"} {
		data, err := os.ReadFile(filepath.Join(os.Getenv("UNSENT_GATE"), query.ActivityId+phase))
		var dispatch matching.AddActivityTaskRequest
		if err != nil || proto.Unmarshal(data, &dispatch) != nil || dispatch.GetTaskQueue().GetName() == "" {
			return fmt.Errorf("missing accepted request %s: %v", phase, err)
		}
		probe := pollProbe{service: matching.NewMatchingServiceClient(conn), namespace: query.Namespace, ns: dispatch.GetNamespaceId(),
			queue: dispatch.GetTaskQueue(), kind: enums.TASK_QUEUE_TYPE_ACTIVITY}
		pollCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = probe.poll(pollCtx, uuid.NewString(), "stale"+phase)
		cancel()
		if ctx.Err() != nil || (err != nil && status.Code(err) != codes.DeadlineExceeded) {
			return fmt.Errorf("stale %s poll: %v parent=%v", phase, err, ctx.Err())
		}
		fmt.Printf("run=%s phase=%s queue=%q poll=%s delivery=false\n", query.RunId, phase, probe.queue.Name, status.Code(err))
		if err := observe(phase); err != nil {
			return err
		}
	}
	pollCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	task, err := api.PollActivityTaskQueue(pollCtx, &wf.PollActivityTaskQueueRequest{Namespace: query.Namespace, TaskQueue: &tq.TaskQueue{Name: query.ActivityId}, Identity: "stale-public"})
	cancel()
	if ctx.Err() != nil || proto.Size(task) != 0 || (err != nil && status.Code(err) != codes.DeadlineExceeded) {
		return fmt.Errorf("stale public delivery %v: %v parent=%v", task, err, ctx.Err())
	}
	if err := observe("public"); err != nil {
		return err
	}
	rows, err := executionRows(ctx, "", query.ActivityId, query.RunId, `SELECT encode(attempt,'hex') FROM pending_attempt_audit WHERE activity=:'wid' AND run=uuid_send(:'rid'::uuid) ORDER BY seq;`)
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(rows)
	var attempt activitypb.ActivityAttemptState
	if err != nil || proto.Unmarshal(data, &attempt) != nil || attempt.GetCount() != 1 || attempt.GetStamp() != 1 || attempt.GetStartedTime() != nil ||
		attempt.GetStartedStamp() != 0 || attempt.GetStartRequestId() != "" || attempt.GetCompleteTime() != nil {
		return fmt.Errorf("expected only scheduled attempt, got %v: %v", &attempt, err)
	}
	fmt.Printf("run=%s canceled=true stale-public=false starts=0 worker-completions=0\n", query.RunId)
	return drift
}

func canceledRows(ctx context.Context, query *wf.DescribeActivityExecutionRequest) (map[string]string, error) {
	raw, err := executionRows(ctx, "", query.ActivityId, query.RunId, `WITH fields AS (
 SELECT 'execution.' || field.key AS name, field.value::text AS value FROM executions e,
 LATERAL jsonb_each(to_jsonb(e)) field WHERE e.workflow_id=:'wid' AND e.run_id=uuid_send(:'rid'::uuid)
 UNION ALL
 SELECT 'node.' || encode(n.chasm_path,'escape') || '.' || field.key, field.value::text FROM chasm_node_maps n,
 LATERAL jsonb_each(to_jsonb(n)) field WHERE n.workflow_id=:'wid' AND n.run_id=uuid_send(:'rid'::uuid))
 SELECT json_object_agg(name,value) FROM fields;`)
	if err != nil {
		return nil, err
	}
	var rows map[string]string
	if err := json.Unmarshal([]byte(raw), &rows); err != nil || rows["execution.db_record_version"] == "" || rows["node..data"] == "" || rows["node.LastAttempt.data"] == "" || rows["node.Outcome.data"] == "" {
		return nil, fmt.Errorf("incomplete canceled SQL snapshot: %v", err)
	}
	return rows, nil
}

func cancelFields(before, after proto.Message, values bool) []string {
	var changed []string
	fields := before.ProtoReflect().Descriptor().Fields()
	for index := 0; index < fields.Len(); index++ {
		field := fields.Get(index)
		only := func(message proto.Message) proto.Message {
			isolated := message.ProtoReflect().New()
			if message.ProtoReflect().Has(field) {
				isolated.Set(field, message.ProtoReflect().Get(field))
			}
			return isolated.Interface()
		}
		left, right := only(before), only(after)
		if !proto.Equal(left, right) {
			name := string(field.Name())
			if values {
				name += fmt.Sprintf("(%v -> %v)", left, right)
			}
			changed = append(changed, name)
		}
	}
	if string(before.ProtoReflect().GetUnknown()) != string(after.ProtoReflect().GetUnknown()) {
		changed = append(changed, "unknown-fields")
	}
	return changed
}
