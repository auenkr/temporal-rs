package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	errorpb "go.temporal.io/api/errordetails/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	activity "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/tasktoken"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type recoveredPickup struct {
	winner *hs.RecordActivityTaskStartedRequest
	replay *hs.RecordActivityTaskStartedResponse
}

func pickupVersion(rows string) (int64, error) {
	// FAILBACK_INCREMENTAL appends executions.db_record_version after the nodes.
	rows = strings.TrimSpace(rows)
	i := strings.LastIndexByte(rows, '\n')
	if i < 0 {
		return 0, fmt.Errorf("missing execution version")
	}
	return strconv.ParseInt(rows[i+1:], 10, 64)
}

func (r recoveredPickup) complete(ctx context.Context, cell *restoreCluster, query *wf.DescribeActivityExecutionRequest, queued *pb.TaskInfo, run uuid.UUID) error {
	// Mirror pinned Matching createPollActivityTaskQueueResponse. The suppressed
	// response is unavailable here. Use only the real queue row and replay.
	a := r.replay.GetScheduledEvent().GetActivityTaskScheduledEventAttributes()
	if a.GetActivityId() != query.ActivityId || a.GetActivityType().GetName() != "lag" || queued.NamespaceId != r.winner.NamespaceId || !bytes.Equal(queued.ComponentRef, r.winner.ComponentRef) || queued.Stamp != r.winner.Stamp {
		return fmt.Errorf("replayed schedule or Matching identity mismatch")
	}
	t := tasktoken.NewActivityTaskToken(queued.NamespaceId, queued.WorkflowId, queued.RunId, queued.ScheduledEventId,
		a.ActivityId, a.ActivityType.Name, r.replay.Attempt, r.replay.Clock, r.replay.Version, r.replay.StartVersion, queued.ComponentRef, queued.Stamp)
	token, err := tasktoken.NewSerializer().Serialize(t)
	if err != nil || len(token) == 0 {
		return fmt.Errorf("serialize recovered token: %v", err)
	}
	return completeDelivered(ctx, cell, query, run, token, r.winner.PollRequest.Identity, r.winner.RequestId, t.Attempt, t.ActivityAttemptStamp)
}

func completeDelivered(ctx context.Context, cell *restoreCluster, query *wf.DescribeActivityExecutionRequest, run uuid.UUID, token []byte, worker, requestID string, attempt, stamp int32) error {
	db := "global_" + cell.name
	before, err := standaloneRows(ctx, db, run)
	if err != nil {
		return err
	}
	base, err := pickupVersion(before)
	if err != nil {
		return err
	}
	result := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("recovered-" + requestID)}}}
	request := &wf.RespondActivityTaskCompletedRequest{Namespace: query.Namespace, Identity: worker, TaskToken: token, Result: result}
	if _, err := cell.workflow.RespondActivityTaskCompleted(ctx, request); err != nil {
		return fmt.Errorf("recovered completion: %w", err)
	}
	closed, err := standaloneRows(ctx, db, run)
	if err != nil {
		return err
	}
	v, err := pickupVersion(closed)
	if err != nil || v != base+1 {
		return fmt.Errorf("completion version %d to %d: %v", base, v, err)
	}
	outcomes := 0
	for _, row := range strings.Fields(closed) {
		cols := strings.Split(row, "|")
		if len(cols) == 3 && cols[0] == hex.EncodeToString([]byte("Outcome")) {
			outcomes++
			data, err := hex.DecodeString(cols[2])
			var outcome activity.ActivityOutcome
			if err != nil || proto.Unmarshal(data, &outcome) != nil || !proto.Equal(outcome.GetSuccessful().GetOutput(), result) {
				return fmt.Errorf("unexpected persisted outcome")
			}
		}
	}
	if outcomes != 1 {
		return fmt.Errorf("expected one outcome, got %d", outcomes)
	}
	describe := proto.Clone(query).(*wf.DescribeActivityExecutionRequest)
	describe.IncludeOutcome = true
	d, err := cell.workflow.DescribeActivityExecution(ctx, describe)
	i := d.GetInfo()
	if err != nil || i.GetRunId() != run.String() || i.GetAttempt() != attempt || i.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_COMPLETED || i.GetCloseTime() == nil || !proto.Equal(d.GetOutcome().GetResult(), result) {
		return fmt.Errorf("recovered completion status=%v attempt=%d err=%v", i.GetStatus(), i.GetAttempt(), err)
	}
	fmt.Printf("recovered completion run=%s attempt=%d stamp=%d version=%d to %d outcomes=%d status=%v\n", run, attempt, stamp, base, v, outcomes, i.GetStatus())
	for _, conflicting := range []bool{false, true} {
		duplicate := proto.Clone(request).(*wf.RespondActivityTaskCompletedRequest)
		if conflicting {
			duplicate.Result.Payloads[0].Data = []byte("conflicting-result")
		}
		resp, err := cell.workflow.RespondActivityTaskCompleted(ctx, duplicate)
		s := status.Convert(err)
		fmt.Printf("recovered completion duplicate conflicting=%t err=%v\n", conflicting, err)
		if resp != nil || status.Code(err) != codes.NotFound || s.Message() != "activity not found for ID: "+query.ActivityId || len(s.Proto().Details) != 1 || !s.Proto().Details[0].MessageIs(&errorpb.NotFoundFailure{}) || len(s.Proto().Details[0].Value) != 0 {
			return fmt.Errorf("unexpected duplicate completion: %v", err)
		}
		after, err := standaloneRows(ctx, db, run)
		if err != nil || after != closed {
			return fmt.Errorf("duplicate completion changed storage: %v", err)
		}
	}
	return nil
}
