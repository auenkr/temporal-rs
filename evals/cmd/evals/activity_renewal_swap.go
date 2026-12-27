package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
)

func runningPickup(resp *wf.DescribeActivityExecutionResponse, first *wf.PollActivityTaskQueueResponse) bool {
	info := resp.GetInfo()
	return info.GetRunId() == first.ActivityRunId && !info.GetEagerExecutionAccepted() && info.GetAttempt() == 1 &&
		info.GetStatus() == enums.ACTIVITY_EXECUTION_STATUS_RUNNING && info.GetRunState() == enums.PENDING_ACTIVITY_STATE_STARTED &&
		proto.Equal(info.GetLastStartedTime(), first.StartedTime) && info.GetCloseTime() == nil && info.GetLastFailure() == nil && resp.GetOutcome() == nil
}

func replaceBeforeRenewal(ctx context.Context, cell *restoreCluster, desc *wf.DescribeActivityExecutionRequest, first *wf.PollActivityTaskQueueResponse, old time.Time) error {
	from, to := os.Getenv("GO_SERVER"), os.Getenv("RUST_SERVER")
	switch os.Getenv("RESTORE_RUST_PEERS") {
	case "history":
		from, to = to, from
	case "go":
	default:
		return fmt.Errorf("unexpected History owner")
	}
	if err := checkHistoryBinary(cell, from); err != nil {
		return err
	}
	check := func(call context.Context) error {
		resp, err := cell.workflow.DescribeActivityExecution(call, desc)
		if err != nil || !runningPickup(resp, first) || resp.Info.GetTotalHeartbeatCount() != 0 || resp.Info.LastHeartbeatTime != nil || resp.Info.HeartbeatDetails != nil {
			return fmt.Errorf("expected started attempt before first heartbeat: %v", err)
		}
		return nil
	}
	if err := check(ctx); err != nil {
		return err
	}
	run := uuid.MustParse(desc.RunId)
	before, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	if err := stopRestoreServer(cell.peers[0]); err != nil {
		return err
	}
	cell.peers[0], err = cell.launch(ctx, to, "before-renewal", "history")
	if err != nil {
		return err
	}
	if err := awaitRestoreFor(ctx, time.Until(old), "replacement read Matching pickup", check); err != nil {
		return err
	}
	if err := checkHistoryBinary(cell, to); err != nil {
		return err
	}
	after, err := standaloneRows(ctx, "global_active", run)
	if err != nil || after != before {
		return fmt.Errorf("pickup changed across replacement: %v", err)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(first.StartedTime.AsTime().Add(12 * time.Second))):
	}
	if !time.Now().Before(old) {
		return fmt.Errorf("replacement missed initial heartbeat deadline")
	}
	return nil
}

func verifyRenewal(ctx context.Context, cell *restoreCluster, desc *wf.DescribeActivityExecutionRequest, first *wf.PollActivityTaskQueueResponse, beat *wf.DescribeActivityExecutionResponse, old, renewed time.Time) error {
	if !runningPickup(beat, first) || !beat.Info.LastHeartbeatTime.AsTime().Before(old) || renewed.Sub(old) < 10*time.Second {
		return fmt.Errorf("invalid renewal window old=%s renewed=%s", old, renewed)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(old.Add(3 * time.Second))):
	}
	resp, err := cell.workflow.DescribeActivityExecution(ctx, desc)
	if err != nil || !time.Now().Before(renewed) || !runningPickup(resp, first) || resp.Info.GetTotalHeartbeatCount() != 1 || !proto.Equal(resp.Info.LastHeartbeatTime, beat.Info.LastHeartbeatTime) || !proto.Equal(resp.Info.HeartbeatDetails, beat.Info.HeartbeatDetails) {
		return fmt.Errorf("renewed attempt not running after original deadline: %v", err)
	}
	from, to := os.Getenv("RESTORE_RUST_PEERS"), "history"
	if from == "history" {
		to = "go"
	}
	fmt.Printf("renewal-swap=%s->%s pickup=1 persisted=unchanged heartbeat=1 obsolete=running\n", from, to)
	return nil
}
