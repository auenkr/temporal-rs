package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	failure "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (f *continuityFixture) beginHandoff(ctx context.Context, active, standby *restoreCluster) error {
	fmt.Println("begin activity handoff")
	req := smokeStartRequest(f.name)
	req.WorkflowId = shardOnePrefixed(f.ns, "inflight-")
	if swapLow() {
		req.CompletionCallbacks = optionCallbacks(31)[:1]
	}
	a, err := startFailoverActivity(ctx, active, f.name, req)
	if err != nil {
		return err
	}
	f.inflight = a
	if f.loss != nil {
		f.loss.mu.Lock()
		f.loss.run, f.loss.activity = a.execution.RunId, true
		f.loss.mu.Unlock()
	}
	id, err := uuid.Parse(a.execution.RunId)
	if err != nil {
		return err
	}
	if err := awaitRestore(ctx, "inflight heartbeat replicated", func(call context.Context) error {
		for _, cell := range []*restoreCluster{active, standby} {
			db := &workerCluster{restoreCluster: cell}
			raw, err := db.sql(call, fmt.Sprintf("SELECT encode(data,'hex') FROM activity_info_maps WHERE run_id=decode('%x','hex')", id[:]))
			if err != nil {
				return err
			}
			data, err := hex.DecodeString(raw)
			var info pb.ActivityInfo
			if err != nil || proto.Unmarshal(data, &info) != nil || info.Attempt != 1 || info.StartedEventId == 0 || !proto.Equal(info.LastHeartbeatDetails, a.beat) {
				return fmt.Errorf("waiting for started heartbeat on %s", cell.name)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	f.dir, err = os.MkdirTemp("", "inflight-effects-")
	if err != nil {
		return err
	}
	return recordWorkerEffect(f.dir, a.execution.RunId+"-a", "active attempt=1")
}

func (f *continuityFixture) completeHandoff(ctx context.Context, old, owner *restoreCluster) error {
	return f.finishRetry(ctx, old, owner, nil)
}

func (f *continuityFixture) finishRetry(ctx context.Context, old, owner *restoreCluster, rollback func(*retryTiming) error) error {
	a := f.inflight
	var timing *retryTiming
	if os.Getenv("READER_TIMING") == "true" {
		timing = &retryTiming{activity: a, db: &workerCluster{restoreCluster: owner}}
		if err := timing.beforeFailure(ctx, f.ns); err != nil {
			return err
		}
	}
	sent := time.Now()
	failed := &failure.Failure{Message: "retry after effect", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "temporary"}}}
	if _, err := owner.workflow.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{
		Namespace: f.name, TaskToken: a.first.TaskToken, Identity: a.poll.Identity, Failure: failed,
	}); err != nil {
		return fmt.Errorf("fail promoted attempt: %w", err)
	}
	if timing != nil {
		if err := timing.afterFailure(ctx, sent, time.Now()); err != nil {
			return err
		}
	}
	if rollback != nil {
		if timing == nil || timing.stamp != 1 {
			return fmt.Errorf("rollback requires incremented retry timing")
		}
		if err := rollback(timing); err != nil {
			return err
		}
		old, owner = owner, old
		if os.Getenv("ROLLBACK_CANCEL") == "true" {
			return f.verifyCanceledRetry(ctx, old, owner, timing.due)
		}
		if os.Getenv("ROLLBACK_EXPIRED") == "true" {
			return f.verifyExpiredRetry(ctx, old, owner, timing)
		}
	}
	call, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	var second *wf.PollActivityTaskQueueResponse
	var err error
	for poll := 1; poll <= 3; poll++ {
		second, err = owner.workflow.PollActivityTaskQueue(call, a.poll)
		if call.Err() != nil || (status.Code(err) != codes.Canceled && (err != nil || len(second.GetTaskToken()) != 0)) {
			break
		}
		fmt.Printf("inflight retry poll=%d status=%s no delivery\n", poll, status.Code(err))
	}
	if err != nil || second.GetAttempt() != 2 || second.ActivityId != "a" || !proto.Equal(second.WorkflowExecution, a.execution) || !proto.Equal(second.HeartbeatDetails, a.beat) {
		return fmt.Errorf("promoted activity retry attempt=%d: %v", second.GetAttempt(), err)
	}
	if second.CurrentAttemptScheduledTime == nil || second.StartedTime == nil {
		return fmt.Errorf("missing promoted retry timing")
	}
	if timing != nil {
		if err := timing.verify(second, time.Now()); err != nil {
			return err
		}
	}
	fmt.Printf("inflight retry start offset=%s\n", second.StartedTime.AsTime().Sub(second.CurrentAttemptScheduledTime.AsTime()))
	complete := func(token []byte) error {
		_, err := owner.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{
			Namespace: f.name, TaskToken: token, Identity: a.poll.Identity, Result: a.beat,
		})
		return err
	}
	if err := complete(a.first.TaskToken); status.Code(err) != codes.NotFound {
		return fmt.Errorf("superseded attempt: %v", err)
	}
	if err := recordWorkerEffect(f.dir, a.execution.RunId+"-a", owner.name+" attempt=2"); err != nil {
		return err
	}
	if err := complete(second.TaskToken); err != nil {
		return err
	}
	if rollback != nil {
		for _, token := range [][]byte{a.first.TaskToken, second.TaskToken} {
			if err := complete(token); status.Code(err) != codes.NotFound {
				return fmt.Errorf("stale rollback completion: %v", err)
			}
		}
		return awaitRestore(ctx, "rollback completion replicated", func(call context.Context) error {
			return f.checkCompletion(call, old, owner, 11)
		})
	}
	task, err := f.reverseTask(ctx, 6)
	if err != nil {
		return err
	}
	if err := f.loss.interrupt(ctx, old, task); err != nil {
		return err
	}
	if err := awaitRestore(ctx, "activity completion reverse ACK", func(call context.Context) error {
		next, err := reverseReaderNext(call)
		if err != nil || next <= task {
			return fmt.Errorf("reverse next=%d task=%d: %v", next, task, err)
		}
		return f.loss.verify(call, old, next)
	}); err != nil {
		return err
	}
	for _, token := range [][]byte{a.first.TaskToken, second.TaskToken} {
		if err := complete(token); status.Code(err) != codes.NotFound {
			return fmt.Errorf("stale completion after retransmission: %v", err)
		}
	}
	return f.checkHandoff(ctx, old, owner)
}

func (f *continuityFixture) checkHandoff(ctx context.Context, old, owner *restoreCluster) error {
	return f.checkCompletion(ctx, old, owner, 2)
}

func (f *continuityFixture) checkCompletion(ctx context.Context, old, owner *restoreCluster, version int64) error {
	a := f.inflight
	h, err := fullLocalHistory(ctx, owner.workflow, f.name, a.execution)
	if err != nil || len(h.GetEvents()) != 8 || h.Events[5].GetActivityTaskStartedEventAttributes().GetAttempt() != 2 ||
		h.Events[6].Version != version || h.Events[6].GetActivityTaskCompletedEventAttributes().GetScheduledEventId() != 5 ||
		!proto.Equal(h.Events[6].GetActivityTaskCompletedEventAttributes().GetResult(), a.beat) || h.Events[7].GetWorkflowTaskScheduledEventAttributes() == nil {
		return fmt.Errorf("invalid activity completion events=%d: %v", len(h.GetEvents()), err)
	}
	got, err := fullLocalHistory(ctx, old.workflow, f.name, a.execution)
	if err != nil || !proto.Equal(got, h) {
		return fmt.Errorf("divergent activity history: %v", err)
	}
	calls, err := os.ReadFile(filepath.Join(f.dir, "calls"))
	if err != nil || string(calls) != "active attempt=1\n"+owner.name+" attempt=2\n" {
		return fmt.Errorf("unexpected unkeyed effects %q: %v", calls, err)
	}
	claim, err := os.ReadFile(filepath.Join(f.dir, a.execution.RunId+"-a"))
	if err != nil || string(claim) != "active attempt=1\n" {
		return fmt.Errorf("unexpected keyed effect %q: %v", claim, err)
	}
	fmt.Println("inflight completion verified attempts=2 unkeyed=2 keyed=1 completions=1")
	return nil
}
