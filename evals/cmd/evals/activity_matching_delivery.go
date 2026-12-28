package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	tokens "go.temporal.io/server/api/token/v1"
	activity "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"google.golang.org/protobuf/proto"
)

func deliveryOwner(ctx context.Context, cell *restoreCluster, from, to, label string) error {
	old := cell.peers[0]
	if _, err := verifiedExecutable(old.Process.Pid, from); err != nil {
		return err
	}
	if err := old.Process.Kill(); err != nil {
		return err
	}
	cell.peers[0] = nil
	if old.Wait() == nil || old.ProcessState.Success() {
		return fmt.Errorf("expected History process loss")
	}
	next, err := cell.launch(ctx, os.Getenv(strings.ToUpper(to)+"_SERVER"), label, "history")
	if err != nil {
		return err
	}
	cell.peers[0] = next
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := verifiedExecutable(next.Process.Pid, to); err != nil {
		return err
	}
	for {
		out, err := exec.CommandContext(ctx, "ss", "-H", "-ltnp", "sport = :7234").CombinedOutput()
		if err == nil && bytes.Count(out, []byte("pid=")) == 1 && bytes.Contains(out, []byte(fmt.Sprintf("pid=%d,", next.Process.Pid))) {
			fmt.Printf("delivery History %s pid=%d to %s pid=%d\n", from, old.Process.Pid, to, next.Process.Pid)
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func matchingDelivery(ctx context.Context, cell *restoreCluster, query *wf.DescribeActivityExecutionRequest, queued *pb.TaskInfo, run uuid.UUID, q *tq.TaskQueue) error {
	if cell.name != "active" || len(cell.peers) != 2 || os.Getenv("GITHUB_ACTIONS") != "true" {
		return fmt.Errorf("expected isolated active History and Go Matching")
	}
	const worker = "delivery-worker"
	dir := os.Getenv("RESULTS")
	read := func(name string) string {
		data, _ := os.ReadFile(filepath.Join(dir, name))
		return string(data)
	}
	before, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	base, err := pickupVersion(before)
	if err != nil {
		return err
	}
	from, to := "go", "go"
	switch os.Getenv("PICKUP_DELIVERY") {
	case "delivery-queued-go", "delivery-queued-rust", "delivery-queued-go-rust":
		from = strings.TrimPrefix(os.Getenv("PICKUP_DELIVERY"), "delivery-queued-")
		if from == "go-rust" {
			from, to = "go", "rust"
		}
		if err := deliveryOwner(ctx, cell, "go", from, "delivery-queued"); err != nil {
			return err
		}
		if err := awaitRestore(ctx, "queued owner ready", func(ctx context.Context) error {
			d, err := cell.workflow.DescribeActivityExecution(ctx, query)
			i := d.GetInfo()
			if err != nil || i.GetRunId() != run.String() || i.GetAttempt() != 2 || i.GetRunState() != enums.PENDING_ACTIVITY_STATE_SCHEDULED {
				return fmt.Errorf("queued retry state=%v: %v", i, err)
			}
			return nil
		}); err != nil {
			return err
		}
		// Let the replacement drain due tasks while the worker remains absent.
		time.Sleep(3 * time.Second)
		after, err := standaloneRows(ctx, "global_active", run)
		if err != nil {
			return err
		}
		for _, snapshot := range []string{before, after} {
			version, err := pickupVersion(snapshot)
			if err != nil {
				return err
			}
			for _, row := range strings.Fields(snapshot) {
				cols := strings.Split(row, "|")
				if len(cols) != 3 || cols[0] != "" {
					continue
				}
				data, err := hex.DecodeString(cols[1])
				var meta pb.ChasmNodeMetadata
				if err != nil || proto.Unmarshal(data, &meta) != nil {
					return fmt.Errorf("invalid queued root")
				}
				fmt.Printf("queued version=%d transition=%v dispatch=%v\n", version, meta.GetLastUpdateVersionedTransition(), meta.GetComponentAttributes().GetSideEffectTasks())
			}
		}
		pending, err := queuedValidityTask(ctx, q.Name, 2, queued)
		if after != before || err != nil || pending == nil {
			return fmt.Errorf("queued takeover changed state rowsEqual=%t queueEqual=%t err=%v", after == before, pending != nil, err)
		}
	case "delivery-go":
	case "delivery-go-rust":
		to = "rust"
	case "delivery-rust-go":
		from = "rust"
		if os.Getenv("RESTORE_RUST_PEERS") != "receiver-reverse" {
			return fmt.Errorf("expected Rust source with Go standby")
		}
	default:
		return fmt.Errorf("unexpected delivery selector")
	}
	pollCtx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	poll := &wf.PollActivityTaskQueueRequest{Namespace: query.Namespace, TaskQueue: q, Identity: worker}
	var task *wf.PollActivityTaskQueueResponse
	var pollErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		task, pollErr = cell.workflow.PollActivityTaskQueue(pollCtx, poll)
	}()
	for {
		if _, err := os.Stat(filepath.Join(dir, "held")); err == nil {
			break
		}
		select {
		case <-done:
			return fmt.Errorf("poll ended before gate attempt=%d err=%v", task.GetAttempt(), pollErr)
		case <-pollCtx.Done():
			return pollCtx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	committed, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	v, err := pickupVersion(committed)
	var attempt activity.ActivityAttemptState
	for _, row := range strings.Fields(committed) {
		cols := strings.Split(row, "|")
		if len(cols) == 3 && cols[0] == hex.EncodeToString([]byte("LastAttempt")) {
			data, err := hex.DecodeString(cols[2])
			if err != nil || proto.Unmarshal(data, &attempt) != nil {
				return fmt.Errorf("invalid durable attempt")
			}
		}
	}
	line := fmt.Sprintf("%s %s 2 %d %d\n", attempt.StartRequestId, run, attempt.StartedTime.AsTime().UnixNano(), cell.peers[1].Process.Pid)
	fmt.Printf("Matching commit version=%d to %d budget=%s calls=%q\n", base, v, read("budget"), read("calls"))
	if err != nil || v != base+1 || attempt.Count != 2 || attempt.StartedStamp != 2 || attempt.LastWorkerIdentity != worker || !bytes.Equal(attempt.ComponentRef, queued.ComponentRef) || read("calls") != line {
		return fmt.Errorf("unexpected committed pickup")
	}
	if err := deliveryOwner(ctx, cell, from, to, "delivery-replacement"); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "release"), nil, 0600); err != nil {
		return err
	}
	<-done
	fmt.Printf("Matching poll attempt=%d err=%v lost=%s calls=%q\n", task.GetAttempt(), pollErr, read("lost"), read("calls"))
	var t tokens.Task
	if pollErr != nil || task.GetActivityId() != query.ActivityId || task.GetActivityRunId() != run.String() || proto.Unmarshal(task.GetTaskToken(), &t) != nil || t.Attempt != task.GetAttempt() || t.ActivityAttemptStamp != t.Attempt || len(t.ComponentRef) == 0 || read("lost") != attempt.StartRequestId {
		return fmt.Errorf("Matching did not deliver a valid task")
	}
	rows, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	// The native retry can reach the new owner before Matching replaces the request ID.
	if t.Attempt == 2 {
		if rows != committed || read("calls") != line+line || !proto.Equal(task.StartedTime, attempt.StartedTime) || !bytes.Equal(t.ComponentRef, attempt.ComponentRef) {
			return fmt.Errorf("replayed pickup changed committed start")
		}
		fmt.Println("Matching delivered original start after same-ID replay")
		return completeDelivered(ctx, cell, query, run, task.TaskToken, worker, attempt.StartRequestId, t.Attempt, t.ActivityAttemptStamp)
	}
	if t.Attempt != 3 {
		return fmt.Errorf("unexpected delivered attempt %d", t.Attempt)
	}
	if strings.HasPrefix(os.Getenv("PICKUP_DELIVERY"), "delivery-queued-") {
		// One timeout and one start, with no intervening dispatch write.
		if delivered, err := pickupVersion(rows); err != nil || delivered != v+2 {
			return fmt.Errorf("timeout delivery version %d to %d: %v", v, delivered, err)
		}
	}
	var current activity.ActivityAttemptState
	for _, row := range strings.Fields(rows) {
		cols := strings.Split(row, "|")
		if len(cols) == 3 && cols[0] == hex.EncodeToString([]byte("LastAttempt")) {
			data, err := hex.DecodeString(cols[2])
			if err != nil || proto.Unmarshal(data, &current) != nil {
				return fmt.Errorf("invalid delivered attempt")
			}
		}
	}
	second := fmt.Sprintf("%s %s 3 %d %d\n", current.StartRequestId, run, current.StartedTime.AsTime().UnixNano(), cell.peers[1].Process.Pid)
	delay := current.StartedTime.AsTime().Sub(attempt.StartedTime.AsTime())
	kind := current.GetLastFailureDetails().GetFailure().GetTimeoutFailureInfo().GetTimeoutType()
	fmt.Printf("delivered attempt=%d stamp=%d delay=%v failure=%v\n", current.Count, current.StartedStamp, delay, kind)
	if read("calls") != line+second || current.StartRequestId == attempt.StartRequestId || current.Count != 3 || current.StartedStamp != 3 || current.LastWorkerIdentity != worker || !proto.Equal(task.StartedTime, current.StartedTime) || !bytes.Equal(t.ComponentRef, current.ComponentRef) || kind != enums.TIMEOUT_TYPE_START_TO_CLOSE || delay < 15*time.Second {
		return fmt.Errorf("unexpected retry lineage")
	}
	obsolete, unavailable := false, false
	for _, row := range strings.Split(read("reject"), "\n") {
		fields := strings.Fields(row)
		if len(fields) >= 3 && fields[0] == attempt.StartRequestId && fields[1] == "2" && fields[2] == "*serviceerror.Unavailable" {
			unavailable = true
		}
		if len(fields) >= 3 && fields[0] != attempt.StartRequestId && fields[1] == "2" && strings.Contains(row, "*serviceerror.ObsoleteMatchingTask invalid transition from Started") {
			obsolete = true
			fmt.Printf("Matching rejected=%s\n", row)
		}
	}
	if !obsolete || !unavailable {
		return fmt.Errorf("stamp-two replay unavailable=%t fresh obsolete=%t", unavailable, obsolete)
	}
	return completeDelivered(ctx, cell, query, run, task.TaskToken, worker, current.StartRequestId, t.Attempt, t.ActivityAttemptStamp)
}
