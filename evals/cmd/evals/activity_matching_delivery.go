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
	return replaceDeliveryPeer(ctx, cell, from, to, label, 0, "history", "7234")
}

func replaceDeliveryPeer(ctx context.Context, cell *restoreCluster, from, to, label string, index int, service, port string) error {
	old := cell.peers[index]
	if _, err := verifiedExecutable(old.Process.Pid, from); err != nil {
		return err
	}
	if err := old.Process.Kill(); err != nil {
		return err
	}
	cell.peers[index] = nil
	if old.Wait() == nil || old.ProcessState.Success() {
		return fmt.Errorf("expected %s process loss", service)
	}
	next, err := cell.launch(ctx, os.Getenv(strings.ToUpper(to)+"_SERVER"), label, service)
	if err != nil {
		return err
	}
	cell.peers[index] = next
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := verifiedExecutable(next.Process.Pid, to); err != nil {
		return err
	}
	for {
		out, err := exec.CommandContext(ctx, "ss", "-H", "-ltnp", "sport = :"+port).CombinedOutput()
		if err == nil && bytes.Count(out, []byte("pid=")) == 1 && bytes.Contains(out, []byte(fmt.Sprintf("pid=%d,", next.Process.Pid))) {
			fmt.Printf("delivery %s %s pid=%d to %s pid=%d\n", service, from, old.Process.Pid, to, next.Process.Pid)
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
	before, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	base, err := pickupVersion(before)
	if err != nil {
		return err
	}
	origin, from, to := "go", "go", "go"
	var due time.Time
	mode := strings.TrimSuffix(os.Getenv("PICKUP_DELIVERY"), "-loss")
	selector := strings.TrimSuffix(mode, "-race")
	switch selector {
	case "delivery-queued-go", "delivery-queued-rust", "delivery-queued-go-rust",
		"delivery-queued-source-go", "delivery-queued-source-rust":
		from = strings.TrimPrefix(selector, "delivery-queued-")
		if strings.HasPrefix(from, "source-") {
			if os.Getenv("RESTORE_RUST_PEERS") != "receiver-reverse" {
				return fmt.Errorf("expected Rust source with Go standby")
			}
			origin, from = "rust", strings.TrimPrefix(from, "source-")
			if from == "go" {
				to = "rust"
			}
		} else if from == "go-rust" {
			from, to = "go", "rust"
		}
		if err := deliveryOwner(ctx, cell, origin, from, "delivery-queued"); err != nil {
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
		due, err = queuedDeadline(before, queued)
		if err != nil {
			return err
		}
		if retained, err := queuedDeadline(after, queued); err != nil || !retained.Equal(due) {
			return fmt.Errorf("replacement deadline %v expected %v: %v", retained, due, err)
		}
		pending, err := queuedValidityTask(ctx, q.Name, 2, queued)
		if after != before || err != nil || pending == nil {
			return fmt.Errorf("queued takeover changed state rowsEqual=%t queueEqual=%t err=%v", after == before, pending != nil, err)
		}
		if strings.HasSuffix(mode, "-race") {
			return raceQueuedPolls(ctx, cell, query, queued, run, q, due, base, from, to)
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
	results := make(chan deliveryResult, 1)
	go func() {
		task, err := cell.workflow.PollActivityTaskQueue(pollCtx, poll)
		results <- deliveryResult{worker, task, err}
	}()
	return lostPickup(ctx, pollCtx, cell, query, queued, run, base, due, from, to, results, nil)
}

type deliveryResult struct {
	worker string
	task   *wf.PollActivityTaskQueueResponse
	err    error
}

func lostPickup(ctx, pollCtx context.Context, cell *restoreCluster, query *wf.DescribeActivityExecutionRequest, queued *pb.TaskInfo, run uuid.UUID, base int64, due time.Time, from, to string, results <-chan deliveryResult, racers map[string]string) error {
	dir := os.Getenv("RESULTS")
	read := func(name string) string {
		data, _ := os.ReadFile(filepath.Join(dir, name))
		return string(data)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "held")); err == nil {
			break
		}
		select {
		case r := <-results:
			return fmt.Errorf("poll ended before gate attempt=%d err=%v", r.task.GetAttempt(), r.err)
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
	if !due.IsZero() && (!attempt.GetDispatchTime().AsTime().Equal(due) || attempt.GetStartedTime().AsTime().Before(due)) {
		return fmt.Errorf("pickup changed or preceded queued deadline %v", due)
	}
	worker := "delivery-worker"
	if racers != nil {
		worker = attempt.LastWorkerIdentity
		if racers[worker] == "" || racers[worker] != attempt.StartRequestId {
			return fmt.Errorf("winning request differs from gated pair")
		}
		for other, id := range racers {
			if other == worker {
				continue
			}
			if err := awaitRestoreFor(ctx, 4*time.Second, "racing pickup obsolete before loss", func(context.Context) error {
				if read(other+"-error") != id+" *serviceerror.ObsoleteMatchingTask invalid transition from Started" || read(other+"-success") != "" {
					return fmt.Errorf("unexpected racing request %s: %q", id, read(other+"-error"))
				}
				return nil
			}); err != nil {
				return err
			}
		}
		fmt.Printf("race held winner=%s request=%s\n", worker, attempt.StartRequestId)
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
	first := <-results
	task, pollErr := first.task, first.err
	fmt.Printf("response recipient=%s initial=%s\n", first.worker, worker)
	finish := func(requestID string, token *tokens.Task) error {
		if err := completeDelivered(ctx, cell, query, run, task.TaskToken, first.worker, requestID, token.Attempt, token.ActivityAttemptStamp); err != nil || racers == nil {
			return err
		}
		closed, err := standaloneRows(ctx, "global_active", run)
		if err != nil {
			return err
		}
		calls := read("calls")
		other := <-results
		fmt.Printf("race remaining worker=%s attempt=%d tokenBytes=%d err=%v\n", other.worker, other.task.GetAttempt(), len(other.task.GetTaskToken()), other.err)
		if other.worker == first.worker || other.err != nil || other.task == nil || proto.Size(other.task) != 0 || read("calls") != calls {
			return fmt.Errorf("expected one delivery after loss")
		}
		if after, err := standaloneRows(ctx, "global_active", run); err != nil || after != closed {
			return fmt.Errorf("late write after loss: %v", err)
		}
		return nil
	}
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
		if first.worker != worker || rows != committed || read("calls") != line+line || !proto.Equal(task.StartedTime, attempt.StartedTime) || !bytes.Equal(t.ComponentRef, attempt.ComponentRef) {
			return fmt.Errorf("replayed pickup changed committed start")
		}
		fmt.Println("Matching delivered original start after same-ID replay")
		return finish(attempt.StartRequestId, &t)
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
	if !due.IsZero() {
		next := current.GetDispatchTime().AsTime()
		interval := next.Sub(current.GetCompleteTime().AsTime())
		fmt.Printf("timeout retry interval=%v dispatch=%v start=%v\n", interval, next, current.GetStartedTime().AsTime())
		if interval != 2*time.Second || current.GetStartedTime().AsTime().Before(next) {
			return fmt.Errorf("unexpected timeout retry deadline")
		}
	}
	second := fmt.Sprintf("%s %s 3 %d %d\n", current.StartRequestId, run, current.StartedTime.AsTime().UnixNano(), cell.peers[1].Process.Pid)
	delay := current.StartedTime.AsTime().Sub(attempt.StartedTime.AsTime())
	kind := current.GetLastFailureDetails().GetFailure().GetTimeoutFailureInfo().GetTimeoutType()
	fmt.Printf("delivered attempt=%d stamp=%d delay=%v failure=%v\n", current.Count, current.StartedStamp, delay, kind)
	if read("calls") != line+second || current.StartRequestId == attempt.StartRequestId || current.Count != 3 || current.StartedStamp != 3 || current.LastWorkerIdentity != first.worker || !proto.Equal(task.StartedTime, current.StartedTime) || !bytes.Equal(t.ComponentRef, current.ComponentRef) || kind != enums.TIMEOUT_TYPE_START_TO_CLOSE || delay < 15*time.Second {
		return fmt.Errorf("unexpected retry lineage")
	}
	obsolete, unavailable := false, false
	for _, row := range strings.Split(read("reject"), "\n") {
		fields := strings.Fields(row)
		if len(fields) >= 3 && fields[0] == attempt.StartRequestId && fields[1] == "2" && fields[2] == "*serviceerror.Unavailable" {
			unavailable = true
		}
		if len(fields) >= 3 && fields[0] != attempt.StartRequestId && fields[0] != racers["race-a"] && fields[0] != racers["race-b"] && fields[1] == "2" && strings.Contains(row, "*serviceerror.ObsoleteMatchingTask invalid transition from Started") {
			obsolete = true
			fmt.Printf("Matching rejected=%s\n", row)
		}
	}
	if !obsolete || !unavailable {
		return fmt.Errorf("stamp-two replay unavailable=%t fresh obsolete=%t", unavailable, obsolete)
	}
	return finish(current.StartRequestId, &t)
}

// Check the persisted attempt, logical dispatch and actual Matching reference together.
func queuedDeadline(rows string, queued *pb.TaskInfo) (time.Time, error) {
	var meta pb.ChasmNodeMetadata
	var attempt activity.ActivityAttemptState
	var ref pb.ChasmComponentRef
	if err := proto.Unmarshal(queued.ComponentRef, &ref); err != nil {
		return time.Time{}, err
	}
	for _, row := range strings.Fields(rows) {
		cols := strings.Split(row, "|")
		if len(cols) != 3 {
			continue
		}
		switch cols[0] {
		case "":
			data, err := hex.DecodeString(cols[1])
			if err != nil || proto.Unmarshal(data, &meta) != nil {
				return time.Time{}, fmt.Errorf("invalid queued root")
			}
		case hex.EncodeToString([]byte("LastAttempt")):
			data, err := hex.DecodeString(cols[2])
			if err != nil || proto.Unmarshal(data, &attempt) != nil {
				return time.Time{}, fmt.Errorf("invalid queued attempt")
			}
		}
	}
	version, err := pickupVersion(rows)
	transition := meta.GetLastUpdateVersionedTransition()
	tasks := meta.GetComponentAttributes().GetSideEffectTasks()
	due := attempt.GetDispatchTime().AsTime()
	interval := due.Sub(attempt.GetCompleteTime().AsTime())
	fmt.Printf("queued version=%d transition=%v interval=%v dispatch=%v tasks=%v\n", version, transition, interval, due, tasks)
	if err != nil || version != 3 || transition.GetTransitionCount() != 2 || !proto.Equal(transition, ref.ExecutionVersionedTransition) ||
		len(tasks) != 1 || !proto.Equal(tasks[0].GetVersionedTransition(), transition) || !proto.Equal(tasks[0].GetScheduledTime(), attempt.DispatchTime) ||
		attempt.Count != 2 || attempt.Stamp != 2 || interval != time.Second || attempt.GetCurrentRetryInterval().AsDuration() != interval {
		return time.Time{}, fmt.Errorf("unexpected queued retry lineage")
	}
	return due, nil
}

// Hold both real Matching requests before either can commit a start. Leave the
// losing poll open through completion so a second delivery remains observable.
func raceQueuedPolls(ctx context.Context, cell *restoreCluster, query *wf.DescribeActivityExecutionRequest, queued *pb.TaskInfo, run uuid.UUID, q *tq.TaskQueue, due time.Time, base int64, from, to string) error {
	dir := os.Getenv("RESULTS")
	read := func(name string) string {
		b, _ := os.ReadFile(filepath.Join(dir, name))
		return string(b)
	}
	loss := strings.HasSuffix(os.Getenv("PICKUP_DELIVERY"), "-race-loss")
	if loss {
		if err := os.WriteFile(filepath.Join(dir, "race-loss"), nil, 0600); err != nil {
			return err
		}
	}
	pollCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	results := make(chan deliveryResult, 2)
	start := make(chan struct{})
	for _, worker := range []string{"race-a", "race-b"} {
		go func() {
			<-start
			task, err := cell.workflow.PollActivityTaskQueue(pollCtx, &wf.PollActivityTaskQueueRequest{
				Namespace: query.Namespace, TaskQueue: q, Identity: worker,
			})
			results <- deliveryResult{worker, task, err}
		}()
	}
	close(start)
	gate := time.After(7 * time.Second)
	for read("race-a") == "" || read("race-b") == "" {
		select {
		case <-gate:
			return fmt.Errorf("missing concurrent pickup a=%q b=%q", read("race-a"), read("race-b"))
		case r := <-results:
			return fmt.Errorf("early poll %s attempt=%d err=%v", r.worker, r.task.GetAttempt(), r.err)
		case <-time.After(5 * time.Millisecond):
		}
	}
	a, b := read("race-a"), read("race-b")
	fmt.Printf("race gated a=%s b=%s\n", a, b)
	if a == b || a == "" || b == "" {
		return fmt.Errorf("expected distinct pickup requests")
	}
	if err := os.WriteFile(filepath.Join(dir, "race-release"), nil, 0600); err != nil {
		return err
	}
	if loss {
		return lostPickup(ctx, pollCtx, cell, query, queued, run, base, due, from, to, results, map[string]string{"race-a": a, "race-b": b})
	}
	winner := <-results
	task := winner.task
	fmt.Printf("race first worker=%s attempt=%d err=%v\n", winner.worker, task.GetAttempt(), winner.err)
	var token tokens.Task
	if winner.err != nil || task.GetActivityRunId() != run.String() || task.GetActivityId() != query.ActivityId || task.GetAttempt() != 2 ||
		proto.Unmarshal(task.GetTaskToken(), &token) != nil || token.Attempt != 2 || token.ActivityAttemptStamp != 2 || !bytes.Equal(token.ComponentRef, queued.ComponentRef) {
		return fmt.Errorf("expected one stamp-2 worker token")
	}
	loser := "race-a"
	if winner.worker == loser {
		loser = "race-b"
	}
	if err := awaitRestoreFor(ctx, 5*time.Second, "second pickup obsolete", func(context.Context) error {
		if read(loser+"-error") != read(loser)+" *serviceerror.ObsoleteMatchingTask invalid transition from Started" {
			return fmt.Errorf("loser error=%q success=%q", read(loser+"-error"), read(loser+"-success"))
		}
		return nil
	}); err != nil {
		return err
	}
	rows, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	var attempt activity.ActivityAttemptState
	for _, row := range strings.Fields(rows) {
		cols := strings.Split(row, "|")
		if len(cols) == 3 && cols[0] == hex.EncodeToString([]byte("LastAttempt")) {
			data, err := hex.DecodeString(cols[2])
			if err != nil || proto.Unmarshal(data, &attempt) != nil {
				return fmt.Errorf("invalid race start")
			}
		}
	}
	v, err := pickupVersion(rows)
	fmt.Printf("race version=%d to %d winner=%s success=%q loser=%q\n", base, v, winner.worker, read(winner.worker+"-success"), read(loser+"-error"))
	if err != nil || v != base+1 || attempt.Count != 2 || attempt.StartedStamp != 2 || attempt.LastWorkerIdentity != winner.worker ||
		attempt.StartRequestId != read(winner.worker) || read(winner.worker+"-success") != fmt.Sprintf("%s %d", attempt.StartRequestId, cell.peers[1].Process.Pid) ||
		!proto.Equal(task.StartedTime, attempt.StartedTime) || !bytes.Equal(token.ComponentRef, attempt.ComponentRef) || !attempt.GetDispatchTime().AsTime().Equal(due) || attempt.GetStartedTime().AsTime().Before(due) {
		return fmt.Errorf("unexpected durable race start")
	}
	if err := completeDelivered(ctx, cell, query, run, task.TaskToken, winner.worker, attempt.StartRequestId, 2, 2); err != nil {
		return err
	}
	closed, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	other := <-results
	fmt.Printf("race second worker=%s attempt=%d tokenBytes=%d err=%v\n", other.worker, other.task.GetAttempt(), len(other.task.GetTaskToken()), other.err)
	if other.worker != loser || other.err != nil || other.task == nil || proto.Size(other.task) != 0 || read(loser+"-success") != "" {
		return fmt.Errorf("expected empty losing poll")
	}
	if after, err := standaloneRows(ctx, "global_active", run); err != nil || after != closed {
		return fmt.Errorf("late race write: %v", err)
	}
	return nil
}
