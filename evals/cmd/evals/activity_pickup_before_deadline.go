package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
)

func pickupBeforeDeadline(ctx context.Context, cell *restoreCluster, query *wf.DescribeActivityExecutionRequest, poll *wf.PollActivityTaskQueueRequest, due time.Time, original int64) error {
	open := due.Add(-4 * time.Second)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(open)):
	}
	wait, cancel := context.WithDeadline(ctx, due)
	defer cancel()
	task, err := cell.workflow.PollActivityTaskQueue(wait, poll)
	started := task.GetStartedTime().AsTime()
	if err != nil || task.GetActivityId() != query.ActivityId || task.GetActivityRunId() != query.RunId || task.GetAttempt() != 1 || len(task.GetTaskToken()) == 0 || started.Before(open) || !started.Before(due) {
		return fmt.Errorf("expected original Matching pickup in final four seconds: %v", err)
	}
	check := func() (int64, error) {
		resp, err := cell.workflow.DescribeActivityExecution(ctx, query)
		info := resp.GetInfo()
		if err != nil || info.GetRunId() != query.RunId || info.GetAttempt() != 1 || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || info.GetRunState() != enums.PENDING_ACTIVITY_STATE_STARTED || !proto.Equal(info.GetLastStartedTime(), task.StartedTime) || info.GetCloseTime() != nil || info.GetLastFailure() != nil || resp.GetOutcome() != nil {
			return 0, fmt.Errorf("pickup did not remain Started: %v", err)
		}
		return int64(info.GetStateTransitionCount()), nil
	}
	before, err := check()
	if err != nil {
		return err
	}
	marker := fmt.Sprintf("pickup-wake %s %d\n", query.RunId, original)
	label := "pickup-replacement"
	observe := func() (int, error) {
		log, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), "namespace-logs", cell.name+"-"+label+".log"))
		return strings.Count(string(log), marker), err
	}
	if count, err := observe(); err != nil || count != 0 || !time.Now().Before(due) {
		return fmt.Errorf("missing pre-wake observation: count=%d err=%v", count, err)
	}
	returning := os.Getenv("PICKUP_RETURN") == "true"
	owner, next := "history", os.Getenv("RESTORE_RUST_PEERS")
	if returning {
		binary := os.Getenv("GO_SERVER")
		if next == "history" {
			owner, binary = "go", os.Getenv("RUST_SERVER")
		}
		label = "pickup-return"
		if err := restartStartedPickup(ctx, cell, query, due, original, binary, label); err != nil {
			return err
		}
		if err := awaitRestoreFor(ctx, 25*time.Second, "returning History routed", func(call context.Context) error {
			_, err := cell.workflow.DescribeActivityExecution(call, query)
			return err
		}); err != nil {
			return err
		}
	}
	if err := awaitRestoreFor(ctx, 25*time.Second, "replacement processed original pure wake", func(context.Context) error {
		count, err := observe()
		if err != nil || count != 1 {
			return fmt.Errorf("original wake count=%d: %v", count, err)
		}
		return nil
	}); err != nil {
		return err
	}
	after, err := check()
	if err != nil || before != after || time.Now().Before(due) {
		return fmt.Errorf("unexpected transition across pickup wake %d -> %d: %v", before, after, err)
	}
	if returning {
		fmt.Printf("pickup-return=%s->%s original-wake=observed transitions=unchanged\n", owner, next)
	}
	if _, err := cell.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: query.Namespace, Identity: poll.Identity, TaskToken: task.TaskToken}); err != nil {
		return err
	}
	closed, err := cell.workflow.DescribeActivityExecution(ctx, query)
	info := closed.GetInfo()
	if err != nil || info.GetRunId() != query.RunId || info.GetAttempt() != 1 || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_COMPLETED || !proto.Equal(info.GetLastStartedTime(), task.StartedTime) || info.GetCloseTime() == nil || closed.GetOutcome() == nil || closed.GetOutcome().GetFailure() != nil {
		return fmt.Errorf("original worker completion not retained: %v", err)
	}
	fmt.Println("pickup-before-deadline attempt=1 original-wake=observed state=Started token=completed")
	return nil
}

func restartStartedPickup(ctx context.Context, cell *restoreCluster, query *wf.DescribeActivityExecutionRequest, due time.Time, original int64, binary, label string) error {
	cmd := cell.peers[0]
	peer := cell.peers[1].Process.Pid
	if err := cmd.Process.Kill(); err != nil {
		return err
	}
	_ = cmd.Wait()
	cell.peers[0] = nil
	if cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		return fmt.Errorf("unexpected History exit %v", cmd.ProcessState)
	}
	db := &workerCluster{restoreCluster: cell}
	run := uuid.MustParse(query.RunId)
	snapshot := func() (string, error) {
		rows, err := standaloneRows(ctx, "global_active", run)
		if err != nil {
			return "", err
		}
		wake, err := db.sql(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM timer_tasks WHERE task_id=%d AND position(convert_to('%s','UTF8') IN data)>0", original, run.String()))
		if err != nil || wake == "" || strings.Contains(wake, "\n") {
			return "", fmt.Errorf("missing original persisted wake %d: %v", original, err)
		}
		return rows + wake, nil
	}
	before, err := snapshot()
	if err != nil || !time.Now().Before(due) {
		return fmt.Errorf("missing stopped Started state before expiry: %v", err)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(due.Add(3 * time.Second))):
	}
	if after, err := snapshot(); err != nil || after != before {
		return fmt.Errorf("started activity or original wake changed during downtime: %v", err)
	}
	cell.peers[0], err = cell.launch(ctx, binary, label, "history")
	if err != nil {
		return err
	}
	want, err := os.Stat(binary)
	if err != nil {
		return err
	}
	pid := cell.peers[0].Process.Pid
	got, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil || !os.SameFile(got, want) || pid == cmd.Process.Pid || cell.peers[1].Process.Pid != peer {
		return fmt.Errorf("wrong returning History or changed peer: %v", err)
	}
	fmt.Printf("started pickup run=%s wake=%d stopped-through=%s pid=%d->%d\n", query.RunId, original, time.Since(due), cmd.Process.Pid, pid)
	return nil
}
