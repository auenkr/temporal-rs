package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	server "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

func nexusBackoff(ctx context.Context, active *restoreCluster, db *workerCluster, name, sourceID, worker, peers string) error {
	frontend, matching := os.Getenv("GO_SERVER"), os.Getenv("GO_SERVER")
	if peers == "matching" || peers == "both" {
		// The initial Go peer hosts both Matching and Worker.
		if err := stopRestoreServer(active.peers[1]); err != nil {
			return err
		}
		matching = os.Getenv("RUST_SERVER")
		peer, err := active.launch(ctx, matching, "nexus-matching", "matching")
		if err != nil {
			return err
		}
		active.peers[1] = peer
		goWorker, err := active.launch(ctx, os.Getenv("GO_SERVER"), "nexus-worker", "worker")
		if err != nil {
			return err
		}
		active.peers = append(active.peers, goWorker)
	}
	if peers == "frontend" || peers == "both" {
		frontend = os.Getenv("RUST_SERVER")
		if err := active.swap(ctx, frontend, "nexus-frontend"); err != nil {
			return err
		}
	}
	// Frontend can be ready while its channel to the old Matching process
	// is still reconnecting. Probe a private queue before the first mutation.
	probe := smokeStartRequest(worker)
	if err := awaitRestoreFor(ctx, 30*time.Second, "Nexus Matching ready via Frontend", func(call context.Context) error {
		_, err := active.workflow.DescribeTaskQueue(call, &wf.DescribeTaskQueueRequest{
			Namespace: worker, TaskQueue: probe.TaskQueue, TaskQueueType: enums.TASK_QUEUE_TYPE_NEXUS,
		})
		return err
	}); err != nil {
		return err
	}
	if os.Getenv("REAPPLY_NEXUS_STANDALONE") == "true" {
		for _, phase := range []string{"before", "after", "closed", "late"} {
			for _, target := range []string{"RUST_SERVER", "GO_SERVER"} {
				if _, err := verifyBinary(active.frontend.Process.Pid, frontend); err != nil {
					return err
				}
				if _, err := verifyBinary(active.peers[1].Process.Pid, matching); err != nil {
					return err
				}
				if err := standaloneCancelCase(ctx, active, db, worker, target, phase); err != nil {
					return fmt.Errorf("standalone peers=%s target=%s phase=%s: %w", peers, target, phase, err)
				}
				fmt.Printf("Standalone cancel verified peers=%s target=%s phase=%s\n", peers, target, phase)
			}
		}
		return nil
	}
	for _, state := range []string{"failed", "canceled", "succeeded"} {
		if _, err := verifyBinary(active.frontend.Process.Pid, frontend); err != nil {
			return err
		}
		if _, err := verifyBinary(active.peers[1].Process.Pid, matching); err != nil {
			return err
		}
		phases := []string{""}
		if os.Getenv("REAPPLY_NEXUS_CONFLICT") == "true" {
			phases = []string{"start", "cancel"}
		}
		for _, phase := range phases {
			for _, owner := range []string{"RUST_SERVER", "GO_SERVER"} {
				test := nexusLoss{phase: "backoff", recreate: "default", outcome: state, conflict: phase}
				test.recovery = os.Getenv("REAPPLY_NEXUS_RECOVERY") == "true"
				test.concurrent = os.Getenv("REAPPLY_NEXUS_CONCURRENT") == "true"
				if err := nexusDeliveryCase(ctx, active, db, name, sourceID, worker, owner, false, false, test); err != nil {
					return fmt.Errorf("backoff peers=%s target=%s outcome=%s phase=%s: %w", peers, owner, state, phase, err)
				}
				if test.concurrent {
					fmt.Printf("Nexus concurrent verified peers=%s target=%s duplicate=%s phase=%s\n", peers, owner, state, phase)
				} else if test.recovery {
					fmt.Printf("Nexus recovery verified peers=%s target=%s outcome=%s phase=%s\n", peers, owner, state, phase)
				} else if phase == "" {
					fmt.Printf("Nexus backoff verified peers=%s target=%s outcome=%s\n", peers, owner, state)
				} else {
					fmt.Printf("Nexus conflict verified peers=%s target=%s outcome=%s phase=%s\n", peers, owner, state, phase)
				}
			}
		}
	}
	return nil
}

func nexusTerminalFailure(event *history.HistoryEvent, scheduled *history.NexusOperationScheduledEventAttributes, state string) error {
	cause := &failure.Failure{Message: "operation " + state}
	if state == "canceled" {
		cause.FailureInfo = &failure.Failure_CanceledFailureInfo{CanceledFailureInfo: &failure.CanceledFailureInfo{}}
	}
	wrapped := &failure.Failure{
		Message: "nexus operation completed unsuccessfully", Cause: cause,
		FailureInfo: &failure.Failure_NexusOperationExecutionFailureInfo{NexusOperationExecutionFailureInfo: &failure.NexusOperationFailureInfo{
			Endpoint: scheduled.Endpoint, Service: "test", Operation: "echo", ScheduledEventId: 5,
			OperationId: "test-token", OperationToken: "test-token",
		}},
	}
	switch state {
	case "failed":
		want := &history.NexusOperationFailedEventAttributes{ScheduledEventId: 5, RequestId: scheduled.RequestId, Failure: wrapped}
		if event.EventType == enums.EVENT_TYPE_NEXUS_OPERATION_FAILED && proto.Equal(event.GetNexusOperationFailedEventAttributes(), want) {
			return nil
		}
	case "canceled":
		want := &history.NexusOperationCanceledEventAttributes{ScheduledEventId: 5, RequestId: scheduled.RequestId, Failure: wrapped}
		if event.EventType == enums.EVENT_TYPE_NEXUS_OPERATION_CANCELED && proto.Equal(event.GetNexusOperationCanceledEventAttributes(), want) {
			return nil
		}
	}
	return fmt.Errorf("unexpected %s terminal event %v", state, event)
}

func nexusTerminalState(ctx context.Context, db *workerCluster, run string, next int) error {
	key := uuid.MustParse(run)
	raw, err := db.sql(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM executions WHERE run_id=decode('%x','hex') AND next_event_id=%d", key[:], next))
	data, decode := hex.DecodeString(raw)
	var info pb.WorkflowExecutionInfo
	if err != nil || decode != nil || len(data) == 0 || proto.Unmarshal(data, &info) != nil {
		return fmt.Errorf("terminal execution read: %v %v", err, decode)
	}
	if len(info.SubStateMachinesByType["nexusoperations.Operation"].GetMachinesById()) != 0 || len(info.StateMachineTimers) != 0 {
		return fmt.Errorf("terminal operation retained retry state or timers: %v", info.StateMachineTimers)
	}
	return nil
}

func nexusConflict(ctx context.Context, db *workerCluster, run, source, worker, owner string, test nexusLoss, before *history.History, due time.Time,
	read func() (*history.History, error), request func(string, string) (*http.Request, error), post func(string, string, int) error, replace func(string, int) error, observe func(time.Duration) error) error {
	scheduled := before.Events[4].GetNexusOperationScheduledEventAttributes()
	var retry int64
	if test.recovery {
		id, err := nexusRetryRow(ctx, db, run, due)
		if err != nil || id == 0 {
			return fmt.Errorf("missing physical retry before completion: %v", err)
		}
		retry = id
	}
	if err := post(worker, test.outcome, http.StatusBadRequest); err != nil {
		return err
	}
	if test.concurrent {
		winner, err := nexusConcurrent(ctx, source, test.outcome, due, request)
		if err != nil {
			return err
		}
		test.outcome = winner
	} else if err := post(source, test.outcome, http.StatusOK); err != nil {
		return err
	}
	if !time.Now().Before(due) {
		return fmt.Errorf("callback missed retry deadline %s", due)
	}
	terminal := 7
	if test.conflict == "cancel" {
		terminal = 11
	}
	next := terminal + 2
	final, err := read()
	if err != nil || len(final.GetEvents()) != next-1 || !proto.Equal(before.Events[4], final.Events[4]) || final.Events[terminal].GetWorkflowTaskScheduledEventAttributes() == nil {
		return fmt.Errorf("unexpected conflict history: %v %v", final, err)
	}
	started := final.Events[5].GetNexusOperationStartedEventAttributes()
	if test.concurrent {
		terminals := 0
		for _, e := range final.Events {
			switch e.EventType {
			case enums.EVENT_TYPE_NEXUS_OPERATION_COMPLETED, enums.EVENT_TYPE_NEXUS_OPERATION_FAILED, enums.EVENT_TYPE_NEXUS_OPERATION_CANCELED, enums.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT:
				terminals++
			}
		}
		if terminals != 1 {
			return fmt.Errorf("concurrent callback terminal count %d", terminals)
		}
	}
	if started.GetScheduledEventId() != 5 || started.GetRequestId() != scheduled.RequestId || started.GetOperationToken() != "test-token" {
		return fmt.Errorf("unexpected start %v", started)
	}
	if test.conflict == "cancel" {
		requested := final.Events[9].GetNexusOperationCancelRequestedEventAttributes()
		if requested.GetScheduledEventId() != 5 || requested.GetWorkflowTaskCompletedEventId() != 9 {
			return fmt.Errorf("unexpected cancel request %v", requested)
		}
	}
	event := final.Events[terminal-1]
	if test.outcome == "succeeded" {
		result := event.GetNexusOperationCompletedEventAttributes()
		if result.GetScheduledEventId() != 5 || result.GetRequestId() != scheduled.RequestId || !proto.Equal(result.GetResult(), scheduled.Input) {
			return fmt.Errorf("unexpected success %v", result)
		}
	} else if err := nexusTerminalFailure(event, scheduled, test.outcome); err != nil {
		return err
	}
	verify := func() error {
		after, err := read()
		if err != nil || !proto.Equal(final, after) {
			return fmt.Errorf("conflict changed history: %v %v", after, err)
		}
		return nexusTerminalState(ctx, db, run, next)
	}
	if err := verify(); err != nil {
		return err
	}
	previous := "GO_SERVER"
	if owner == "GO_SERVER" {
		previous = "RUST_SERVER"
	}
	for i, ns := range []string{"", source} {
		if (i == 0) == test.recovery {
			if err := replace(previous, next); err != nil {
				return err
			}
			if err := verify(); err != nil {
				return err
			}
		}
		for _, outcome := range []string{"succeeded", "failed", "canceled"} {
			if err := post(ns, outcome, http.StatusNotFound); err != nil {
				return err
			}
			if err := verify(); err != nil {
				return err
			}
		}
	}
	if test.recovery {
		if id, err := nexusRetryRow(ctx, db, run, due); err != nil || id != retry {
			return fmt.Errorf("stale retry after restart: got %d want %d: %v", id, retry, err)
		}
	}
	if !time.Now().Before(due) {
		return fmt.Errorf("conflict takeover missed retry deadline %s", due)
	}
	if err := observe(time.Until(due) + 2*time.Second); err != nil {
		return err
	}
	if test.recovery {
		label := fmt.Sprintf("Nexus stale retry removed owner=%s run=%s task=%d", previous, run, retry)
		if err := awaitRestoreFor(ctx, 20*time.Second, label, func(call context.Context) error {
			id, err := nexusRetryRow(call, db, run, due)
			if err != nil || id != 0 {
				return fmt.Errorf("retry still queued task=%d: %v", id, err)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	if err := verify(); err != nil {
		return err
	}
	if err := replace(owner, next); err != nil {
		return err
	}
	return verify()
}

// Read the persisted deadline before stopping History. Both implementations
// jitter the first retry down by up to 20 percent of the configured 12s.
func nexusRetryDeadline(ctx context.Context, db *workerCluster, run string, scheduled *history.NexusOperationScheduledEventAttributes, cancel bool) (time.Time, error) {
	key := uuid.MustParse(run)
	var due time.Time
	err := awaitRestoreFor(ctx, 5*time.Second, "Nexus retry persisted", func(call context.Context) error {
		raw, err := db.sql(call, fmt.Sprintf("SELECT encode(data,'hex') FROM executions WHERE run_id=decode('%x','hex')", key[:]))
		data, decode := hex.DecodeString(raw)
		var info pb.WorkflowExecutionInfo
		if err != nil || decode != nil || proto.Unmarshal(data, &info) != nil {
			return fmt.Errorf("execution read: %v %v", err, decode)
		}
		nodes := info.SubStateMachinesByType["nexusoperations.Operation"].GetMachinesById()
		if len(nodes) != 1 {
			return fmt.Errorf("operation count %d", len(nodes))
		}
		for _, node := range nodes {
			var op pb.NexusOperationInfo
			if proto.Unmarshal(node.Data, &op) != nil || op.EndpointId != scheduled.EndpointId || op.Endpoint != scheduled.Endpoint || op.RequestId != scheduled.RequestId {
				return fmt.Errorf("operation linkage changed")
			}
			last, next, failed := op.LastAttemptCompleteTime, op.NextAttemptScheduleTime, op.LastAttemptFailure
			if cancel {
				child := node.Children["nexusoperations.Cancelation"].GetMachinesById()[""]
				var c pb.NexusOperationCancellationInfo
				if op.State != server.NEXUS_OPERATION_STATE_STARTED || op.OperationToken != "test-token" || proto.Unmarshal(child.GetData(), &c) != nil || c.State != enums.NEXUS_OPERATION_CANCELLATION_STATE_BACKING_OFF || c.Attempt != 1 || c.RequestedEventId != 10 {
					return fmt.Errorf("cancel state=%v attempt=%d request=%d", c.State, c.Attempt, c.RequestedEventId)
				}
				last, next, failed = c.LastAttemptCompleteTime, c.NextAttemptScheduleTime, c.LastAttemptFailure
			} else if op.State != server.NEXUS_OPERATION_STATE_BACKING_OFF || op.Attempt != 1 {
				return fmt.Errorf("start state=%v attempt=%d", op.State, op.Attempt)
			}
			due = next.AsTime()
			found := false
			for _, group := range info.StateMachineTimers {
				if group.Deadline.AsTime().Equal(due) && group.Scheduled && len(group.Infos) == 1 {
					found = true
				}
			}
			if !found {
				return fmt.Errorf("missing scheduled backoff timer at %s: %v", due, info.StateMachineTimers)
			}
			delay := due.Sub(last.AsTime())
			if failed == nil || delay < 9600*time.Millisecond || delay > 12*time.Second {
				return fmt.Errorf("cancel=%t delay=%v failure=%v", cancel, delay, failed)
			}
			fmt.Printf("Nexus backoff cancel=%t delay=%s due=%s\n", cancel, delay, due.Format(time.RFC3339Nano))
		}
		return nil
	})
	return due, err
}
