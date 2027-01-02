package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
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
	for _, target := range []string{"RUST_SERVER", "GO_SERVER"} {
		if _, err := verifyBinary(active.frontend.Process.Pid, frontend); err != nil {
			return err
		}
		if _, err := verifyBinary(active.peers[1].Process.Pid, matching); err != nil {
			return err
		}
		test := nexusLoss{phase: "backoff", recreate: "default"}
		if err := nexusDeliveryCase(ctx, active, db, name, sourceID, worker, target, false, false, test); err != nil {
			return fmt.Errorf("backoff peers=%s target=%s: %w", peers, target, err)
		}
		fmt.Printf("Nexus backoff verified peers=%s target=%s\n", peers, target)
	}
	return nil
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
