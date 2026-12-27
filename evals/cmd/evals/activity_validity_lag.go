package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	rep "go.temporal.io/api/replication/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	replication "go.temporal.io/server/api/replication/v1"
	token "go.temporal.io/server/api/token/v1"
	activity "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type validityGate struct {
	run     string
	held    chan *replication.ReplicationTask
	advance chan struct{}
	release chan struct{}
}

// Read the exact queued retry, without polling it or synthesizing a transition.
func validityTask(ctx context.Context, queue string, stamp int32) (*pb.TaskInfo, error) {
	return queuedValidityTask(ctx, queue, stamp, nil)
}

func queuedValidityTask(ctx context.Context, queue string, stamp int32, original *pb.TaskInfo) (*pb.TaskInfo, error) {
	return inspectQueuedTasks(ctx, queue, stamp, original, 0)
}

func inspectQueuedTasks(ctx context.Context, queue string, stamp int32, original *pb.TaskInfo, expected int) (*pb.TaskInfo, error) {
	cmd := exec.CommandContext(ctx, "psql", "-X", "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", "global_active", "-At", "-v", "queue="+queue)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT encode(data,'hex') FROM (SELECT task_queue_id,data,task_id FROM tasks UNION ALL SELECT task_queue_id,data,task_id FROM tasks_v2) t WHERE position(convert_to(:'queue','UTF8') IN task_queue_id)>0;`)
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	// Task IDs are partition-local. A previous pickup can still have a persisted row.
	var match *pb.TaskInfo
	var stamps []int32
	for _, row := range strings.Fields(string(out)) {
		data, err := hex.DecodeString(row)
		var task pb.AllocatedTaskInfo
		if err != nil || proto.Unmarshal(data, &task) != nil || len(task.GetData().GetComponentRef()) == 0 {
			return nil, fmt.Errorf("invalid queued retry row")
		}
		stamps = append(stamps, task.Data.Stamp)
		if expected > 0 && task.Data.Stamp != stamp {
			return nil, fmt.Errorf("unexpected task stamp %d", task.Data.Stamp)
		}
		if task.Data.Stamp == stamp {
			if original != nil && !bytes.Equal(original.ComponentRef, task.Data.ComponentRef) {
				return nil, fmt.Errorf("replayed retry changed reference")
			}
			if match != nil && original == nil {
				return nil, fmt.Errorf("duplicate queued retry stamp %d", stamp)
			}
			match = task.Data
		}
	}
	if expected > 0 && len(stamps) != expected {
		return nil, fmt.Errorf("expected %d queued tasks, got %v", expected, stamps)
	}
	if match == nil {
		return nil, fmt.Errorf("missing retry stamp %d among %v", stamp, stamps)
	}
	fmt.Printf("Matching retry stamp=%d stored stamps=%v\n", stamp, stamps)
	return match, nil
}

func activityValidityLag(ctx context.Context, active, standby *restoreCluster, clients []hs.HistoryServiceClient) error {
	const name = "standalone-ownership"
	_, err := active.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
		Namespace: name, IsGlobalNamespace: true, ActiveClusterName: active.name,
		Clusters:                         []*rep.ClusterReplicationConfig{{ClusterName: active.name}, {ClusterName: standby.name}},
		WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
	})
	if err != nil {
		return err
	}
	if err := standby.waitState(ctx, name, enums.NAMESPACE_STATE_REGISTERED, ""); err != nil {
		return err
	}
	d, err := standby.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil || d.GetReplicationConfig().GetActiveClusterName() != active.name {
		return fmt.Errorf("standby namespace: %v", err)
	}
	ns := d.GetNamespaceInfo().GetId()
	if strings.HasPrefix(os.Getenv("PICKUP_DELIVERY"), "delivery-unsent-") {
		return unsentTransfer(ctx, active, name, ns)
	}
	attempts := int32(2)
	if os.Getenv("VALIDITY_SOURCE") == "true" {
		attempts = 3
		fmt.Printf("retry lag source mode=%s standby=go\n", os.Getenv("RESTORE_RUST_PEERS"))
	}
	startTimeout := 5 * time.Minute
	if os.Getenv("PICKUP_DELIVERY") != "" {
		attempts = 3
		startTimeout = 15 * time.Second
	}
	id := "lag-" + uuid.NewString()
	q := &tq.TaskQueue{Name: id}
	start, err := active.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{
		Namespace: name, ActivityId: id, RequestId: uuid.NewString(), Identity: "lag-worker",
		ActivityType: &common.ActivityType{Name: "lag"}, TaskQueue: q, RequestEagerExecution: true,
		StartToCloseTimeout: durationpb.New(startTimeout), RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: attempts},
	})
	first := start.GetEagerActivityTask()
	if err != nil || first.GetAttempt() != 1 || first.GetActivityId() != id {
		return fmt.Errorf("eager start: %v", err)
	}
	run := uuid.MustParse(start.GetRunId())
	query := &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: run.String()}
	read := func(attempt int32, state enums.PendingActivityState) (string, error) {
		var rows string
		err := awaitRestore(ctx, fmt.Sprintf("standby run=%s attempt=%d state=%s", run, attempt, state), func(ctx context.Context) error {
			v, err := standby.workflow.DescribeActivityExecution(ctx, query)
			i := v.GetInfo()
			if err != nil || i.GetRunId() != run.String() || i.GetAttempt() != attempt || i.GetRunState() != state {
				return fmt.Errorf("standby attempt=%d state=%s: %v", i.GetAttempt(), i.GetRunState(), err)
			}
			rows, err = standaloneRows(ctx, "global_standby", run)
			return err
		})
		return rows, err
	}
	for attempt := int32(2); attempt <= attempts; attempt++ {
		_, err := read(attempt-1, enums.PENDING_ACTIVITY_STATE_STARTED)
		if err != nil {
			return err
		}
		gate := &validityGate{run: run.String(), held: make(chan *replication.ReplicationTask, 1), advance: make(chan struct{}), release: make(chan struct{})}
		standby.activityRelay.validityLag.Store(gate)
		release := sync.OnceFunc(func() {
			standby.activityRelay.validityLag.Store(nil)
			close(gate.release)
		})
		defer release()
		_, err = active.workflow.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{
			Namespace: name, TaskToken: first.TaskToken, Identity: "lag-worker",
			Failure: &failure.Failure{Message: "retry", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "retry"}}},
		})
		if err != nil {
			return err
		}
		var queued *pb.TaskInfo
		if err := awaitRestore(ctx, "retry queued", func(ctx context.Context) error {
			queued, err = validityTask(ctx, q.Name, attempt)
			return err
		}); err != nil {
			return err
		}
		var ref pb.ChasmComponentRef
		if proto.Unmarshal(queued.ComponentRef, &ref) != nil || ref.GetBusinessId() != id || ref.GetRunId() != run.String() || ref.GetNamespaceId() != ns || ref.GetExecutionVersionedTransition().GetTransitionCount() <= 1 {
			return fmt.Errorf("unexpected Matching reference: %v", ref.GetExecutionVersionedTransition())
		}
		target := ref.ExecutionVersionedTransition
		if target.NamespaceFailoverVersion != 1 || queued.Stamp != attempt || (os.Getenv("RESTORE_RUST_PEERS") != "receiver-reverse" && target.TransitionCount != int64(2*attempt-2)) {
			return fmt.Errorf("unexpected Matching retry %v stamp=%d", target, queued.Stamp)
		}
		deadline := time.After(45 * time.Second)
		for {
			var event *replication.ReplicationTask
			select {
			case event = <-gate.held:
			case <-deadline:
				return fmt.Errorf("no replication task held for %v", target)
			}
			artifact := event.GetSyncVersionedTransitionTaskAttributes().GetVersionedTransitionArtifact()
			snapshot := artifact.GetSyncWorkflowStateSnapshotAttributes().GetState()
			nodes := snapshot.GetChasmNodes()
			info := snapshot.GetExecutionInfo()
			if m := artifact.GetSyncWorkflowStateMutationAttributes().GetStateMutation(); m != nil {
				nodes, info = m.GetUpdatedChasmNodes(), m.GetExecutionInfo()
			}
			var stored activity.ActivityAttemptState
			if node := nodes["LastAttempt"]; node != nil {
				if err := proto.Unmarshal(node.GetData().GetData(), &stored); err != nil {
					return err
				}
			}
			vt := event.GetVersionedTransition()
			fmt.Printf("held run=%s task=%d transition=%v queued=%v stamp=%d snapshot=%t history=%v root=%v attempt=%d storedStamp=%d started=%d\n", run, event.GetSourceTaskId(), vt, target, queued.Stamp, snapshot != nil, info.GetTransitionHistory(), nodes[""].GetMetadata().GetLastUpdateVersionedTransition(), stored.Count, stored.Stamp, stored.StartedStamp)
			if proto.Equal(vt, target) {
				break
			}
			if vt.GetNamespaceFailoverVersion() != 1 || vt.GetTransitionCount() >= target.TransitionCount {
				return fmt.Errorf("held transition %v disagrees with Matching retry %v", vt, target)
			}
			select {
			case gate.advance <- struct{}{}:
			case <-deadline:
				return fmt.Errorf("intermediate task blocked")
			}
		}
		before, err := standaloneRows(ctx, "global_standby", run)
		if err != nil {
			return err
		}
		req := &hs.IsActivityTaskValidRequest{NamespaceId: ns, ComponentRef: queued.ComponentRef, Stamp: queued.Stamp}
		check := func(side int, phase string, code codes.Code, valid bool, msg string) error {
			var p peer.Peer
			resp, err := clients[side].IsActivityTaskValid(ctx, req, grpc.Peer(&p))
			fmt.Printf("validity run=%s phase=%s peer=%v status=%v valid=%t err=%v\n", run, phase, p.Addr, status.Code(err), resp.GetIsValid(), err)
			if p.Addr == nil || p.Addr.String() != []string{"127.0.0.1:7234", "127.0.0.1:8234"}[side] || status.Code(err) != code || status.Convert(err).Message() != msg || resp.GetIsValid() != valid || (resp != nil) != (code == codes.OK) {
				return fmt.Errorf("unexpected %s response: %v %v", phase, resp, err)
			}
			return nil
		}
		if err := check(0, "source", codes.OK, true, ""); err != nil {
			return err
		}
		lagErr := check(1, "held", codes.Unavailable, false, "stale state, please retry")
		var pickup *hs.RecordActivityTaskStartedRequest
		var heldErr error
		if os.Getenv("VALIDITY_PROMOTION") == "true" {
			if err := promoteValidity(ctx, active, standby, clients, name, ns, id); err != nil {
				return err
			}
			if err := check(1, "promoted-held", codes.Unavailable, false, "stale state, please retry"); err != nil {
				return err
			}
			pickup = &hs.RecordActivityTaskStartedRequest{NamespaceId: ns, ComponentRef: queued.ComponentRef, Stamp: queued.Stamp, RequestId: uuid.NewString(), PollRequest: &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: q, Identity: "promoted-worker"}}
			if err := rejectFormerPickup(ctx, clients[0], pickup, run); err != nil {
				return err
			}
			resp, err := clients[1].RecordActivityTaskStarted(ctx, pickup)
			fmt.Printf("promoted held pickup err=%v\n", err)
			if resp != nil || status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "stale state, please retry" {
				heldErr = fmt.Errorf("unexpected held pickup: %v", err)
			}
		}
		if now, err := standaloneRows(ctx, "global_standby", run); err != nil || now != before {
			return fmt.Errorf("standby changed before release: %v", err)
		}
		release()
		if err := awaitRestore(ctx, "durable Matching transition", func(ctx context.Context) error {
			cmd := exec.CommandContext(ctx, "psql", "-X", "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", "global_standby", "-Atc", fmt.Sprintf(`SELECT encode(data,'hex') FROM executions WHERE run_id=decode('%x','hex')`, run[:]))
			cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
			out, err := cmd.Output()
			if err != nil {
				return err
			}
			data, err := hex.DecodeString(strings.TrimSpace(string(out)))
			var info pb.WorkflowExecutionInfo
			if err != nil || proto.Unmarshal(data, &info) != nil || len(info.TransitionHistory) == 0 || !proto.Equal(info.TransitionHistory[len(info.TransitionHistory)-1], target) {
				return fmt.Errorf("standby history %v expected %v", info.TransitionHistory, target)
			}
			return nil
		}); err != nil {
			return err
		}
		after, err := read(attempt, enums.PENDING_ACTIVITY_STATE_SCHEDULED)
		if err != nil || before == after {
			return fmt.Errorf("standby failed to advance: %v", err)
		}
		caughtErr := check(1, "caught-up", codes.OK, true, "")
		if now, err := standaloneRows(ctx, "global_standby", run); err != nil || now != after {
			return fmt.Errorf("validation changed database: %v", err)
		}
		if lagErr != nil || caughtErr != nil {
			return fmt.Errorf("lag=%v catchup=%v", lagErr, caughtErr)
		}
		if os.Getenv("PICKUP_DELIVERY") != "" {
			return matchingDelivery(ctx, active, query, queued, run, q)
		}
		if pickup != nil {
			beforeReplay := func(committed string) error {
				if os.Getenv("VALIDITY_SWAP") != "true" {
					return nil
				}
				if err := swapPickupHistory(ctx, standby); err != nil {
					return err
				}
				rows, err := read(attempt, enums.PENDING_ACTIVITY_STATE_STARTED)
				if err != nil || rows != committed {
					return fmt.Errorf("History replacement changed stored start: %v", err)
				}
				if err := check(1, "replacement-before-replay", codes.OK, false, ""); err != nil {
					return err
				}
				if rows, err := standaloneRows(ctx, "global_standby", run); err != nil || rows != committed {
					return fmt.Errorf("replacement validation changed stored start: %v", err)
				}
				return nil
			}
			var recovered recoveredPickup
			if err := promotedPickup(ctx, clients[1], pickup, run, beforeReplay, &recovered); err != nil {
				return err
			}
			if _, err := read(attempt, enums.PENDING_ACTIVITY_STATE_STARTED); err != nil {
				return err
			}
			if err := check(1, "promoted-picked-up", codes.OK, false, ""); err != nil {
				return err
			}
			if heldErr != nil {
				return heldErr
			}
			if os.Getenv("VALIDITY_COMPLETE") == "true" {
				return recovered.complete(ctx, standby, query, queued, run)
			}
			return nil
		}
		pollCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		task, err := active.workflow.PollActivityTaskQueue(pollCtx, &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: q, Identity: "lag-worker"})
		var t token.Task
		if err != nil || task.GetActivityRunId() != run.String() || task.GetAttempt() != attempt || proto.Unmarshal(task.GetTaskToken(), &t) != nil || !bytes.Equal(t.ComponentRef, queued.ComponentRef) || t.ActivityAttemptStamp != queued.Stamp {
			return fmt.Errorf("retry token mismatch: %v", err)
		}
		if _, err := read(attempt, enums.PENDING_ACTIVITY_STATE_STARTED); err != nil {
			return err
		}
		if err := check(1, "picked-up", codes.OK, false, ""); err != nil {
			return err
		}
		if err := check(0, "source-picked-up", codes.OK, false, ""); err != nil {
			return err
		}
		first = task
	}
	return nil
}
