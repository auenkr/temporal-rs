package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	errorpb "go.temporal.io/api/errordetails/v1"
	failure "go.temporal.io/api/failure/v1"
	rep "go.temporal.io/api/replication/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	ms "go.temporal.io/server/api/matchingservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	partition "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func activityFailback(ctx context.Context, active, standby *restoreCluster, name, ns string, clients []hs.HistoryServiceClient, read func(context.Context, int, *common.WorkflowExecution) (*pb.WorkflowMutableState, error)) error {
	cells := []*restoreCluster{active, standby}
	delayed := os.Getenv("DELAYED_HISTORY_FAILOVER") == "true"
	if delayed {
		if err := delayedHistoryReady(ctx, cells); err != nil {
			return err
		}
	}
	rejectedFor := func(name string, err error, owner int) bool {
		if status.Code(err) != codes.FailedPrecondition {
			return false
		}
		for _, detail := range status.Convert(err).Details() {
			if d, ok := detail.(*errorpb.NamespaceNotActiveFailure); ok && d.Namespace == name && d.CurrentCluster == cells[1-owner].name && d.ActiveCluster == cells[owner].name {
				return true
			}
		}
		return false
	}
	rejected := func(err error, owner int) bool { return rejectedFor(name, err, owner) }
	var during *promotionJoin
	var restartPassive func() error
	// M2's missing-execution signal observes ownership without consuming a token.
	move := func(name, ns string, owner int, version int64) error {
		target := cells[owner].name
		sent := time.Now()
		if _, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, ReplicationConfig: &rep.NamespaceReplicationConfig{ActiveClusterName: target}}); err != nil {
			return err
		}
		if during != nil && os.Getenv("BEFORE_DEMOTION") == "true" {
			if err := during.completeOnce(ctx, clients[1], ns, rejected, sent, time.Now()); err != nil {
				return err
			}
		}
		if during != nil {
			if err := during.first(ctx); err != nil {
				return err
			}
		}
		for _, cell := range cells {
			if err := awaitRestore(ctx, fmt.Sprintf("%s observed version %d", cell.name, version), func(ctx context.Context) error {
				d, err := cell.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
				if err != nil || d.GetNamespaceInfo().GetId() != ns || !d.GetIsGlobalNamespace() || d.GetFailoverVersion() != version || d.GetReplicationConfig().GetActiveClusterName() != target {
					return fmt.Errorf("namespace %v: %v", d, err)
				}
				return nil
			}); err != nil {
				return err
			}
		}
		if restartPassive != nil {
			if err := restartPassive(); err != nil {
				return err
			}
			restartPassive = nil
		}
		if during != nil {
			if err := during.stale(ctx, clients[1], ns, rejected); err != nil {
				return err
			}
		}
		for shard := uint32(1); shard <= 4; shard++ {
			id := uuid.NewString()
			for farm.Fingerprint32([]byte(ns+"_"+id))%4+1 != shard {
				id = uuid.NewString()
			}
			probe := &hs.SignalWorkflowExecutionRequest{NamespaceId: ns, SignalRequest: &wf.SignalWorkflowExecutionRequest{Namespace: name, WorkflowExecution: &common.WorkflowExecution{WorkflowId: id}, SignalName: "failback-probe", RequestId: uuid.NewString()}}
			if err := awaitRestore(ctx, fmt.Sprintf("owner=%s shard=%d", target, shard), func(ctx context.Context) error {
				_, old := clients[1-owner].SignalWorkflowExecution(ctx, probe)
				_, current := clients[owner].SignalWorkflowExecution(ctx, probe)
				if !rejectedFor(name, old, owner) || status.Code(current) != codes.NotFound {
					return fmt.Errorf("old=%v current=%v", old, current)
				}
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	}
	if os.Getenv("ACTIVITY_RETRY_ROLLBACK") == "true" {
		fixture := &continuityFixture{name: name, ns: ns}
		if err := fixture.beginHandoff(ctx, active, standby); err != nil {
			return err
		}
		defer os.RemoveAll(fixture.dir)
		if os.Getenv("RUNNING_CANCEL") == "true" {
			if os.Getenv("ROLLBACK_CANCEL") == "true" || os.Getenv("ROLLBACK_OVERDUE") == "true" {
				return fmt.Errorf("running cancellation requires a separate handoff")
			}
			if err := fixture.requestActivityCancel(ctx, active); err != nil {
				return err
			}
			if err := awaitRestore(ctx, "running cancellation request replicated", func(call context.Context) error {
				for index := range cells {
					state, err := read(call, index, fixture.inflight.execution)
					info := state.GetActivityInfos()[5]
					if err != nil || state.GetNextEventId() != 11 || !info.GetCancelRequested() || info.CancelRequestId != 10 || info.StartedEventId == 0 || info.Attempt != 1 || !proto.Equal(info.LastHeartbeatDetails, fixture.inflight.beat) {
						return fmt.Errorf("cell %d pending cancellation: %v %v", index, info, err)
					}
				}
				return nil
			}); err != nil {
				return err
			}
			if err := move(name, ns, 1, 2); err != nil {
				return err
			}
			return fixture.finishRunningCancel(ctx, active, standby)
		}
		if err := move(name, ns, 1, 2); err != nil {
			return err
		}
		return fixture.finishRetry(ctx, active, standby, func(timing *retryTiming) error {
			pending := func(call context.Context) error {
				for index := range cells {
					state, err := read(call, index, fixture.inflight.execution)
					info := state.GetActivityInfos()[5]
					if err != nil || state.GetNextEventId() != 6 || info.GetAttempt() != 2 || info.Stamp != 1 || info.StartedEventId != 0 ||
						!info.ScheduledTime.AsTime().Equal(timing.due) || !proto.Equal(info.LastHeartbeatDetails, fixture.inflight.beat) || info.GetRetryLastFailure().GetMessage() != "retry after effect" {
						return fmt.Errorf("cell %d pending retry mismatch: %v %v", index, info, err)
					}
				}
				return nil
			}
			if err := awaitRestore(ctx, "pending retry replicated before rollback", pending); err != nil {
				return err
			}
			if !time.Now().Before(timing.due) {
				return fmt.Errorf("retry already due before rollback")
			}
			overdue := os.Getenv("ROLLBACK_OVERDUE") == "true"
			if os.Getenv("ROLLBACK_CANCEL") == "true" {
				if overdue {
					return fmt.Errorf("cancellation requires rollback before retry expiry")
				}
				if err := fixture.cancelPendingRetry(ctx, standby, active, timing.due); err != nil {
					return err
				}
				return move(name, ns, 0, 11)
			}
			if overdue {
				var err error
				restartPassive, err = standby.stopThroughRetry(ctx, timing)
				if err != nil {
					return err
				}
				probe := &common.WorkflowExecution{WorkflowId: shardOnePrefixed(ns, "rollback-probe-")}
				if err := fixture.rejectFormerOwner(ctx, active, standby, probe); err != nil {
					return err
				}
				fmt.Printf("retry expired without serving owner overdue=%s\n", time.Since(timing.due))
			}
			if err := move(name, ns, 0, 11); err != nil {
				return err
			}
			if os.Getenv("ROLLBACK_EXPIRED") == "true" {
				return nil
			}
			if err := pending(ctx); err != nil {
				return err
			}
			if !overdue && !time.Now().Before(timing.due) {
				return fmt.Errorf("rollback missed pending retry window")
			}
			fmt.Printf("rollback fenced version=11 remaining=%s\n", time.Until(timing.due))
			return nil
		})
	}
	// Go Matching unloads existing partitions asynchronously on namespace
	// promotion. Observe a disposable root disappear before opening the real
	// poll, which would otherwise return an empty successful response on unload.
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:8235", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	matching := ms.NewMatchingServiceClient(conn)
	probe := &ms.DescribeTaskQueuePartitionRequest{
		NamespaceId: ns, TaskQueuePartition: &partition.TaskQueuePartition{TaskQueue: "promotion-" + uuid.NewString(), TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW},
		Versions: &tq.TaskQueueVersionSelection{Unversioned: true}, ReportStats: true,
	}
	if _, err := matching.DescribeTaskQueuePartition(ctx, probe); err != nil {
		return fmt.Errorf("load matching promotion probe: %w", err)
	}
	probe.OnlyIfLoaded = true
	if err := move(name, ns, 1, 2); err != nil {
		return err
	}
	if err := awaitRestore(ctx, "Matching unloaded pre-promotion partition", func(ctx context.Context) error {
		_, err := matching.DescribeTaskQueuePartition(ctx, probe)
		if status.Code(err) == codes.FailedPrecondition && status.Convert(err).Message() == "partition was not loaded" {
			return nil
		}
		return fmt.Errorf("waiting for Matching promotion: %v", err)
	}); err != nil {
		return err
	}
	if delayed && os.Getenv("PROMOTION_DURING_JOIN") == "true" {
		if err := awaitPromotedWorker(ctx, name); err != nil {
			return err
		}
	}
	held, err := beginFailoverActivity(ctx, standby, name)
	if err != nil {
		return err
	}
	ex := held.execution
	pending := func(ctx context.Context) error {
		for i := range cells {
			s, err := read(ctx, i, ex)
			ai := s.GetActivityInfos()[5]
			if err != nil || s.GetNextEventId() != 6 || len(s.GetActivityInfos()) != 1 || ai.GetVersion() != 2 || ai.GetAttempt() != 1 || ai.GetStartedEventId() == 0 || !proto.Equal(ai.GetLastHeartbeatDetails(), held.beat) {
				return fmt.Errorf("cell=%d next=%d pending=%v err=%v", i, s.GetNextEventId(), ai, err)
			}
		}
		return nil
	}
	if err := awaitRestore(ctx, "both cells persisted promoted heartbeat", pending); err != nil {
		return err
	}
	implicit := os.Getenv("FAILBACK_IMPLICIT") == "true"
	if delayed && os.Getenv("PROMOTION_DURING_JOIN") == "true" {
		during, err = beginPromotionJoin(ctx, cells, name, held)
		if err != nil {
			return err
		}
		defer during.conn.Close()
	}
	if err := move(name, ns, 0, 11); err != nil {
		return err
	}
	if during != nil {
		if during.race.accepted {
			return during.verifyAccepted(ctx, cells, clients, ns)
		}
		if err := during.recoverRead(ctx, cells); err != nil {
			return err
		}
		if err := pending(ctx); err != nil {
			return err
		}
		during = nil
	}
	// Capture each database independently. Replication can project different
	// worker metadata onto the two copies of the same checkpoint.
	var before [2]*pb.ActivityInfo
	for i := range cells {
		s, err := read(ctx, i, ex)
		if err != nil || s.GetActivityInfos()[5].GetLastHeartbeatUpdateTime() == nil {
			return fmt.Errorf("heartbeat baseline cell=%d: %v", i, err)
		}
		before[i] = s.GetActivityInfos()[5]
	}
	bad := false
	routes := []string{"token", "id"}
	if implicit {
		routes = []string{"id-current"}
	}
	for _, route := range routes {
		identity := "stale-" + route
		details := &common.Payloads{Payloads: []*common.Payload{{Data: []byte(identity)}}}
		var writeErr error
		if route == "token" {
			_, writeErr = standby.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{
				Namespace: name, TaskToken: held.first.TaskToken, Identity: identity, Details: details,
			})
		} else {
			runID := ex.RunId
			if implicit {
				runID = ""
			}
			_, writeErr = standby.workflow.RecordActivityTaskHeartbeatById(ctx, &wf.RecordActivityTaskHeartbeatByIdRequest{
				Namespace: name, WorkflowId: ex.WorkflowId, RunId: runID, ActivityId: held.first.ActivityId, Identity: identity, Details: details,
			})
		}
		guard := pending(ctx)
		for i := range cells {
			s, err := read(ctx, i, ex)
			ai := s.GetActivityInfos()[5]
			old := before[i]
			unchanged := err == nil && proto.Equal(ai.GetLastHeartbeatDetails(), old.LastHeartbeatDetails) && proto.Equal(ai.GetLastHeartbeatUpdateTime(), old.LastHeartbeatUpdateTime) && ai.GetRetryLastWorkerIdentity() == old.RetryLastWorkerIdentity
			fmt.Printf("stale heartbeat route=%s code=%v typed=%t cell=%d unchanged=%t pending=%v read=%v\n", route, status.Code(writeErr), rejected(writeErr, 0), i, unchanged, guard, err)
			bad = bad || !rejected(writeErr, 0) || !unchanged || guard != nil
		}
	}
	if bad {
		return fmt.Errorf("former owner heartbeat status or checkpoint mismatch")
	}
	// All three responses use the same live token. Ownership must be checked
	// before retry scheduling or cancellation-request validation.
	_, err = clients[1].RespondActivityTaskFailed(ctx, &hs.RespondActivityTaskFailedRequest{
		NamespaceId: ns, FailedRequest: &wf.RespondActivityTaskFailedRequest{
			Namespace: name, TaskToken: held.first.TaskToken, Identity: held.poll.Identity,
			Failure: &failure.Failure{Message: "stale-owner", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "temporary"}}},
		},
	})
	if !rejected(err, 0) {
		return fmt.Errorf("previous owner failure response: %v", err)
	}
	if err := pending(ctx); err != nil {
		return err
	}
	_, err = clients[1].RespondActivityTaskCanceled(ctx, &hs.RespondActivityTaskCanceledRequest{
		NamespaceId: ns, CancelRequest: &wf.RespondActivityTaskCanceledRequest{Namespace: name, TaskToken: held.first.TaskToken, Identity: held.poll.Identity, Details: held.beat},
	})
	if !rejected(err, 0) {
		return fmt.Errorf("previous owner cancellation response: %v", err)
	}
	if err := pending(ctx); err != nil {
		return err
	}
	finish := &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: held.first.TaskToken, Identity: held.poll.Identity, Result: held.beat}
	_, err = clients[1].RespondActivityTaskCompleted(ctx, &hs.RespondActivityTaskCompletedRequest{NamespaceId: ns, CompleteRequest: finish})
	if !rejected(err, 0) {
		return fmt.Errorf("previous owner accepted or misclassified live completion: %v", err)
	}
	if err := pending(ctx); err != nil {
		return err
	}
	fmt.Println("previous owner rejected failed, canceled and completed responses, both cells unchanged")
	if _, err := active.workflow.RespondActivityTaskCompleted(ctx, finish); err != nil {
		return fmt.Errorf("failback completion: %w", err)
	}
	if _, err := active.workflow.RespondActivityTaskCompleted(ctx, finish); status.Code(err) != codes.NotFound {
		return fmt.Errorf("failback replay: %v", err)
	}
	verify := func(ctx context.Context) error {
		s, err := read(ctx, 0, ex)
		if err != nil || s.GetNextEventId() != 9 || len(s.GetActivityInfos()) != 0 {
			return fmt.Errorf("next=%d pending=%d err=%v", s.GetNextEventId(), len(s.GetActivityInfos()), err)
		}
		h, err := active.workflow.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: name, Execution: ex})
		e := h.GetHistory().GetEvents()
		if err != nil || len(e) != 8 || len(h.GetNextPageToken()) != 0 || e[4].Version != 2 || e[5].GetActivityTaskStartedEventAttributes().GetAttempt() != 1 || e[6].Version != 11 || e[6].GetActivityTaskCompletedEventAttributes().GetScheduledEventId() != 5 || e[6].GetActivityTaskCompletedEventAttributes().GetStartedEventId() != 6 || !proto.Equal(e[6].GetActivityTaskCompletedEventAttributes().GetResult(), held.beat) {
			return fmt.Errorf("failback history=%v err=%v", e, err)
		}
		return nil
	}
	if err := verify(ctx); err != nil {
		return err
	}
	until := time.Now().Add(12 * time.Second)
	for time.Now().Before(until) {
		// Frontend reserves time to return an empty long poll before its deadline.
		short, cancel := context.WithDeadline(ctx, until.Add(2*time.Second))
		extra, err := active.workflow.PollActivityTaskQueue(short, held.poll)
		cancel()
		if len(extra.GetTaskToken()) != 0 || extra.GetWorkflowExecution() != nil || (err != nil && status.Code(err) != codes.DeadlineExceeded) || ctx.Err() != nil {
			return fmt.Errorf("unexpected failback poll: %v %v parent=%v", extra, err, ctx.Err())
		}
	}
	if err := verify(ctx); err != nil {
		return err
	}
	if delayed {
		if err := awaitRestore(ctx, "both databases persisted failback completion", func(ctx context.Context) error {
			for i := range cells {
				s, err := read(ctx, i, ex)
				if err != nil || s.GetNextEventId() != 9 || len(s.GetActivityInfos()) != 0 {
					return fmt.Errorf("cell=%d next=%d pending=%d err=%v", i, s.GetNextEventId(), len(s.GetActivityInfos()), err)
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if err := delayedHistoryReads(ctx, cells, name, ex); err != nil {
			return err
		}
	}
	fmt.Printf("failback run=%s version=11 single completion, replay rejected, no extra delivery, next=9\n", ex.RunId)
	terminal := os.Getenv("FAILBACK_TERMINAL") == "true"
	if !implicit && !terminal {
		return nil
	}
	// Global CHASM requires state-based replication. Only this namespace enables it.
	const standalone = "standalone-ownership"
	_, err = active.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
		Namespace: standalone, IsGlobalNamespace: true, ActiveClusterName: active.name,
		Clusters:                         []*rep.ClusterReplicationConfig{{ClusterName: active.name}, {ClusterName: standby.name}},
		WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
	})
	if err != nil {
		return err
	}
	if err := standby.waitState(ctx, standalone, enums.NAMESPACE_STATE_REGISTERED, ""); err != nil {
		return err
	}
	d, err := standby.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: standalone})
	if err != nil {
		return err
	}
	id := d.GetNamespaceInfo().GetId()
	if os.Getenv("FAILBACK_PROMOTED_TIMEOUT") == "true" {
		return promotedTimeout(ctx, active, standby, standalone, id, held,
			func() error { return move(standalone, id, 1, 2) },
			func() error { return move(standalone, id, 0, 11) })
	}
	if terminal {
		if os.Getenv("FAILBACK_RUN_CLOCK") == "true" {
			if err := move(standalone, id, 1, 2); err != nil {
				return err
			}
			return activityRunClock(ctx, standby, active, standalone, id, held)
		}
		if os.Getenv("FAILBACK_RUN_CONFLICT") == "true" {
			return differentActivityRuns(ctx, active, standby, standalone, id, held, func(owner int, version int64) error { return move(standalone, id, owner, version) })
		}
		if os.Getenv("FAILBACK_CLOSED_FORK") == "true" {
			return closedActivityFork(ctx, active, standby, standalone, held, func(owner int, version int64) error { return move(standalone, id, owner, version) })
		}
		if os.Getenv("FAILBACK_DIVERGENCE") == "true" {
			return divergentActivity(ctx, active, standby, standalone, held, func(owner int, version int64) error { return move(standalone, id, owner, version) })
		}
		return standaloneTerminals(ctx, active, standby, standalone, id, held, func(owner int, version int64) error { return move(standalone, id, owner, version) })
	}
	if err := move(standalone, id, 1, 2); err != nil {
		return err
	}
	check, err := prepareStandaloneHeartbeat(ctx, standby, active, standalone, held, func(err error, owner int) bool { return rejectedFor(standalone, err, owner) })
	if err != nil {
		return err
	}
	if err := move(standalone, id, 0, 11); err != nil {
		return err
	}
	return check()
}
