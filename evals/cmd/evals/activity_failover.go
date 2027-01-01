package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	errorpb "go.temporal.io/api/errordetails/v1"
	failure "go.temporal.io/api/failure/v1"
	rep "go.temporal.io/api/replication/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func activityFailover(ctx context.Context, active, standby *restoreCluster, name string) error {
	direct := active.address == "127.0.0.1:7233" && standby.relayAddress == ""
	relayed := os.Getenv("FAILBACK_INCREMENTAL") == "true" && standby.activityRelay != nil && standby.activityRelay.source == active.conn && active.conn.Target() == "127.0.0.1:7233" && active.address == standby.relayAddress
	divergent := os.Getenv("FAILBACK_DIVERGENCE") == "true" && active.activityRelay != nil && standby.activityRelay != nil && active.activityRelay.source == active.conn && standby.activityRelay.source == standby.conn && active.conn.Target() == "127.0.0.1:7233" && standby.conn.Target() == "127.0.0.1:8233" && active.address == standby.relayAddress
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_PLUGIN") != "postgres12" || (!direct && !relayed && !divergent) || standby.address != "127.0.0.1:8233" || active.name != "active" || standby.name != "standby" {
		return fmt.Errorf("requires isolated Actions global_active and global_standby clusters")
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	desc, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil || !desc.GetIsGlobalNamespace() || desc.GetFailoverVersion() != 1 {
		return fmt.Errorf("initial namespace: %v %v", desc, err)
	}
	ns := desc.NamespaceInfo.Id
	var clients []hs.HistoryServiceClient
	for _, addr := range []string{"127.0.0.1:7234", "127.0.0.1:8234"} {
		conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			return err
		}
		defer conn.Close()
		clients = append(clients, hs.NewHistoryServiceClient(conn))
	}
	read := func(ctx context.Context, i int, ex *common.WorkflowExecution) (*pb.WorkflowMutableState, error) {
		d, err := clients[i].DescribeMutableState(ctx, &hs.DescribeMutableStateRequest{NamespaceId: ns, Execution: ex})
		return d.GetDatabaseMutableState(), err
	}
	if os.Getenv("VALIDITY_LAG") == "true" {
		if !relayed {
			return fmt.Errorf("validity lag requires an active replication relay")
		}
		return activityValidityLag(ctx, active, standby, clients)
	}
	if os.Getenv("ACTIVITY_INACTIVE_START") == "true" {
		return activityInactiveStart(ctx, active, standby, name, ns, clients, read)
	}
	if os.Getenv("ACTIVITY_MATCHING_START") == "true" {
		return activityMatchingStart(ctx, active, standby, name, ns, clients, read)
	}
	if os.Getenv("ACTIVITY_FAILBACK") == "true" {
		return activityFailback(ctx, active, standby, name, ns, clients, read)
	}
	var due time.Time
	mode := os.Getenv("ACTIVITY_PROMOTION")
	check := func(probe *failoverActivity, attempt int32) error {
		return awaitRestore(ctx, fmt.Sprintf("both databases persisted heartbeat attempt=%d next=6", attempt), func(ctx context.Context) error {
			var source *pb.ActivityInfo
			for i := range clients {
				s, err := read(ctx, i, probe.execution)
				ai := s.GetActivityInfos()[5]
				if err != nil || s.GetNextEventId() != 6 || len(s.GetActivityInfos()) != 1 || ai.GetAttempt() != attempt || !proto.Equal(ai.GetLastHeartbeatDetails(), probe.beat) || (ai.StartedEventId == 0) != (attempt == 2) {
					return fmt.Errorf("cell=%d next=%d activity=%v err=%v", i, s.GetNextEventId(), ai, err)
				}
				if attempt == 2 && ai.GetRetryLastFailure().GetMessage() != "retry-once" {
					return fmt.Errorf("missing retry failure: %v", ai)
				}
				if i == 1 && (!proto.Equal(ai.ScheduledTime, source.ScheduledTime) || !proto.Equal(ai.LastHeartbeatUpdateTime, source.LastHeartbeatUpdateTime) || ai.Stamp != source.Stamp || ai.Version != source.Version) {
					return fmt.Errorf("source=%v receiver=%v", source, ai)
				}
				if i == 0 && attempt == 1 {
					probe.initialStamp = ai.Stamp
				}
				if attempt == 2 {
					want := probe.initialStamp
					if mode == "stamped" || mode == "stamped-repeat" {
						want++
					}
					if ai.Stamp != want {
						return fmt.Errorf("cell=%d retry stamp=%d want=%d", i, ai.Stamp, want)
					}
					if ai.ScheduledTime == nil {
						return fmt.Errorf("missing persisted retry time")
					}
					if !due.IsZero() && !due.Equal(ai.ScheduledTime.AsTime()) {
						return fmt.Errorf("retry deadline changed from %v to %v", due, ai.ScheduledTime)
					}
					due = ai.ScheduledTime.AsTime()
				}
				source = ai
			}
			return nil
		})
	}
	held, err := beginFailoverActivity(ctx, active, name)
	if err != nil {
		return err
	}
	if err := check(held, 1); err != nil {
		return err
	}
	retry, err := beginFailoverActivity(ctx, active, name)
	if err != nil {
		return err
	}
	if err := check(retry, 1); err != nil {
		return err
	}
	first, poll, ex, beat := retry.first, retry.poll, retry.execution, retry.beat
	failed := &failure.Failure{Message: "retry-once", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "temporary"}}}
	before := time.Now()
	if _, err := active.workflow.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: first.TaskToken, Failure: failed, Identity: poll.Identity}); err != nil {
		return err
	}
	after := time.Now()
	if err := check(retry, 2); err != nil {
		return err
	}
	scheduled := due.Add(-35 * time.Second)
	fmt.Printf("retry mode=%s source_due=%s inferred_failure_from_send=%v ack_from_inferred_failure=%v replicated_offset=%v\n", mode, due.UTC().Format(time.RFC3339Nano), scheduled.Sub(before), after.Sub(scheduled), time.Since(due))
	if scheduled.Before(before) || scheduled.After(after) {
		return fmt.Errorf("source backoff outside failure RPC window [%v, %v]", before, after)
	}
	if mode == "delayed" || mode == "delayed-repeat" {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(12 * time.Second):
		}
	}
	fmt.Printf("promotion requested offset=%v\n", time.Since(due))
	if _, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, ReplicationConfig: &rep.NamespaceReplicationConfig{ActiveClusterName: standby.name}}); err != nil {
		return err
	}
	for _, c := range []*restoreCluster{active, standby} {
		if err := awaitRestore(ctx, c.name+" observed promotion", func(ctx context.Context) error {
			d, err := c.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
			if err != nil || d.GetNamespaceInfo().GetId() != ns || d.GetFailoverVersion() != 2 || d.GetReplicationConfig().GetActiveClusterName() != standby.name {
				return fmt.Errorf("namespace: %v %v", d, err)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	// DescribeNamespace reads persistence. Check each affected History shard's
	// independent ownership view before spending the original activity token.
	seen := map[uint32]bool{}
	shard := func(id string) uint32 { return farm.Fingerprint32([]byte(ns+"_"+id))%4 + 1 }
	for _, activity := range []*failoverActivity{held, retry} {
		if os.Getenv("ACTIVITY_OWNER_TRACE") != "true" {
			break
		}
		id := shard(activity.execution.WorkflowId)
		if seen[id] {
			continue
		}
		seen[id] = true
		missing := uuid.NewString()
		for shard(missing) != id {
			missing = uuid.NewString()
		}
		probe := &hs.SignalWorkflowExecutionRequest{NamespaceId: ns, SignalRequest: &wf.SignalWorkflowExecutionRequest{
			Namespace: name, WorkflowExecution: &common.WorkflowExecution{WorkflowId: missing},
			SignalName: "promotion-probe", RequestId: uuid.NewString(),
		}}
		if err := awaitRestore(ctx, fmt.Sprintf("activity History ownership shard=%d", id), func(ctx context.Context) error {
			_, old := clients[0].SignalWorkflowExecution(ctx, probe)
			_, current := clients[1].SignalWorkflowExecution(ctx, probe)
			fmt.Printf("activity ownership shard=%d old=%v new=%v\n", id, old, current)
			if old == nil {
				return fmt.Errorf("shard %d old owner accepted missing execution", id)
			}
			for _, detail := range status.Convert(old).Details() {
				if d, ok := detail.(*errorpb.NamespaceNotActiveFailure); ok && d.Namespace == name && d.CurrentCluster == active.name && d.ActiveCluster == standby.name && status.Code(current) == codes.NotFound {
					return nil
				}
			}
			return fmt.Errorf("shard %d promotion pending: old=%v new=%v", id, old, current)
		}); err != nil {
			return err
		}
	}
	if len(seen) > 0 {
		fmt.Printf("activity ownership ready shards=%d offset=%v\n", len(seen), time.Since(due))
	}
	verify := func(ex *common.WorkflowExecution, beat *common.Payloads, attempt int32) error {
		s, err := read(ctx, 1, ex)
		if err != nil || len(s.GetActivityInfos()) != 0 || s.GetNextEventId() != 9 {
			return fmt.Errorf("final next=%d pending=%d err=%v", s.GetNextEventId(), len(s.GetActivityInfos()), err)
		}
		h, err := standby.workflow.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: name, Execution: ex})
		events := h.GetHistory().GetEvents()
		if err != nil || len(events) != 8 || events[5].GetActivityTaskStartedEventAttributes().GetAttempt() != attempt || events[6].GetActivityTaskCompletedEventAttributes().GetScheduledEventId() != 5 || !proto.Equal(events[6].GetActivityTaskCompletedEventAttributes().GetResult(), beat) || events[6].Version != 2 {
			return fmt.Errorf("unexpected completion history: %v %v", events, err)
		}
		return nil
	}
	if err := check(held, 1); err != nil {
		return err
	}
	if err := check(retry, 2); err != nil {
		return err
	}
	resume := &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: held.first.TaskToken, Identity: held.poll.Identity, Result: held.beat}
	if _, err := standby.workflow.RespondActivityTaskCompleted(ctx, resume); err != nil {
		return fmt.Errorf("in-flight token after promotion: %w", err)
	}
	if _, err := standby.workflow.RespondActivityTaskCompleted(ctx, resume); status.Code(err) != codes.NotFound {
		return fmt.Errorf("in-flight replay: %v", err)
	}
	if err := verify(held.execution, held.beat, 1); err != nil {
		return err
	}
	fmt.Println("in-flight token completed once after promotion and replay rejected")
	for n := 1; n <= 3; n++ {
		pollStart := time.Now()
		second, err := standby.workflow.PollActivityTaskQueue(ctx, poll)
		delivered := time.Now()
		fmt.Printf("promoted poll %d status=%v attempt=%d offset_from_persisted_retry=%v\n", n, status.Code(err), second.GetAttempt(), time.Since(due))
		if n < 3 && (status.Code(err) == codes.Canceled || (err == nil && len(second.GetTaskToken()) == 0)) {
			continue
		}
		if err != nil || second.GetAttempt() != 2 || !proto.Equal(second.GetWorkflowExecution(), ex) || !proto.Equal(second.GetHeartbeatDetails(), beat) || second.ActivityId != "a" {
			return fmt.Errorf("retry delivery: %v %v", second, err)
		}
		if second.StartedTime == nil || second.CurrentAttemptScheduledTime == nil || !second.CurrentAttemptScheduledTime.AsTime().Equal(due) {
			return fmt.Errorf("invalid retry timestamps: started=%v scheduled=%v due=%v", second.StartedTime, second.CurrentAttemptScheduledTime, due)
		}
		started := second.StartedTime.AsTime()
		fmt.Printf("retry eligibility poll_offset=%v history_start_offset=%v delivery_offset=%v early=%t\n", pollStart.Sub(due), started.Sub(due), delivered.Sub(due), started.Before(due))
		if _, err := standby.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: first.TaskToken, Identity: poll.Identity}); status.Code(err) != codes.NotFound {
			return fmt.Errorf("superseded attempt while retry running: %v", err)
		}
		finish := &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: second.TaskToken, Identity: poll.Identity, Result: beat}
		if _, err := standby.workflow.RespondActivityTaskCompleted(ctx, finish); err != nil {
			return err
		}
		for _, token := range [][]byte{first.TaskToken, second.TaskToken} {
			finish.TaskToken = token
			if _, err := standby.workflow.RespondActivityTaskCompleted(ctx, finish); status.Code(err) != codes.NotFound {
				return fmt.Errorf("duplicate completion: %v", err)
			}
		}
		break
	}
	if err := verify(ex, beat, 2); err != nil {
		return err
	}
	// A stale transfer can dispatch before backoff ends. Observe the retry
	// queue past the persisted deadline even if the first poll returned early.
	for _, probe := range []*failoverActivity{retry, held} {
		until := time.Now().Add(5 * time.Second)
		if probe == retry && due.Add(5*time.Second).After(until) {
			until = due.Add(5 * time.Second)
		}
		for time.Now().Before(until) {
			short, cancel := context.WithDeadline(ctx, until.Add(2*time.Second))
			extra, err := standby.workflow.PollActivityTaskQueue(short, probe.poll)
			cancel()
			if len(extra.GetTaskToken()) != 0 || extra.GetWorkflowExecution() != nil || (err != nil && status.Code(err) != codes.DeadlineExceeded) {
				return fmt.Errorf("unexpected duplicate delivery: %v %v", extra, err)
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
		fmt.Printf("no additional activity on %s offset_from_persisted_retry=%v\n", probe.execution.RunId, time.Since(due))
	}
	fmt.Println("promoted retry completed once, old and replayed tokens rejected, database next=9")
	return nil
}

type failoverActivity struct {
	execution    *common.WorkflowExecution
	poll         *wf.PollActivityTaskQueueRequest
	first        *wf.PollActivityTaskQueueResponse
	beat         *common.Payloads
	initialStamp int32
}

func beginFailoverActivity(ctx context.Context, active *restoreCluster, name string) (*failoverActivity, error) {
	return startFailoverActivity(ctx, active, name, smokeStartRequest(name))
}

func startFailoverActivity(ctx context.Context, active *restoreCluster, name string, r *wf.StartWorkflowExecutionRequest) (*failoverActivity, error) {
	r.WorkflowExecutionTimeout = durationpb.New(8 * time.Minute)
	var start *wf.StartWorkflowExecutionResponse
	var err error
	if err := awaitRestore(ctx, "started global workflow", func(ctx context.Context) error {
		start, err = active.workflow.StartWorkflowExecution(ctx, r)
		return err
	}); err != nil {
		return nil, err
	}
	ex := &common.WorkflowExecution{WorkflowId: r.WorkflowId, RunId: start.RunId}
	w, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: r.TaskQueue, Identity: r.Identity})
	if err != nil || !proto.Equal(w.GetWorkflowExecution(), ex) {
		return nil, fmt.Errorf("workflow poll queue=%s expected=%v got=%v token_bytes=%d started=%d err=%v", r.TaskQueue.Name, ex, w.GetWorkflowExecution(), len(w.GetTaskToken()), w.GetStartedEventId(), err)
	}
	a := &cmd.ScheduleActivityTaskCommandAttributes{ActivityId: "a", ActivityType: &common.ActivityType{Name: "failover"}, TaskQueue: r.TaskQueue, StartToCloseTimeout: durationpb.New(4 * time.Minute), RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(35 * time.Second), MaximumAttempts: 2}}
	if os.Getenv("ROLLBACK_EXPIRED") == "true" {
		a.ScheduleToCloseTimeout = durationpb.New(55 * time.Second)
		a.StartToCloseTimeout = durationpb.New(45 * time.Second)
	}
	_, err = active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: w.TaskToken, Commands: []*cmd.Command{{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}}}})
	if err != nil {
		return nil, err
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: r.TaskQueue, Identity: r.Identity}
	first, err := active.workflow.PollActivityTaskQueue(ctx, poll)
	if err != nil || first.GetAttempt() != 1 || !proto.Equal(first.GetWorkflowExecution(), ex) {
		return nil, fmt.Errorf("first activity: %v %v", first, err)
	}
	beat := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("resume-" + ex.RunId)}}}
	if _, err := active.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: first.TaskToken, Details: beat, Identity: r.Identity}); err != nil {
		return nil, err
	}
	return &failoverActivity{execution: ex, poll: poll, first: first, beat: beat}, nil
}
