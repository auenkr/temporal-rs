package main

import (
	"context"
	"fmt"
	"os"
	"time"

	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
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
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_PLUGIN") != "postgres12" || active.address != "127.0.0.1:7233" || standby.address != "127.0.0.1:8233" || standby.relayAddress != "" || active.name != "active" || standby.name != "standby" {
		return fmt.Errorf("requires isolated Actions global_active and global_standby clusters")
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	desc, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil || !desc.GetIsGlobalNamespace() || desc.GetFailoverVersion() != 1 {
		return fmt.Errorf("initial namespace: %v %v", desc, err)
	}
	ns := desc.NamespaceInfo.Id
	r := smokeStartRequest(name)
	r.WorkflowExecutionTimeout = durationpb.New(8 * time.Minute)
	var start *wf.StartWorkflowExecutionResponse
	if err := awaitRestore(ctx, "started global workflow", func(ctx context.Context) error {
		start, err = active.workflow.StartWorkflowExecution(ctx, r)
		return err
	}); err != nil {
		return err
	}
	ex := &common.WorkflowExecution{WorkflowId: r.WorkflowId, RunId: start.RunId}
	w, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: r.TaskQueue, Identity: r.Identity})
	if err != nil || !proto.Equal(w.GetWorkflowExecution(), ex) {
		return fmt.Errorf("workflow poll: %v", err)
	}
	a := &cmd.ScheduleActivityTaskCommandAttributes{ActivityId: "a", ActivityType: &common.ActivityType{Name: "failover"}, TaskQueue: r.TaskQueue, StartToCloseTimeout: durationpb.New(4 * time.Minute), RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(35 * time.Second), MaximumAttempts: 2}}
	_, err = active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: w.TaskToken, Commands: []*cmd.Command{{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}}}})
	if err != nil {
		return err
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: r.TaskQueue, Identity: r.Identity}
	first, err := active.workflow.PollActivityTaskQueue(ctx, poll)
	if err != nil || first.GetAttempt() != 1 || !proto.Equal(first.GetWorkflowExecution(), ex) {
		return fmt.Errorf("first activity: %v %v", first, err)
	}
	beat := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("resume-offset-47")}}}
	if _, err := active.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: first.TaskToken, Details: beat, Identity: r.Identity}); err != nil {
		return err
	}
	var clients []hs.HistoryServiceClient
	for _, addr := range []string{"127.0.0.1:7234", "127.0.0.1:8234"} {
		conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			return err
		}
		defer conn.Close()
		clients = append(clients, hs.NewHistoryServiceClient(conn))
	}
	read := func(ctx context.Context, i int) (*pb.WorkflowMutableState, error) {
		d, err := clients[i].DescribeMutableState(ctx, &hs.DescribeMutableStateRequest{NamespaceId: ns, Execution: ex})
		return d.GetDatabaseMutableState(), err
	}
	check := func(attempt int32) error {
		return awaitRestore(ctx, fmt.Sprintf("both databases persisted heartbeat attempt=%d next=6", attempt), func(ctx context.Context) error {
			var source *pb.ActivityInfo
			for i := range clients {
				s, err := read(ctx, i)
				ai := s.GetActivityInfos()[5]
				if err != nil || s.GetNextEventId() != 6 || len(s.GetActivityInfos()) != 1 || ai.GetAttempt() != attempt || !proto.Equal(ai.GetLastHeartbeatDetails(), beat) || (ai.StartedEventId == 0) != (attempt == 2) {
					return fmt.Errorf("cell=%d next=%d activity=%v err=%v", i, s.GetNextEventId(), ai, err)
				}
				if attempt == 2 && ai.GetRetryLastFailure().GetMessage() != "retry-once" {
					return fmt.Errorf("missing retry failure: %v", ai)
				}
				if i == 1 && (!proto.Equal(ai.ScheduledTime, source.ScheduledTime) || !proto.Equal(ai.LastHeartbeatUpdateTime, source.LastHeartbeatUpdateTime) || ai.Stamp != source.Stamp || ai.Version != source.Version) {
					return fmt.Errorf("source=%v receiver=%v", source, ai)
				}
				source = ai
			}
			return nil
		})
	}
	if err := check(1); err != nil {
		return err
	}
	failed := &failure.Failure{Message: "retry-once", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "temporary"}}}
	if _, err := active.workflow.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: first.TaskToken, Failure: failed, Identity: r.Identity}); err != nil {
		return err
	}
	if err := check(2); err != nil {
		return err
	}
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
	for n := 1; n <= 3; n++ {
		second, err := standby.workflow.PollActivityTaskQueue(ctx, poll)
		fmt.Printf("promoted poll %d status=%v attempt=%d\n", n, status.Code(err), second.GetAttempt())
		if n < 3 && (status.Code(err) == codes.Canceled || (err == nil && len(second.GetTaskToken()) == 0)) {
			continue
		}
		if err != nil || second.GetAttempt() != 2 || !proto.Equal(second.GetWorkflowExecution(), ex) || !proto.Equal(second.GetHeartbeatDetails(), beat) || second.ActivityId != "a" {
			return fmt.Errorf("retry delivery: %v %v", second, err)
		}
		finish := &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: second.TaskToken, Identity: r.Identity, Result: beat}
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
	s, err := read(ctx, 1)
	if err != nil || len(s.GetActivityInfos()) != 0 || s.GetNextEventId() != 9 {
		return fmt.Errorf("final next=%d pending=%d err=%v", s.GetNextEventId(), len(s.GetActivityInfos()), err)
	}
	h, err := standby.workflow.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: name, Execution: ex})
	events := h.GetHistory().GetEvents()
	if err != nil || len(events) != 8 || events[5].GetActivityTaskStartedEventAttributes().GetAttempt() != 2 || events[6].GetActivityTaskCompletedEventAttributes().GetScheduledEventId() != 5 || !proto.Equal(events[6].GetActivityTaskCompletedEventAttributes().GetResult(), beat) || events[6].Version != 2 {
		return fmt.Errorf("unexpected completion history: %v %v", events, err)
	}
	fmt.Println("promoted retry completed once, old and replayed tokens rejected, database next=9")
	return nil
}
