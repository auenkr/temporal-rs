package main

import (
	"context"
	"fmt"
	"os"
	"time"

	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func nativeStream(ctx context.Context, active, standby *restoreCluster, name string) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_PLUGIN") != "postgres12" || standby.relayAddress != "" || active.address != "127.0.0.1:7233" {
		return fmt.Errorf("native stream requires isolated unproxied Actions clusters")
	}
	desc, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	defaults := os.Getenv("NATIVE_STANDBY") == "true"
	limit := 90 * time.Second
	if defaults {
		limit = 7 * time.Minute
	}
	if err := awaitRestoreFor(ctx, limit, "native standby acknowledged initial watermark", func(ctx context.Context) error {
		_, next, err := pollCheckpoint(ctx)
		if err != nil || next <= 0 {
			return fmt.Errorf("initial checkpoint=%d: %v", next, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := standby.close(); err != nil {
		return err
	}
	*standby = restoreCluster{name: "standby"}
	epoch, next, err := pollCheckpoint(ctx)
	if err != nil {
		return err
	}
	req := smokeStartRequest(name)
	if defaults {
		req.WorkflowExecutionTimeout = durationpb.New(20 * time.Minute)
	}
	req.WorkflowId = shardOnePrefixed(desc.NamespaceInfo.Id, "native-")
	started, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	const address = "127.0.0.1:7234"
	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithDisableRetry(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	source := history.NewHistoryServiceClient(conn)
	read := func() (*replication.ReplicationTask, error) {
		call, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		call = metadata.AppendToOutgoingContext(call, "temporal-client-cluster-id", "2", "temporal-client-shard-id", "1", "temporal-server-cluster-id", "1", "temporal-server-shard-id", "1")
		stream, err := source.StreamWorkflowReplicationMessages(call)
		if err != nil {
			return nil, err
		}
		for {
			frame, err := stream.Recv()
			if err != nil {
				return nil, err
			}
			remote, ok := peer.FromContext(stream.Context())
			if !ok || remote.Addr == nil || remote.Addr.String() != address {
				return nil, fmt.Errorf("unexpected direct stream peer %v", remote)
			}
			for _, task := range frame.GetMessages().GetReplicationTasks() {
				attrs := task.GetHistoryTaskAttributes()
				if attrs.GetWorkflowId() != run.WorkflowId || attrs.GetRunId() != run.RunId || attrs.GetNamespaceId() != desc.NamespaceInfo.Id || task.SourceTaskId < next || task.SourceTaskId >= frame.GetMessages().ExclusiveHighWatermark {
					return nil, fmt.Errorf("unexpected direct task %d at checkpoint %d", task.SourceTaskId, next)
				}
				return task, nil
			}
		}
	}
	first, err := read()
	if err != nil {
		return fmt.Errorf("direct stream: %w", err)
	}
	if _, err := source.CloseShard(ctx, &history.CloseShardRequest{ShardId: 1}); err != nil {
		return err
	}
	replay, err := read()
	if err != nil || !proto.Equal(first, replay) {
		return fmt.Errorf("unacknowledged task %d not replayed: %v", first.SourceTaskId, err)
	}
	current, cursor, err := pollCheckpoint(ctx)
	if err != nil || current <= epoch || cursor != next {
		return fmt.Errorf("epoch %d->%d checkpoint %d->%d: %v", epoch, current, next, cursor, err)
	}
	fmt.Printf("direct History replay peer=%s task=%d epoch=%d->%d unchanged_next=%d\n", address, first.SourceTaskId, epoch, current, next)
	if err := standby.start(ctx, 1000); err != nil {
		return err
	}
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	want, err := fullLocalHistory(local, active.workflow, name, run)
	if err != nil {
		return err
	}
	start := time.Now()
	var durable int64
	if err := awaitRestoreFor(local, limit, "native reconnect delivered history and persisted acknowledgement", func(ctx context.Context) error {
		got, err := fullLocalHistory(ctx, standby.workflow, name, run)
		if err != nil || len(want.Events) != 2 || !proto.Equal(want, got) {
			return fmt.Errorf("standby history differs: %v", err)
		}
		owner, ack, err := pollCheckpoint(ctx)
		if err != nil || ack <= first.SourceTaskId {
			return fmt.Errorf("native checkpoint %d behind task %d: %v", ack, first.SourceTaskId, err)
		}
		durable = ack
		fmt.Printf("native ack epoch=%d next=%d task=%d events=%d elapsed=%s\n", owner, ack, first.SourceTaskId, len(got.Events), time.Since(start))
		return nil
	}); err != nil || !defaults {
		return err
	}
	if err := standby.close(); err != nil {
		return err
	}
	*standby = restoreCluster{name: "standby"}
	if _, err := source.CloseShard(ctx, &history.CloseShardRequest{ShardId: 1}); err != nil {
		return err
	}
	if err := standby.start(ctx, 1000); err != nil {
		return err
	}
	if err := awaitRestore(local, "post-ack restart retained history and source checkpoint", func(ctx context.Context) error {
		got, err := fullLocalHistory(ctx, standby.workflow, name, run)
		if err != nil || !proto.Equal(want, got) {
			return fmt.Errorf("post-ack standby history differs: %v", err)
		}
		owner, ack, err := pollCheckpoint(ctx)
		if err != nil || owner <= current || ack < durable {
			return fmt.Errorf("post-ack epoch=%d next=%d expected at least %d: %v", owner, ack, durable, err)
		}
		fmt.Printf("post-ack epoch=%d next=%d prior=%d\n", owner, ack, durable)
		return nil
	}); err != nil {
		return err
	}
	if _, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Reason: "after durable native acknowledgement"}); err != nil {
		return err
	}
	closed, err := fullLocalHistory(local, active.workflow, name, run)
	if err != nil {
		return err
	}
	return awaitRestore(local, "native post-ack termination replicated exactly once", func(ctx context.Context) error {
		got, err := fullLocalHistory(ctx, standby.workflow, name, run)
		if err != nil || len(closed.Events) != 3 || !proto.Equal(closed, got) {
			return fmt.Errorf("post-ack termination differs: %v", err)
		}
		return nil
	})
}
