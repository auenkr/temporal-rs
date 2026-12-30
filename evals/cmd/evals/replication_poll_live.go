package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func pollCheckpoint(ctx context.Context) (int64, int64, error) {
	epoch, scopes, err := replicationReaderScopes(ctx)
	if err != nil {
		return 0, 0, err
	}
	if os.Getenv("NATIVE_STREAM") == "true" && os.Getenv("TIERED_ACK") == "true" {
		ids, err := tieredPositions(scopes)
		return epoch, ids[0], err
	}
	if len(scopes) != 1 {
		return 0, 0, fmt.Errorf("standby reader has %d scopes", len(scopes))
	}
	return epoch, scopes[0].GetRange().GetInclusiveMin().GetTaskId(), nil
}

func replicationReaderScopes(ctx context.Context) (int64, []*persistence.QueueSliceScope, error) {
	return mappedReaderScopes(ctx, 1, 1)
}

func mappedReaderScopes(ctx context.Context, source, target int64) (int64, []*persistence.QueueSliceScope, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", os.Getenv("SQL_USER"), "-d", "global_active", "-c", fmt.Sprintf("SELECT encode(data,'hex') FROM shards WHERE shard_id=%d", source))
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	out, err := cmd.Output()
	if err != nil {
		return 0, nil, err
	}
	data, err := hex.DecodeString(strings.TrimSpace(string(out)))
	var shard persistence.ShardInfo
	if err != nil || proto.Unmarshal(data, &shard) != nil {
		return 0, nil, fmt.Errorf("invalid active shard row")
	}
	scopes := shard.QueueStates[3].GetReaderStates()[2<<32|target].GetScopes()
	return shard.RangeId, scopes, nil
}

func liveReplicationPoll(ctx context.Context, active, standby *restoreCluster, name string, relay *gapRelay) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_PLUGIN") != "postgres12" || relay == nil {
		return fmt.Errorf("live poll requires isolated Actions PostgreSQL clusters")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := awaitRestore(ctx, "blocked native workflow replication", func(context.Context) error {
		if relay.pollStreams.Load() == 0 {
			return fmt.Errorf("no intercepted replication stream")
		}
		return nil
	}); err != nil {
		return err
	}
	clients := make([]history.HistoryServiceClient, 2)
	for index, address := range []string{"127.0.0.1:7234", "127.0.0.1:8234"} {
		conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithDisableRetry(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			var target peer.Peer
			err := invoke(ctx, method, req, reply, cc, append(opts, grpc.Peer(&target))...)
			if target.Addr == nil || target.Addr.String() != address {
				return fmt.Errorf("wrong History peer %v for %s", target.Addr, method)
			}
			return err
		}))
		if err != nil {
			return err
		}
		defer conn.Close()
		clients[index] = history.NewHistoryServiceClient(conn)
	}
	source, destination := clients[0], clients[1]
	desc, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	ns := desc.NamespaceInfo.Id
	local := name + "-local"
	if _, err := active.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: local, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)}); err != nil {
		return err
	}
	localNS, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: local})
	if err != nil {
		return err
	}
	token := &replication.ReplicationToken{ShardId: 1, LastProcessedMessageId: -1, LastRetrievedMessageId: -1}
	poll := func(ctx context.Context) (*replication.ReplicationMessages, error) {
		response, err := source.GetReplicationMessages(ctx, &history.GetReplicationMessagesRequest{ClusterName: "standby", Tokens: []*replication.ReplicationToken{token}})
		if err != nil {
			return nil, err
		}
		page := response.ShardMessages[1]
		if page == nil || page.LastRetrievedMessageId < token.LastRetrievedMessageId || len(page.ReplicationTasks) > 1 {
			return nil, fmt.Errorf("missing or invalid page at cursor %d", token.LastRetrievedMessageId)
		}
		return page, nil
	}
	if err := awaitRestore(ctx, "standby poll initialized", func(ctx context.Context) error {
		page, err := poll(ctx)
		if err != nil {
			return err
		}
		token.LastRetrievedMessageId = page.LastRetrievedMessageId
		return nil
	}); err != nil {
		return err
	}
	noise := smokeStartRequest(local)
	noise.WorkflowId = shardOnePrefixed(localNS.NamespaceInfo.Id, "local-")
	if err := awaitRestore(ctx, "local-only workflow advanced shard", func(ctx context.Context) error {
		_, err := active.workflow.StartWorkflowExecution(ctx, noise)
		return err
	}); err != nil {
		return err
	}
	if page, err := poll(ctx); err != nil || page.LastRetrievedMessageId != token.LastRetrievedMessageId || len(page.ReplicationTasks) != 0 {
		return fmt.Errorf("unrelated write moved cached watermark: %v", err)
	}
	localCtx := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	seen := map[string]string{}
	for wave := range 2 {
		const count = 6
		requests := make([]*wf.StartWorkflowExecutionRequest, count)
		results := make(chan error, count)
		for index := range requests {
			request := smokeStartRequest(name)
			request.WorkflowId = shardOnePrefixed(ns, "live-")
			requests[index] = request
			go func() {
				_, err := active.workflow.StartWorkflowExecution(ctx, request)
				results <- err
			}()
		}
		for delivered := 0; delivered < count; {
			page, err := poll(ctx)
			if err != nil {
				return err
			}
			if len(page.ReplicationTasks) == 0 {
				token.LastRetrievedMessageId = page.LastRetrievedMessageId
				select {
				case <-ctx.Done():
					return fmt.Errorf("missed messages wave=%d delivered=%d", wave, delivered)
				case <-time.After(20 * time.Millisecond):
				}
				continue
			}
			task := page.ReplicationTasks[0]
			attrs := task.GetHistoryTaskAttributes()
			if task.SourceTaskId <= token.LastRetrievedMessageId || task.SourceTaskId != page.LastRetrievedMessageId || attrs.GetNamespaceId() != ns || attrs.RunId == "" || seen[attrs.WorkflowId] != "" || attrs.Events == nil || !proto.Equal(task.VisibilityTime, page.GetSyncShardStatus().GetStatusTime()) {
				return fmt.Errorf("duplicate or invalid task %d after %d", task.SourceTaskId, token.LastRetrievedMessageId)
			}
			if delivered == 0 {
				replay, err := poll(ctx)
				if err != nil || len(replay.ReplicationTasks) != 1 || !proto.Equal(task, replay.ReplicationTasks[0]) {
					return fmt.Errorf("lost reply did not replay identical task: %v", err)
				}
			}
			run := &commonpb.WorkflowExecution{WorkflowId: attrs.WorkflowId, RunId: attrs.RunId}
			_, err = destination.ReplicateEventsV2(localCtx, &history.ReplicateEventsV2Request{NamespaceId: ns, WorkflowExecution: run, VersionHistoryItems: attrs.VersionHistoryItems, Events: attrs.Events})
			if err != nil {
				return fmt.Errorf("apply task %d: %w", task.SourceTaskId, err)
			}
			seen[attrs.WorkflowId] = attrs.RunId
			token.LastRetrievedMessageId, token.LastProcessedMessageId = task.SourceTaskId, task.SourceTaskId
			token.LastProcessedVisibilityTime = task.VisibilityTime
			delivered++
		}
		for _, request := range requests {
			if err := <-results; err != nil {
				return err
			}
			run := &commonpb.WorkflowExecution{WorkflowId: request.WorkflowId, RunId: seen[request.WorkflowId]}
			if run.RunId == "" {
				return fmt.Errorf("missing workflow %s", request.WorkflowId)
			}
			want, err := fullLocalHistory(localCtx, active.workflow, name, run)
			if err != nil {
				return err
			}
			got, err := fullLocalHistory(localCtx, standby.workflow, name, run)
			if err != nil || len(want.Events) != 2 || !proto.Equal(want, got) {
				return fmt.Errorf("standby history differs for %s: %v", run.WorkflowId, err)
			}
		}
		if tail, err := poll(ctx); err != nil || len(tail.ReplicationTasks) != 0 || tail.HasMore {
			return fmt.Errorf("unexpected trailing messages: %v", err)
		}
		epoch, next, err := pollCheckpoint(ctx)
		if err != nil || next != token.LastProcessedMessageId+1 {
			return fmt.Errorf("persisted checkpoint %d after %d: %v", next, token.LastProcessedMessageId, err)
		}
		fmt.Printf("live poll wave=%d unique=%d replay=1 missed=0 duplicates=0 epoch=%d next=%d blocked_streams=%d\n", wave, len(seen), epoch, next, relay.pollStreams.Load())
		if wave == 0 {
			if _, err := source.CloseShard(ctx, &history.CloseShardRequest{ShardId: 1}); err != nil {
				return err
			}
			token.LastRetrievedMessageId, token.LastProcessedMessageId = next-1, -1
			if err := awaitRestore(ctx, "resumed from durable checkpoint", func(ctx context.Context) error {
				page, err := poll(ctx)
				if err != nil || len(page.ReplicationTasks) != 0 {
					return fmt.Errorf("resume: %v", err)
				}
				current, cursor, err := pollCheckpoint(ctx)
				if err != nil || current <= epoch || cursor != next {
					return fmt.Errorf("reacquired epoch=%d checkpoint=%d: %v", current, cursor, err)
				}
				return nil
			}); err != nil {
				return err
			}
		}
	}
	return nil
}
