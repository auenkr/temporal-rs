package main

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Hold the pending task and its watermark together. Never forward a response
// from the old stream after restart or synthesize a receiver acknowledgement.
type senderProbe struct {
	cold                                       bool
	stopped                                    chan struct{}
	paused, restarted                          atomic.Bool
	before, pending, high, replay, marker, ack atomic.Int64
}

// Go Frontend maps a missing history to errHistoryNotFound in errors.go.
func senderHistoryAbsent(err error) bool {
	return status.Code(err) == codes.NotFound || (status.Code(err) == codes.InvalidArgument &&
		status.Convert(err).Message() == "Requested workflow history not found, may have passed retention period.")
}

func (p *senderProbe) compare(ctx context.Context, active, standby *restoreCluster, name string) error {
	desc, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	reader := func(ctx context.Context) (int64, error) {
		shard, err := adminservice.NewAdminServiceClient(active.conn).GetShard(ctx, &adminservice.GetShardRequest{ShardId: 1})
		if err != nil {
			return 0, err
		}
		r := shard.GetShardInfo().GetQueueStates()[3].GetReaderStates()[2<<32|1]
		if len(r.GetScopes()) == 0 {
			return -1, nil
		}
		return r.Scopes[0].GetRange().GetInclusiveMin().GetTaskId(), nil
	}
	start := func(prefix string) (*commonpb.WorkflowExecution, error) {
		req := smokeStartRequest(name)
		req.WorkflowId = shardOnePrefixed(desc.NamespaceInfo.Id, prefix)
		req.WorkflowExecutionTimeout = durationpb.New(10 * time.Minute)
		run := &commonpb.WorkflowExecution{WorkflowId: req.WorkflowId}
		err := awaitRestore(ctx, "started "+prefix, func(ctx context.Context) error {
			resp, err := active.workflow.StartWorkflowExecution(ctx, req)
			if err == nil {
				run.RunId = resp.RunId
			}
			return err
		})
		return run, err
	}
	if err := awaitRestore(ctx, "sender baseline", func(ctx context.Context) error {
		cursor, err := reader(ctx)
		if err != nil {
			return err
		}
		if p.before.Load() <= 0 || (cursor < 0) != p.cold {
			return fmt.Errorf("wire=%d cursor=%d", p.before.Load(), cursor)
		}
		return nil
	}); err != nil {
		return err
	}
	pending, err := start("pending-")
	if err != nil {
		return err
	}
	if err := awaitRestore(ctx, "held pending start", func(context.Context) error {
		if p.pending.Load() == 0 {
			return fmt.Errorf("no pending task")
		}
		return nil
	}); err != nil {
		return err
	}
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	want, err := fullLocalHistory(local, active.workflow, name, pending)
	if err != nil {
		return err
	}
	if _, err := fullLocalHistory(local, standby.workflow, name, pending); !senderHistoryAbsent(err) {
		return fmt.Errorf("expected absent pending run: %v", err)
	}
	cursor, err := reader(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("sender cold=%t before wire=%d persisted=%d pending=%d run=%s events=%d\n", p.cold, p.before.Load(), cursor, p.pending.Load(), pending.RunId, len(want.Events))
	if len(want.Events) != 2 || (cursor < 0) != p.cold || cursor > p.pending.Load() {
		return fmt.Errorf("invalid pending checkpoint")
	}
	p.paused.Store(true)
	if err := stopRestoreServer(active.peers[0]); err != nil {
		return err
	}
	active.peers[0] = nil
	close(p.stopped)
	binary := os.Getenv("GO_SERVER")
	if os.Getenv("RESTORE_RUST_PEERS") == "sender" {
		binary = os.Getenv("RUST_SERVER")
	}
	active.peers[0], err = active.launch(ctx, binary, "history-restarted", "history")
	if err != nil {
		return err
	}
	// Admin GetShard goes through History. Keep the relay closed until the
	// replacement process has read the durable state before any new sync.
	if err := awaitRestore(ctx, "read checkpoint after restart", func(ctx context.Context) error {
		cursor, err = reader(ctx)
		return err
	}); err != nil {
		return err
	}
	fmt.Printf("sender restarted persisted=%d\n", cursor)
	if (cursor < 0) != p.cold || cursor > p.pending.Load() {
		return fmt.Errorf("unexpected shutdown checkpoint")
	}
	p.restarted.Store(true)
	p.paused.Store(false)
	if err := awaitRestore(ctx, "fresh stream", func(context.Context) error {
		if p.high.Load() == 0 {
			return fmt.Errorf("no new watermark")
		}
		return nil
	}); err != nil {
		return err
	}
	marker, err := start("marker-")
	if err != nil {
		return err
	}
	if err := awaitRestore(ctx, "same shard marker replicated and checkpointed", func(attempt context.Context) error {
		cursor, err = reader(attempt)
		if err != nil {
			return err
		}
		if p.marker.Load() <= p.pending.Load() || p.ack.Load() <= p.marker.Load() || cursor <= p.marker.Load() {
			return fmt.Errorf("marker=%d ack=%d persisted=%d", p.marker.Load(), p.ack.Load(), cursor)
		}
		return nil
	}); err != nil {
		return err
	}
	for _, run := range []*commonpb.WorkflowExecution{marker, pending} {
		source, err := fullLocalHistory(local, active.workflow, name, run)
		if err != nil {
			return err
		}
		if len(source.Events) != 2 || run == pending && !proto.Equal(source, want) {
			return fmt.Errorf("source history changed")
		}
		got, err := fullLocalHistory(local, standby.workflow, name, run)
		fmt.Printf("sender cold=%t run=%s source=%d replica=%d status=%s pending=%d replay=%d marker=%d high=%d ack=%d persisted=%d\n", p.cold, run.WorkflowId, len(source.Events), len(got.GetEvents()), status.Code(err), p.pending.Load(), p.replay.Load(), p.marker.Load(), p.high.Load(), p.ack.Load(), cursor)
		if run == pending && p.cold {
			if !senderHistoryAbsent(err) || p.replay.Load() != 0 {
				return fmt.Errorf("unexpected cold replay")
			}
			continue
		}
		if err != nil || !proto.Equal(source, got) || run == pending && p.replay.Load() != p.pending.Load() {
			return fmt.Errorf("replica mismatch: %v", err)
		}
	}
	return nil
}
