package main

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// Keep the same blocked task across stream reconnects. The relay drops event
// 3 from the stream and returns a successful empty terminal page once.
type rawTerminal struct {
	pending  chan rawRetry
	blocked  atomic.Int64
	attempts atomic.Int32
	released atomic.Bool
	unsafe   atomic.Bool
	covered  atomic.Int64
}

func (p *rawTerminal) observe(ack int64) {
	if id := p.blocked.Load(); id > 0 && ack > id {
		if !p.released.Load() {
			p.unsafe.Store(true)
		}
		p.covered.Store(ack)
	}
}

func (p *rawTerminal) resend(ctx context.Context, req *adminservice.GetWorkflowExecutionRawHistoryV2Request, page *adminservice.GetWorkflowExecutionRawHistoryV2Response) error {
	var batch historypb.History
	if p.blocked.Load() <= 0 || page.VersionHistory == nil || proto.Unmarshal(page.HistoryBatches[0].Data, &batch) != nil || len(batch.Events) != 1 || batch.Events[0].EventId != 3 {
		return fmt.Errorf("expected blocked task and event 3 for raw resend")
	}
	if p.attempts.Add(1) == 1 {
		page.HistoryBatches, page.HistoryNodeIds, page.NextPageToken = nil, nil, nil
		fmt.Printf("raw terminal blocked=%d empty resend (2,4)\n", p.blocked.Load())
		return nil
	}
	if p.released.Load() {
		return nil
	}
	conn, err := grpc.NewClient("127.0.0.1:8234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	state, err := historyservice.NewHistoryServiceClient(conn).GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: req.NamespaceId, Execution: req.Execution})
	if err != nil {
		return err
	}
	histories := state.GetVersionHistories().GetHistories()
	if !proto.Equal(state.Execution, req.Execution) || state.NextEventId != 3 || len(histories) != 1 || len(histories[0].Items) != 1 || histories[0].Items[0].EventId != 2 || p.unsafe.Load() {
		p.unsafe.Store(true)
		return fmt.Errorf("early terminal advanced standby next=%d histories=%v ack=%d", state.NextEventId, histories, p.covered.Load())
	}
	fmt.Printf("raw terminal retry next=3 version tip=2 blocked=%d\n", p.blocked.Load())
	if p.pending != nil {
		retry := rawRetry{ctx.Done(), make(chan struct{})}
		select {
		case p.pending <- retry:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-retry.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	p.released.Store(true)
	return nil
}

type rawRetry struct {
	done    <-chan struct{}
	release chan struct{}
}

func (p *rawTerminal) restart(ctx context.Context, peer *restoreCluster) error {
	owners := []string{"go", "go", "go"}
	if os.Getenv("RESTORE_RUST_PEERS") == "receiver" {
		owners = []string{"rust", "go", "rust"}
	}
	var previous int64
	for i, owner := range owners {
		var retry rawRetry
		select {
		case retry = <-p.pending:
		case <-time.After(90 * time.Second):
			return fmt.Errorf("no blocked resend on owner %d (%s)", i, owner)
		case <-ctx.Done():
			return ctx.Err()
		}
		_, cursor, err := pollCheckpoint(ctx)
		if err != nil || cursor <= 0 || cursor < previous || cursor > p.blocked.Load() || p.unsafe.Load() {
			return fmt.Errorf("owner %d persisted=%d previous=%d blocked=%d unsafe=%t: %v", i, cursor, previous, p.blocked.Load(), p.unsafe.Load(), err)
		}
		previous = cursor
		fmt.Printf("raw terminal owner=%d impl=%s persisted=%d blocked=%d\n", i, owner, cursor, p.blocked.Load())
		if i == len(owners)-1 {
			close(retry.release)
			return nil
		}
		if err := replacePromotedHistory(ctx, peer, owner, owners[i+1], fmt.Sprintf("raw-restart-%d", i)); err != nil {
			return err
		}
		select {
		case <-retry.done:
		case <-time.After(10 * time.Second):
			return fmt.Errorf("old resend remained live after crash %d", i)
		}
	}
	return fmt.Errorf("missing final owner")
}
