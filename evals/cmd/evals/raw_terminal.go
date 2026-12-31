package main

import (
	"context"
	"fmt"
	"sync/atomic"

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
	p.released.Store(true)
	return nil
}
