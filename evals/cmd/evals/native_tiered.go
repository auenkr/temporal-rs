package main

import (
	"context"
	"fmt"
	"math"

	enums "go.temporal.io/server/api/enums/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func tieredPositions(scopes []*persistence.QueueSliceScope) ([3]int64, error) {
	var ids [3]int64
	if len(scopes) != len(ids) {
		return ids, fmt.Errorf("tiered reader has %d scopes", len(scopes))
	}
	for i, scope := range scopes {
		if scope.GetRange().GetInclusiveMin() == nil || scope.GetRange().GetExclusiveMax().GetTaskId() != math.MaxInt64 ||
			scope.GetPredicate().GetPredicateType() != enums.PREDICATE_TYPE_UNIVERSAL {
			return ids, fmt.Errorf("unexpected tiered scope %d: %v", i, scope)
		}
		ids[i] = scope.GetRange().GetInclusiveMin().TaskId
	}
	if ids[0] != min(ids[1], ids[2]) {
		return ids, fmt.Errorf("inconsistent tiered positions %v", ids)
	}
	return ids, nil
}

func checkTieredAck(ctx context.Context, want [3]int64) error {
	return checkMappedTieredAck(ctx, 1, 1, want)
}

func checkMappedTieredAck(ctx context.Context, source, target int64, want [3]int64) error {
	return awaitRestore(ctx, "tiered split durable", func(ctx context.Context) error {
		epoch, scopes, err := mappedReaderScopes(ctx, source, target)
		if err != nil {
			return err
		}
		got, err := tieredPositions(scopes)
		if err != nil || got != want {
			return fmt.Errorf("tiered positions %v want %v: %v", got, want, err)
		}
		fmt.Printf("tiered SQL epoch=%d overall=%d high=%d low=%d\n", epoch, got[0], got[1], got[2])
		return nil
	})
}

// Acknowledge only the empty LOW scan. HIGH still needs the HistoryV2 task.
func tieredAck(ids [3]int64, lowCommand enums.ReplicationFlowControlCommand) *history.StreamWorkflowReplicationMessagesRequest {
	now := timestamppb.Now()
	state := func(id int64) *replication.ReplicationState {
		return &replication.ReplicationState{
			InclusiveLowWatermark:     id,
			InclusiveLowWatermarkTime: now,
			FlowControlCommand:        enums.REPLICATION_FLOW_CONTROL_COMMAND_RESUME,
		}
	}
	ack := &replication.SyncReplicationState{
		InclusiveLowWatermark:      ids[0],
		InclusiveLowWatermarkTime:  now,
		HighPriorityState:          state(ids[1]),
		LowPriorityState:           state(ids[2]),
		SupportsNamespaceIsolation: true,
	}
	ack.LowPriorityState.FlowControlCommand = lowCommand
	return &history.StreamWorkflowReplicationMessagesRequest{
		Attributes: &history.StreamWorkflowReplicationMessagesRequest_SyncReplicationState{SyncReplicationState: ack},
	}
}

func sendTieredAck(ctx context.Context, stream history.HistoryService_StreamWorkflowReplicationMessagesClient, request *history.StreamWorkflowReplicationMessagesRequest) error {
	if err := stream.Send(request); err != nil {
		return err
	}
	ack := request.GetSyncReplicationState()
	return checkTieredAck(ctx, [3]int64{ack.InclusiveLowWatermark, ack.HighPriorityState.InclusiveLowWatermark, ack.LowPriorityState.InclusiveLowWatermark})
}
