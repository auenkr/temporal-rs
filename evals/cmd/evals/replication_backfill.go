package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	details "go.temporal.io/server/api/errordetails/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

type middleOutage struct {
	runID       string
	afterFirst  bool
	hits        atomic.Int32
	interrupted chan struct{}
}

type retryReplay struct {
	root, middle string
	tasks        map[string]int64
}

// The forward relay drops nodes. The optional reverse relay gates delivery
// until failback and traces acknowledgements without inventing watermarks.
// Hide the workflow-task-started node, without changing reader watermarks.
// Recovery must use the source Admin RPC, not redelivery after reconnect.
type gapRelay struct {
	cancelStream      *cancelStreamTrace
	loss              *reverseLoss
	reverseReport     func(rawReport)
	terminal          *rawTerminal
	stall             *readerStall
	cleanup           *cleanupGate
	buffered          *bufferedReplay
	namespaceTarget   string
	validityLag       atomic.Pointer[validityGate]
	forkActivity      *activityFork
	seenDisplaced     sync.Map
	cold              *coldDisplaced
	outbound          *outboundActivityTrace
	activityReplay    atomic.Bool
	pollStreams       atomic.Int32
	dlqFail           atomic.Bool
	dlqReads          atomic.Int32
	stateReads        atomic.Int32
	middleOutage      atomic.Pointer[middleOutage]
	middleRestored    atomic.Bool
	probeOpen         [2]atomic.Bool
	probeHits         [64]atomic.Int64
	latePredecessors  sync.Map
	ancestryOpen      atomic.Bool
	retryReplay       atomic.Pointer[retryReplay]
	replaced          atomic.Bool
	updateQueue       *updateQueueProbe
	alterStart        atomic.Pointer[snapshotStartOverride]
	snapshotBarrier   atomic.Pointer[snapshotBarrier]
	rejectSnapshot    atomic.Bool
	adminRounds       chan *adminRound
	gate              atomic.Bool
	cursor            atomic.Int64
	early             atomic.Pointer[replicationspb.ReplicationTask]
	replayed          atomic.Bool
	release           chan struct{}
	rootRelease       chan struct{}
	midRelease        chan struct{}
	committed         chan struct{}
	disconnect        chan struct{}
	heldAck           atomic.Int64
	streams           atomic.Int32
	originalStream    atomic.Int32
	markerStream      atomic.Int32
	retryStream       atomic.Int32
	attempt           atomic.Int32
	firstID           atomic.Int64
	mixedLast         atomic.Int64
	resetID           atomic.Int64
	blockAck          atomic.Bool
	unsafeAck         atomic.Bool
	checks            []func() error
	conflictID        atomic.Pointer[string]
	reapplications    atomic.Int32
	expectedSignals   atomic.Pointer[historypb.History]
	source            *grpc.ClientConn
	dropped, repaired atomic.Bool
	resetDropped      atomic.Bool
	resetRequest      atomic.Pointer[string]
	resetRun          atomic.Pointer[string]
}

func (r *gapRelay) listen() (string, func(), error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	s := grpc.NewServer(grpc.UnknownServiceHandler(r.forward))
	go func() { _ = s.Serve(l) }()
	return l.Addr().String(), s.Stop, nil
}

func (r *gapRelay) forward(_ any, down grpc.ServerStream) error {
	method, _ := grpc.MethodFromServerStream(down)
	if os.Getenv("LEGACY_DLQ_XDC") == "true" {
		switch method {
		case adminservice.AdminService_StreamWorkflowReplicationMessages_FullMethodName:
			<-down.Context().Done()
			return down.Context().Err()
		case adminservice.AdminService_GetDLQReplicationMessages_FullMethodName:
			r.dlqReads.Add(1)
			if r.dlqFail.Load() {
				return status.Error(codes.InvalidArgument, "DLQ source read rejected")
			}
		}
	}
	md, _ := metadata.FromIncomingContext(down.Context())
	for k := range md {
		if strings.HasPrefix(k, ":") || strings.HasPrefix(k, "grpc-") || k == "content-type" || k == "user-agent" {
			delete(md, k)
		}
	}
	ctx, cancel := context.WithCancel(metadata.NewOutgoingContext(down.Context(), md))
	defer cancel()
	if os.Getenv("EVALS_SCENARIO") == "namespace_peer" && method == adminservice.AdminService_ApplyNamespaceMutation_FullMethodName {
		req := new(adminservice.ApplyNamespaceMutationRequest)
		if err := down.RecvMsg(req); err != nil {
			return err
		}
		if req.SourceCluster != "active" || req.TargetCluster != r.namespaceTarget || req.ComponentBusinessId == "" || req.ComponentRunId == "" || req.AttemptCount < 1 {
			return status.Error(codes.InvalidArgument, "incomplete peer identity")
		}
		reply, err := adminservice.NewAdminServiceClient(r.source).ApplyNamespaceMutation(ctx, req)
		fmt.Printf("peer RPC target=%s business=%s run=%s attempt=%d outcome=%s err=%v\n", req.TargetCluster, req.ComponentBusinessId, req.ComponentRunId, req.AttemptCount, reply.GetOutcome(), err)
		if err != nil {
			return err
		}
		if (r.namespaceTarget == "standby" || os.Getenv("NAMESPACE_DUAL_BACKOFF") == "true") && reply.GetOutcome() == adminservice.ApplyNamespaceMutationResponse_OUTCOME_CREATED && req.AttemptCount == 1 {
			if r.namespaceTarget == "replica" {
				select {
				case <-time.After(time.Second):
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return status.Error(codes.FailedPrecondition, "fixture lost peer creation reply")
		}
		return down.SendMsg(reply)
	}
	if r.cleanup != nil && r.cleanup.cold != nil && method == adminservice.AdminService_SyncWorkflowState_FullMethodName {
		return r.cleanup.cold.repair(ctx, down)
	}
	if r.cleanup != nil && r.cleanup.repair != nil && method == adminservice.AdminService_SyncWorkflowState_FullMethodName {
		return r.cleanup.repair.snapshot(ctx, down, r.cleanup)
	}
	if r.outbound != nil && method == adminservice.AdminService_SyncWorkflowState_FullMethodName {
		req := new(adminservice.SyncWorkflowStateRequest)
		if err := down.RecvMsg(req); err != nil {
			return err
		}
		displaced := r.cold != nil && strings.HasPrefix(req.GetExecution().GetWorkflowId(), "split-runs-2-")
		if displaced {
			r.cold.syncs.Add(1)
			if req.GetVersionedTransition().GetNamespaceFailoverVersion() != 2 || req.GetVersionedTransition().GetTransitionCount() != 1 || req.TargetClusterId != 1 {
				return fmt.Errorf("unexpected displaced repair base %v target %d", req.VersionedTransition, req.TargetClusterId)
			}
		}
		resp, err := adminservice.NewAdminServiceClient(r.source).SyncWorkflowState(ctx, req)
		if displaced {
			fmt.Printf("displaced sync run=%s base=%v err=%v\n", req.Execution.RunId, req.VersionedTransition, err)
		}
		if strings.HasPrefix(req.GetExecution().GetWorkflowId(), "reconnect-") {
			if os.Getenv("FAILBACK_MISSING_INITIAL") == "true" {
				a := resp.GetVersionedTransitionArtifact()
				snapshot := a.GetSyncWorkflowStateSnapshotAttributes().GetState()
				fmt.Printf("initial sync run=%s snapshot=%t first=%t\n", req.Execution.RunId, snapshot != nil, a.GetIsFirstSync())
				r.outbound.mu.Lock()
				r.outbound.syncs++
				if err == nil && req.VersionedTransition == nil && req.TargetClusterId == 1 && snapshot.GetExecutionState().GetRunId() == req.Execution.RunId {
					r.outbound.repaired = req.Execution.RunId
				}
				r.outbound.mu.Unlock()
			}
			fmt.Printf("repair run=%s target=%d base=%v mutationBase=%v err=%v\n", req.Execution.RunId, req.TargetClusterId, req.VersionedTransition, resp.GetVersionedTransitionArtifact().GetSyncWorkflowStateMutationAttributes().GetExclusiveStartVersionedTransition(), err)
		}
		if err != nil {
			return err
		}
		return down.SendMsg(resp)
	}
	if method == adminservice.AdminService_ReapplyEvents_FullMethodName {
		req := new(adminservice.ReapplyEventsRequest)
		if err := down.RecvMsg(req); err != nil {
			return err
		}
		if want := r.expectedSignals.Load(); want != nil && r.conflictID.Load() != nil && req.GetWorkflowExecution().GetWorkflowId() == *r.conflictID.Load() {
			got := new(historypb.History)
			if err := proto.Unmarshal(req.GetEvents().GetData(), got); err != nil || !proto.Equal(want, got) {
				return status.Errorf(codes.InvalidArgument, "unexpected filtered events %v: %v", got, err)
			}
			fmt.Printf("verified filtered Admin payload run=%s signals=%d\n", req.WorkflowExecution.RunId, len(got.Events))
		}
		resp, err := adminservice.NewAdminServiceClient(r.source).ReapplyEvents(ctx, req)
		if err != nil {
			return err
		}
		if id := r.conflictID.Load(); id != nil && req.GetWorkflowExecution().GetWorkflowId() == *id && r.reapplications.Add(1) == 1 {
			// Lose the reply after the active owner has committed. Use a
			// non-retryable status to expose the failure to the test caller.
			return status.Error(codes.InvalidArgument, "injected lost reapply response")
		}
		return down.SendMsg(resp)
	}
	if method == adminservice.AdminService_GetWorkflowExecutionRawHistoryV2_FullMethodName {
		req := new(adminservice.GetWorkflowExecutionRawHistoryV2Request)
		if err := down.RecvMsg(req); err != nil {
			return err
		}
		if r.rejectSnapshot.Swap(false) {
			return status.Error(codes.InvalidArgument, "snapshot fixture interrupted")
		}
		_, late := r.latePredecessors.Load(req.GetExecution().GetRunId())
		if r.reverseReport != nil && os.Getenv("RAW_MULTI_BLOCK") == "true" {
			id := req.GetExecution().GetWorkflowId()
			if suffix, found := strings.CutPrefix(id, "outage-progress-"); found {
				index, _, _ := strings.Cut(suffix, "-")
				i, err := strconv.Atoi(index)
				if err != nil || i < 0 {
					return status.Error(codes.InvalidArgument, "invalid outage index")
				}
				// Lose the predecessor entirely, then restore ancestry reads
				// before releasing its separately gated snapshot import.
				if late && r.probeOpen[0].Load() && !r.ancestryOpen.Load() {
					r.reverseReport(rawReport{Kind: "missing-history", Run: req.Execution.RunId, ID: req.EndEventId})
					if req.EndEventId == 0 {
						return status.Error(codes.NotFound, "predecessor history not visible")
					}
					return status.Error(codes.Unavailable, "predecessor history unavailable")
				}
				if late && req.EndEventId > 0 {
					i++
				}
				if gate := lowProbeGate(i); gate >= 0 && i < len(r.probeHits) && !r.probeOpen[gate].Load() {
					hits := r.probeHits[i].Add(1)
					r.reverseReport(rawReport{Kind: "probe-unavailable", Run: req.Execution.RunId, ID: hits})
					if os.Getenv("RAW_LOW_DEADLINE") == "true" && i%2 == 0 {
						return status.Error(codes.DeadlineExceeded, "independent LOW read deadline")
					}
					return status.Error(codes.Unavailable, "independent LOW source unavailable")
				}
			}
			// The 24 successful same-shard reads require at least 3s when
			// serialized, crossing the two-second Rust admission window.
			if strings.HasPrefix(id, "outage-progress-") && !strings.HasPrefix(id, "outage-progress-1-") && len(req.NextPageToken) == 0 {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(125 * time.Millisecond):
					if lowBlockCount() == 64 {
						r.reverseReport(rawReport{Kind: "probe-delay-end", Run: req.Execution.RunId, ID: time.Now().UnixMilli()})
					}
				}
			}
		}
		// A replacement stream may coalesce LOW tasks. Keep their actual
		// imports ordered without modifying frames or gating ancestry reads.
		if replay := r.retryReplay.Load(); replay != nil && req.EndEventId > 0 {
			var gate chan struct{}
			switch req.GetExecution().GetRunId() {
			case replay.root:
				gate = r.rootRelease
			case replay.middle:
				gate = r.midRelease
			}
			if gate != nil {
				select {
				case <-gate:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		outage := r.middleOutage.Load()
		middle := r.reverseReport != nil && outage != nil && req.GetExecution().GetRunId() == outage.runID
		if middle && !r.middleRestored.Load() {
			if outage.hits.Add(1) == 1 || r.replaced.Load() {
				r.reverseReport(rawReport{Kind: "middle-unavailable", Run: outage.runID, ID: req.EndEventId})
			}
			return status.Error(codes.Unavailable, "synthetic middle history outage")
		}
		if os.Getenv("EVALS_SCENARIO") == "state_backfill" {
			req.MaximumPageSize = 1
			if outage := r.middleOutage.Load(); outage != nil && req.Execution.RunId == outage.runID && req.EndEventId == 0 {
				if !outage.afterFirst || len(req.NextPageToken) != 0 {
					if outage.hits.Add(1) == 2 && outage.interrupted != nil {
						// Hold the retry in flight until the receiver is killed.
						<-ctx.Done()
						close(outage.interrupted)
						return ctx.Err()
					}
					if outage.afterFirst {
						return status.Error(codes.Unavailable, "middle history page unavailable")
					}
					return status.Error(codes.NotFound, "middle history not visible")
				}
			}
		}
		page, err := adminservice.NewAdminServiceClient(r.source).GetWorkflowExecutionRawHistoryV2(ctx, req)
		if late && req.EndEventId == 0 && err == nil && len(page.GetNextPageToken()) == 0 && len(page.GetHistoryBatches()) > 0 {
			r.reverseReport(rawReport{Kind: "ancestry-read", Run: req.Execution.RunId})
		}
		if r.reverseReport != nil && os.Getenv("RAW_LOW_WAVES") == "true" && req.EndEventId > 0 && err == nil && len(page.GetNextPageToken()) == 0 && len(page.GetHistoryBatches()) > 0 && strings.HasPrefix(req.GetExecution().GetWorkflowId(), "outage-progress-") {
			r.reverseReport(rawReport{Kind: "probe-read", Run: req.Execution.RunId, ID: time.Now().UnixMilli()})
		}
		if middle && err == nil && len(page.GetHistoryBatches()) > 0 && r.middleOutage.CompareAndSwap(outage, nil) {
			r.reverseReport(rawReport{Kind: "middle-restored", Run: outage.runID, ID: int64(outage.hits.Load())})
		}
		if os.Getenv("EVALS_SCENARIO") == "state_backfill" {
			if gate := r.snapshotBarrier.Load(); gate != nil && req.Execution.RunId == gate.runID && len(req.NextPageToken) == 0 && err == nil && r.snapshotBarrier.CompareAndSwap(gate, nil) {
				close(gate.ready)
				select {
				case <-gate.release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			if change := r.alterStart.Load(); change != nil && req.Execution.RunId == change.runID && len(req.NextPageToken) == 0 && err == nil {
				var batch historypb.History
				if len(page.HistoryBatches) != 1 || proto.Unmarshal(page.HistoryBatches[0].Data, &batch) != nil || len(batch.Events) == 0 || batch.Events[0].GetWorkflowExecutionStartedEventAttributes() == nil {
					return status.Error(codes.InvalidArgument, "missing fixture start")
				}
				batch.Events[0].GetWorkflowExecutionStartedEventAttributes().ContinuedExecutionRunId = change.previous
				page.HistoryBatches[0].Data, err = proto.Marshal(&batch)
			}
			if len(req.NextPageToken) == 0 {
				r.stateReads.Add(1)
			}
			fmt.Printf("snapshot source read run=%s bounds=%d..%d batches=%d err=%v\n", req.Execution.RunId, req.StartEventId, req.EndEventId, len(page.GetHistoryBatches()), err)
		}
		if err != nil {
			return err
		}
		if strings.HasPrefix(req.GetExecution().GetWorkflowId(), "gap-") && req.StartEventId == 2 && req.EndEventId == 4 && len(page.HistoryBatches) == 1 {
			if r.terminal != nil {
				if err := r.terminal.resend(ctx, req, page); err != nil {
					return err
				}
				if !r.terminal.released.Load() {
					return down.SendMsg(page)
				}
			}
			r.repaired.Store(true)
		}
		if strings.HasPrefix(req.GetExecution().GetWorkflowId(), "reset-gap-") && req.StartEventId == 0 && req.EndEventId == 4 && len(page.HistoryBatches) > 0 {
			id := req.Execution.RunId
			r.resetRequest.Store(&id)
		}
		return down.SendMsg(page)
	}
	if method != adminservice.AdminService_StreamWorkflowReplicationMessages_FullMethodName {
		// Empty retains unknown fields so unrelated unary calls pass through.
		req, resp := new(emptypb.Empty), new(emptypb.Empty)
		if err := down.RecvMsg(req); err != nil {
			return err
		}
		if err := r.source.Invoke(ctx, method, req, resp); err != nil {
			return err
		}
		return down.SendMsg(resp)
	}
	if os.Getenv("REPLICATION_POLL_LIVE") == "true" {
		r.pollStreams.Add(1)
		<-ctx.Done()
		return ctx.Err()
	}
	firstShard := strings.Join(md.Get("temporal-server-shard-id"), "") == "1"
	trace := r.cancelStream
	sourceShard := strings.Join(md.Get("temporal-server-shard-id"), "")
	targetShard := strings.Join(md.Get("temporal-client-shard-id"), "")
	sibling := trace != nil && os.Getenv("CANCEL_MAPPING") != "" && (!firstShard || targetShard != "1")
	if sibling {
		trace = &cancelStreamTrace{mode: "runtime", bootstrap: trace.bootstrap}
	} else if !firstShard {
		trace = nil
	}
	if trace != nil && trace.hold.Load() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-trace.release:
		}
	}
	if trace != nil && trace.mode == "bootstrap" {
		if err := trace.bootstrap.admit(ctx); err != nil {
			return status.Error(codes.Unavailable, err.Error())
		}
	}
	var reverseShard int
	if r.reverseReport != nil || (r.terminal != nil && os.Getenv("RAW_MULTI_READY") == "true") {
		source, err := strconv.Atoi(strings.Join(md.Get("temporal-server-shard-id"), ""))
		target, parseErr := strconv.Atoi(strings.Join(md.Get("temporal-client-shard-id"), ""))
		slot := max(source, target)
		if err != nil || parseErr != nil || slot < 1 || slot > 4 || rawPairs(r.reverseReport != nil)[slot-1] != (rawPair{source, target}) {
			return fmt.Errorf("unexpected replication mapping %d -> %d", source, target)
		}
		firstShard = slot == 1
		if r.reverseReport != nil && (firstShard || os.Getenv("RAW_MULTI_READY") == "true") {
			reverseShard = slot
		}
	}
	if r.updateQueue != nil && firstShard {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-r.updateQueue.ready:
		}
	} else if r.adminRounds != nil && firstShard {
		select {
		case round := <-r.adminRounds:
			err := round.bridge(down, md, r.source)
			round.done <- err
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	up, err := adminservice.NewAdminServiceClient(r.source).StreamWorkflowReplicationMessages(ctx)
	if err != nil {
		return err
	}
	var rejectedTask atomic.Int64
	var generation int32
	if r.updateQueue != nil && firstShard {
		generation = r.updateQueue.streams.Add(1)
	}
	var staleSlot atomic.Int64
	var firstSlot, replaySlot atomic.Int64
	var connection int64
	if r.outbound != nil {
		connection = r.outbound.next.Add(1)
	}
	var stream int32
	if trace != nil {
		stream = trace.open(cancel)
	} else if reverseShard != 0 {
		stream = r.streams.Add(1)
		r.reverseReport(rawReport{Kind: "reverse-open", Stream: stream, Shard: reverseShard})
		defer r.reverseReport(rawReport{Kind: "reverse-close", Stream: stream, Shard: reverseShard})
	} else if (r.disconnect != nil || r.buffered != nil || r.cleanup != nil || r.loss != nil) && firstShard {
		stream = r.streams.Add(1)
		fmt.Printf("commit stream opened %d\n", stream)
	}
	unacked := trace != nil && !sibling && unackedHSM()
	holdHigh := trace != nil && !sibling && unackedHigh()
	go func() {
		defer cancel()
		var previous *replicationspb.ReplicationState
		for {
			req := new(adminservice.StreamWorkflowReplicationMessagesRequest)
			if down.RecvMsg(req) != nil {
				return
			}
			if trace != nil {
				state := req.GetSyncReplicationState()
				fmt.Printf("cancel receiver stream=%d base=%d high=%d\n", stream, state.GetInclusiveLowWatermark(), state.GetHighPriorityState().GetInclusiveLowWatermark())
				if bootstrap := trace.bootstrap; bootstrap != nil && !bootstrap.restarted.Load() {
					bootstrap.firstAck(sourceShard, targetShard)
					<-ctx.Done()
					return
				}
				if sibling && firstShard && trace.bootstrap.pauseSibling.Load() {
					continue
				}
				if holdHigh && trace.low.holdHighAck(state) {
					continue
				}
				if unacked && trace.low.holdAck(state, previous) {
					continue
				}
				if fresh := trace.low.migration.Load(); unacked && fresh != nil && fresh.highFloor != 0 && !trace.low.returned.Load() &&
					state.GetHighPriorityState().GetInclusiveLowWatermark() > fresh.highFloor {
					history := fresh.history.Load()
					if history == nil || state.GetLowPriorityState().GetInclusiveLowWatermark() != history.SourceTaskId+1 {
						continue
					}
				}
				if up.Send(req) != nil {
					return
				}
				if unacked {
					previous = state.GetLowPriorityState()
					trace.low.forwarded.Store(previous.GetInclusiveLowWatermark())
					if fresh := trace.low.migration.Load(); fresh != nil && previous.GetInclusiveLowWatermark() > fresh.history.Load().GetSourceTaskId() {
						fresh.sentHigh.Store(state.GetHighPriorityState().GetInclusiveLowWatermark())
					}
				}
				high := state.GetHighPriorityState().GetInclusiveLowWatermark()
				if mappedLow() {
					high = 0
				}
				trace.acknowledge(stream, state.GetInclusiveLowWatermark(), high)
				continue
			}
			if r.loss != nil && firstShard {
				state := req.GetSyncReplicationState()
				ack := max(state.GetInclusiveLowWatermark(), state.GetHighPriorityState().GetInclusiveLowWatermark())
				if r.loss.drop(stream, ack) {
					select {
					case <-ctx.Done():
					case <-r.loss.disconnect:
					}
					return
				}
			}
			if r.terminal != nil && firstShard {
				state := req.GetSyncReplicationState()
				r.terminal.observe(max(state.GetInclusiveLowWatermark(), state.GetHighPriorityState().GetInclusiveLowWatermark()))
			}
			if generation > 0 && req.GetSyncReplicationState().GetInclusiveLowWatermark() > r.updateQueue.id {
				r.updateQueue.acked.Store(generation)
			}
			if r.cleanup != nil && r.cleanup.cold != nil && stream != 0 && strings.Join(md.Get("temporal-client-shard-id"), "") == "5" && r.cleanup.cold.hold(ctx, req.GetSyncReplicationState().GetInclusiveLowWatermark()) {
				continue
			}
			if r.cleanup != nil && stream != 0 && (!unequalCleanup() || strings.Join(md.Get("temporal-client-shard-id"), "") == "5") && r.cleanup.hold(req.GetSyncReplicationState().GetInclusiveLowWatermark()) {
				if r.cleanup.repair != nil {
					if !r.cleanup.repair.sent.Load() {
						r.cleanup.wrong.Store(true)
					}
					continue
				}
				if mappedStandalone() && r.cleanup.disconnected.CompareAndSwap(0, stream) {
					fmt.Printf("mapped standalone disconnect stream=%d task=%d\n", stream, r.cleanup.target.Load())
					return
				}
				continue
			}
			if r.buffered != nil && stream != 0 {
				state := req.GetSyncReplicationState()
				ack := max(state.GetInclusiveLowWatermark(), state.GetHighPriorityState().GetInclusiveLowWatermark())
				if r.buffered.withhold(stream, ack) {
					continue
				}
			}
			if r.cold != nil {
				state := req.GetSyncReplicationState()
				ack := max(state.GetInclusiveLowWatermark(), state.GetHighPriorityState().GetInclusiveLowWatermark())
				if id := firstSlot.Load(); id > 0 && ack > id {
					if ack <= staleSlot.Load() {
						continue
					}
					fmt.Printf("displaced blocked stream=%d first=%d last=%d exclusive=%d\n", connection, id, staleSlot.Load(), ack)
					r.forkActivity.checkpoint <- ack
					select {
					case <-r.cold.sourceDown:
						cancel()
					case <-ctx.Done():
					}
					close(r.cold.disconnected)
					return
				}
				// Hold even partial progress on the first replacement stream.
				// The returning receiver must see both heartbeats and the close.
				if r.cold.blocked.Load() == connection && ack > r.cold.original.Load().first {
					if id := replaySlot.Load(); id == 0 || ack <= id {
						continue
					}
					fmt.Printf("displaced replay blocked stream=%d exclusive=%d\n", connection, ack)
					r.forkActivity.checkpoint <- ack
					<-ctx.Done()
					close(r.cold.secondDown)
					return
				}
				if id := replaySlot.Load(); id > 0 && ack > id {
					r.cold.covered.Store(ack)
				}
			}
			if id := staleSlot.Load(); id > 0 {
				state := req.GetSyncReplicationState()
				ack := max(state.GetInclusiveLowWatermark(), state.GetHighPriorityState().GetInclusiveLowWatermark())
				if ack > id && staleSlot.CompareAndSwap(id, 0) {
					r.forkActivity.checkpoint <- ack
				}
			}
			if id := rejectedTask.Load(); id > 0 {
				state := req.GetSyncReplicationState()
				if state.GetInclusiveLowWatermark() > id || state.GetHighPriorityState().GetInclusiveLowWatermark() > id {
					r.unsafeAck.Store(true)
				}
			}
			if r.release != nil && strings.Join(md.Get("temporal-server-shard-id"), "") == "1" {
				state := req.GetSyncReplicationState()
				if id := r.firstID.Load(); id > 0 && state.GetInclusiveLowWatermark() > id && r.blockAck.Load() {
					if r.disconnect != nil {
						if r.attempt.Load() <= resetProbes() {
							r.unsafeAck.Store(true)
						}
						r.heldAck.Store(state.GetInclusiveLowWatermark())
						fmt.Printf("blocked ack stream=%d exclusive=%d first=%d\n", stream, r.heldAck.Load(), id)
						select {
						case <-ctx.Done():
						case <-r.disconnect:
						}
						return
					}
					if r.attempt.Load() < 3 {
						r.unsafeAck.Store(true)
					}
					select {
					case r.committed <- struct{}{}:
					default:
					}
					<-ctx.Done()
					return
				}
				if formerNegative() && r.firstID.Load() > 0 && r.attempt.Load() < 4 && state.GetInclusiveLowWatermark() > r.firstID.Load() {
					r.unsafeAck.Store(true)
				}
				if os.Getenv("FORMER_PREFIX") == "stream" && r.firstID.Load() > 0 && r.attempt.Load() < 2+resetProbes() && state.GetInclusiveLowWatermark() > r.firstID.Load() {
					r.unsafeAck.Store(true)
				}
				r.cursor.Store(state.GetInclusiveLowWatermark())
				fmt.Printf("reverse ack shard=1 exclusive=%d high=%d low=%d\n", state.GetInclusiveLowWatermark(), state.GetHighPriorityState().GetInclusiveLowWatermark(), state.GetLowPriorityState().GetInclusiveLowWatermark())
			}
			if r.outbound != nil && r.outbound.hold(ctx, connection, req.GetSyncReplicationState().GetInclusiveLowWatermark()) {
				return
			}
			if up.Send(req) != nil {
				return
			}
			if reverseShard != 0 {
				state := req.GetSyncReplicationState()
				ack := state.GetInclusiveLowWatermark()
				if os.Getenv("RAW_TIERED") == "true" {
					high, low := state.GetHighPriorityState(), state.GetLowPriorityState()
					if high == nil || low == nil || ack != min(high.GetInclusiveLowWatermark(), low.GetInclusiveLowWatermark()) {
						return
					}
				}
				r.reverseReport(rawReport{Kind: "reverse-ack", Stream: stream, Shard: reverseShard, ID: ack, High: state.GetHighPriorityState().GetInclusiveLowWatermark(), Low: state.GetLowPriorityState().GetInclusiveLowWatermark()})
			}
		}
	}()
	var pending []*replicationspb.ReplicationTask
	var grouped historypb.History
	var groupedRun string
	var activityUpdates []*replicationspb.ReplicationTask
	var delayed []*adminservice.StreamWorkflowReplicationMessagesResponse
	var earlier *replicationspb.ReplicationTask
	split := reverseShard == 1 && rawSplitPriority()
	holdLow := split && os.Getenv("RAW_HOLD_LOW") == "true"
	replay := r.retryReplay.Load()
	replacement := r.replaced.Load()
	if replay != nil {
		split = false
	}
	bootstrapPrefix := "gap-bootstrap-"
	if os.Getenv("RAW_COMPLETED") == "true" {
		bootstrapPrefix = "closed-snapshot-"
	}
	heldPriority, freePriority := enums.TASK_PRIORITY_HIGH, enums.TASK_PRIORITY_LOW
	if holdLow {
		heldPriority, freePriority = freePriority, heldPriority
	}
	var freeEnd, marker int64
	var suppressed []int64
	var suppressedTip, snapshotTip int64
	chain := os.Getenv("RAW_WORKFLOW_RETRY") == "true"
	tailFirst := chain && os.Getenv("RAW_TAIL_FIRST") == "true"
	three := tailFirst && os.Getenv("RAW_THREE_RUNS") == "true"
	var rootFrame, midFrame *adminservice.StreamWorkflowReplicationMessagesResponse
	var middleRun string
	var rootID, middleTip int64
	tips := map[string]int64{}
	var rootRun, nextRun string
	var tailTip int64
	var heldFrames []*adminservice.StreamWorkflowReplicationMessagesResponse
	for {
		resp, err := up.Recv()
		if err != nil {
			if r.cleanup != nil && r.cleanup.cold != nil && stream != 0 {
				r.cleanup.cold.streamEnded(stream, err)
			}
			return err
		}
		if trace != nil {
			batch := resp.GetMessages()
			fmt.Printf("cancel sender stream=%d exclusive=%d priority=%v tasks=%d\n", stream, batch.GetExclusiveHighWatermark(), batch.GetPriority(), len(batch.GetReplicationTasks()))
			if trace.low.withhold(batch) {
				continue
			}
			var waitFor int64
			if unacked && !trace.low.restarted.Load() {
				waitFor = trace.low.blocked.Load()
			}
			if fresh := trace.low.migration.Load(); partialLow() && fresh != nil && !trace.low.returned.Load() {
				for _, task := range batch.GetReplicationTasks() {
					if task.GetSyncHsmAttributes() != nil {
						if len(batch.ReplicationTasks) != 1 {
							return fmt.Errorf("indivisible LOW SyncHSM batch at %d", task.SourceTaskId)
						}
						waitFor = task.SourceTaskId
					}
				}
			}
			if waitFor != 0 {
				for trace.low.forwarded.Load() < waitFor {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(20 * time.Millisecond):
					}
				}
				if partialLow() && trace.low.forwarded.Load() != waitFor {
					return fmt.Errorf("no exact LOW receiver ACK at %d", waitFor)
				}
				if partialLow() {
					fmt.Printf("confirmed receiver LOW ACK=%d before SyncHSM delivery\n", waitFor)
				}
			}
			if err := down.SendMsg(resp); err != nil {
				return err
			}
			for _, task := range batch.GetReplicationTasks() {
				if run := task.GetHistoryTaskAttributes().GetRunId(); run != "" {
					if sibling {
						trace.bootstrap.wrongShard.Store(true)
					}
					trace.deliver(stream, run, task.SourceTaskId)
				}
			}
			continue
		}
		if r.loss != nil && firstShard {
			for _, task := range resp.GetMessages().GetReplicationTasks() {
				r.loss.observe(stream, task)
			}
		}
		if split && resp.GetMessages().GetPriority() == freePriority {
			freeEnd = resp.GetMessages().GetExclusiveHighWatermark()
		}
		if r.stall != nil && firstShard && r.stall.paused.Load() {
			if tasks := resp.GetMessages().GetReplicationTasks(); len(tasks) > 0 {
				select {
				case r.stall.held <- tasks[0].SourceTaskId:
				default:
				}
				select {
				case <-r.stall.release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		if generation > 0 {
			for _, task := range resp.GetMessages().GetReplicationTasks() {
				if task.SourceTaskId == r.updateQueue.id {
					r.updateQueue.deliveries.Add(1)
					fmt.Printf("queued LOW delivery task=%d stream=%d\n", task.SourceTaskId, generation)
				}
			}
		}
		if r.forkActivity != nil {
			// Retain the entire stream prefix, including watermarks, while the
			// source produces the heartbeat. Release in order after promotion.
			buffer := len(delayed) != 0
			for _, task := range resp.GetMessages().GetReplicationTasks() {
				// Restart also reconnects the receiver as a sender. Forward its
				// replay unchanged without feeding old slots into the next gate.
				if os.Getenv("DISPLACED_COLD") == "true" && r.forkActivity.version == 1 && r.repeatedDisplaced(task) {
					continue
				}
				if r.cold != nil && r.cold.sourceDown != nil {
					if replay, err := r.cold.sourceReplay(connection, task); err != nil {
						return err
					} else if replay {
						if task.SourceTaskId == r.cold.terminal.Load() {
							replaySlot.Store(task.SourceTaskId)
						}
						continue
					}
				}
				if r.cold != nil && os.Getenv("DISPLACED_SOURCE") == "true" {
					if replay, err := r.cold.regenerated(connection, task); err != nil {
						return err
					} else if replay {
						if task.SourceTaskId == r.cold.terminal.Load() {
							replaySlot.Store(task.SourceTaskId)
						}
						continue
					}
				}
				if r.cold != nil && r.cold.replayed(connection, task) {
					replaySlot.Store(task.SourceTaskId)
				}
				if r.forkActivity.displaced(task) {
					buffer = task.GetVersionedTransition().GetTransitionCount() < displacedTerminal()-1
				}
				if err := r.forkActivity.intercept(ctx, task); err != nil {
					return err
				}
				if os.Getenv("DISPLACED_ORDER") == "true" && r.forkActivity.displaced(task) {
					switch task.VersionedTransition.TransitionCount {
					case 2:
						earlier = task
					case 3:
						if earlier == nil || earlier.SourceTaskId >= task.SourceTaskId || earlier.Priority != task.Priority || earlier.GetSyncVersionedTransitionTaskAttributes().RunId != task.GetSyncVersionedTransitionTaskAttributes().RunId {
							return fmt.Errorf("missing ordered heartbeat slots")
						}
						earlier.Attributes, task.Attributes = task.Attributes, earlier.Attributes
						earlier.VersionedTransition, task.VersionedTransition = task.VersionedTransition, earlier.VersionedTransition
						staleSlot.Store(task.SourceTaskId)
						if r.cold != nil {
							r.cold.original.Store(&displacedSlots{connection, earlier.SourceTaskId, task.SourceTaskId, earlier.GetSyncVersionedTransitionTaskAttributes().RunId})
							firstSlot.Store(earlier.SourceTaskId)
						}
						fmt.Printf("displaced order 3 then 2 slots=%d,%d priority=%v\n", earlier.SourceTaskId, task.SourceTaskId, task.Priority)
					}
				}
			}
			if buffer {
				delayed = append(delayed, resp)
				continue
			}
			for _, frame := range delayed {
				if err := down.SendMsg(frame); err != nil {
					return err
				}
			}
			delayed = nil
		}
		if r.outbound != nil {
			for _, task := range resp.GetMessages().GetReplicationTasks() {
				r.outbound.observe(task)
				r.outbound.record(connection, task)
				if r.outbound.lose(ctx, connection, task) {
					return fmt.Errorf("injected loss before downstream SendMsg")
				}
			}
		}
		if os.Getenv("FAILBACK_INCREMENTAL") == "true" && resp.GetMessages() != nil {
			batch := resp.GetMessages()
			for _, task := range batch.ReplicationTasks {
				a := task.GetSyncVersionedTransitionTaskAttributes()
				if gate := r.validityLag.Load(); gate != nil && a.GetRunId() == gate.run {
					select {
					case gate.held <- task:
					case <-gate.release:
					case <-ctx.Done():
						return ctx.Err()
					}
					select {
					case <-gate.release:
					case <-gate.advance:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if strings.HasPrefix(a.GetWorkflowId(), "delta-") && !a.GetVersionedTransitionArtifact().GetIsFirstSync() {
					m := a.GetVersionedTransitionArtifact().GetSyncWorkflowStateMutationAttributes()
					base := m.GetExclusiveStartVersionedTransition().GetTransitionCount()
					if base != int64(len(activityUpdates)+1) || task.GetVersionedTransition().GetTransitionCount() != base+1 {
						return fmt.Errorf("unexpected activity mutation base=%d task=%v", base, task.GetVersionedTransition())
					}
					activityUpdates = append(activityUpdates, proto.Clone(task).(*replicationspb.ReplicationTask))
					fmt.Printf("incremental run=%s task=%d base=%d next=%d nodes=%d\n", a.RunId, task.SourceTaskId, base, base+1, len(m.GetStateMutation().GetUpdatedChasmNodes()))
				}
				if strings.HasPrefix(a.GetWorkflowId(), "barrier-") && a.GetVersionedTransitionArtifact().GetIsFirstSync() {
					if len(activityUpdates) != 3 || r.activityReplay.Swap(true) {
						return fmt.Errorf("missing or repeated activity replay boundary")
					}
					last, old := activityUpdates[2], activityUpdates[0]
					batch.ReplicationTasks = append([]*replicationspb.ReplicationTask{last, old}, batch.ReplicationTasks...)
					fmt.Printf("replay terminal task=%d stale heartbeat=%d before same-shard barrier=%d\n", last.SourceTaskId, old.SourceTaskId, task.SourceTaskId)
					break
				}
			}
		}
		if batch := resp.GetMessages(); batch != nil && reverseShard != 0 && os.Getenv("RAW_OUTAGE_PROGRESS") == "true" {
			keep := batch.ReplicationTasks[:0]
			for _, task := range batch.ReplicationTasks {
				if os.Getenv("RAW_CANCEL_WORK") == "true" && strings.HasPrefix(task.GetSyncActivityTaskAttributes().GetWorkflowId(), "outage-progress-") {
					continue
				}
				if strings.HasPrefix(task.GetHistoryTaskAttributes().GetWorkflowId(), "outage-progress-") {
					// Only the later forced LOW snapshot may populate the receiver.
					continue
				}
				raw := task.GetRawTaskInfo()
				if strings.HasPrefix(raw.GetWorkflowId(), "outage-progress-") {
					snapshot := task.GetSyncWorkflowStateTaskAttributes()
					if batch.Priority != enums.TASK_PRIORITY_LOW || task.Priority != batch.Priority || raw.TaskId != task.SourceTaskId || !snapshot.GetIsForceReplication() || snapshot.GetWorkflowState().GetExecutionState().GetRunId() != raw.RunId {
						return fmt.Errorf("invalid unrelated LOW %d", task.SourceTaskId)
					}
					report := rawReport{Kind: "probe-low", Shard: reverseShard, Run: raw.RunId, ID: task.SourceTaskId}
					if strings.HasPrefix(raw.WorkflowId, "outage-progress-32-") && snapshot.WorkflowState.GetExecutionInfo().GetNewExecutionRunId() != "" {
						r.latePredecessors.Store(raw.RunId, true)
					}
					if os.Getenv("RAW_TERMINAL_SHAPES") == "true" && snapshot.WorkflowState.NextEventId > 4 {
						data, err := proto.Marshal(&historyservice.ReplicateWorkflowStateRequest{
							NamespaceId: raw.NamespaceId, RemoteCluster: "standby", WorkflowState: snapshot.WorkflowState,
							IsForceReplication: snapshot.IsForceReplication, IsCloseTransferTaskAcked: snapshot.IsCloseTransferTaskAcked,
						})
						if err != nil {
							return err
						}
						report.Page = data
					}
					r.reverseReport(report)
				}
				keep = append(keep, task)
			}
			batch.ReplicationTasks = keep
		}
		if batch := resp.GetMessages(); batch != nil && holdLow && os.Getenv("RAW_BOOTSTRAP") == "true" && batch.Priority == enums.TASK_PRIORITY_HIGH {
			keep := batch.ReplicationTasks[:0]
			for _, task := range batch.ReplicationTasks {
				if strings.HasPrefix(task.GetHistoryTaskAttributes().GetWorkflowId(), bootstrapPrefix) {
					if os.Getenv("RAW_ACTIVITY_ROOT") == "true" {
						h := task.GetHistoryTaskAttributes()
						blobs := h.EventsBatches
						if h.Events != nil {
							blobs = []*commonpb.DataBlob{h.Events}
						}
						for _, blob := range blobs {
							var history historypb.History
							if proto.Unmarshal(blob.Data, &history) != nil || len(history.Events) == 0 {
								return fmt.Errorf("invalid bootstrap HIGH batch")
							}
							for _, event := range history.Events {
								if chain {
									if event.EventId != tips[h.RunId]+1 {
										return fmt.Errorf("retry HIGH gap run=%s event=%d tips=%v", h.RunId, event.EventId, tips)
									}
									tips[h.RunId] = event.EventId
									continue
								}
								if event.EventId != suppressedTip+1 {
									return fmt.Errorf("bootstrap HIGH gap at %d", event.EventId)
								}
								suppressedTip = event.EventId
							}
						}
						if chain && h.NewRunEvents != nil {
							var start historypb.History
							if proto.Unmarshal(h.NewRunEvents.Data, &start) != nil || len(start.Events) != 1 || start.Events[0].GetWorkflowExecutionStartedEventAttributes().GetContinuedExecutionRunId() != h.RunId {
								return fmt.Errorf("invalid linked retry HIGH")
							}
							tips[h.NewRunId] = 1
						}
					}
					suppressed = append(suppressed, task.SourceTaskId)
					continue
				}
				if os.Getenv("RAW_ACTIVITY_ROOT") == "true" && strings.HasPrefix(task.GetSyncActivityTaskAttributes().GetWorkflowId(), bootstrapPrefix) {
					continue
				}
				keep = append(keep, task)
			}
			batch.ReplicationTasks = keep
		}
		if batch := resp.GetMessages(); batch != nil && r.release != nil {
			for _, task := range batch.ReplicationTasks {
				a := task.GetHistoryTaskAttributes()
				fmt.Printf("reverse task shard=%v namespace=%s workflow=%s run=%s id=%d exclusive=%d priority=%v\n", md.Get("temporal-server-shard-id"), a.GetNamespaceId(), a.GetWorkflowId(), a.GetRunId(), task.SourceTaskId, batch.ExclusiveHighWatermark, batch.Priority)
				if strings.HasPrefix(a.GetWorkflowId(), "plain-close-") {
					blob := a.Events
					if blob == nil && len(a.EventsBatches) == 1 {
						blob = a.EventsBatches[0]
					}
					var h historypb.History
					if proto.Unmarshal(blob.GetData(), &h) != nil || len(h.Events) == 0 {
						return fmt.Errorf("invalid plain close batch")
					}
					fmt.Printf("plain close task=%d events=%d..%d\n", task.SourceTaskId, h.Events[0].EventId, h.Events[len(h.Events)-1].EventId)
					if h.Events[0].EventId == 3 {
						r.mixedLast.Store(task.SourceTaskId)
						select {
						case <-r.release:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
				}
				if os.Getenv("FORMER_PREFIX") != "" {
					if strings.HasPrefix(a.GetWorkflowId(), "marker-") {
						if r.disconnect != nil && r.gate.Load() {
							if stream == r.originalStream.Load() {
								<-ctx.Done()
								return ctx.Err()
							}
							r.markerStream.Store(stream)
						}
						r.resetID.Store(task.SourceTaskId)
					}
					if !r.gate.Load() {
						continue
					}
				}
				if strings.HasPrefix(a.GetWorkflowId(), "reset-gap-") {
					r.resetID.Store(task.SourceTaskId)
				}
				if reverseShard > 1 && strings.HasPrefix(a.GetWorkflowId(), "ready-shard-") {
					r.reverseReport(rawReport{Kind: "reverse-task", Shard: reverseShard, ID: task.SourceTaskId, Run: a.RunId})
				}
				if holdLow {
					snapshot := task.GetSyncWorkflowStateTaskAttributes()
					raw := task.GetRawTaskInfo()
					if snapshot != nil && (strings.HasPrefix(raw.GetWorkflowId(), "gap-") || strings.HasPrefix(raw.GetWorkflowId(), bootstrapPrefix)) {
						if batch.Priority != heldPriority || task.Priority != heldPriority || raw.Priority != heldPriority || !snapshot.GetIsForceReplication() || !raw.IsForceReplication || raw.TaskId != task.SourceTaskId || snapshot.GetWorkflowState().GetExecutionState().GetRunId() != raw.RunId || len(raw.TargetClusters) != 1 || raw.TargetClusters[0] != "active" {
							return fmt.Errorf("invalid forced LOW snapshot %d", task.SourceTaskId)
						}
						if tailFirst {
							if replay != nil {
								if replay.tasks[raw.RunId] != task.SourceTaskId {
									return fmt.Errorf("unexpected LOW redelivery %s %d", raw.RunId, task.SourceTaskId)
								}
								fmt.Printf("bootstrap LOW redelivery stream=%d id=%d run=%s\n", stream, task.SourceTaskId, raw.RunId)
								if replacement {
									r.reverseReport(rawReport{Kind: "replacement-task", Run: raw.RunId, ID: task.SourceTaskId, Stream: stream})
								}
								continue
							}
							data, err := proto.Marshal(&historyservice.ReplicateWorkflowStateRequest{
								NamespaceId: raw.NamespaceId, RemoteCluster: "standby", WorkflowState: snapshot.WorkflowState,
								IsForceReplication: snapshot.IsForceReplication, IsCloseTransferTaskAcked: snapshot.IsCloseTransferTaskAcked,
							})
							if err != nil {
								return err
							}
							if r.firstID.CompareAndSwap(0, task.SourceTaskId) {
								rootRun, nextRun = snapshot.WorkflowState.ExecutionInfo.FirstExecutionRunId, raw.RunId
								tailTip = snapshot.WorkflowState.NextEventId - 1
								r.reverseReport(rawReport{Kind: "tail-state", Page: data, ID: task.SourceTaskId})
							} else if three && rootFrame != nil {
								if midFrame != nil || resp == rootFrame || task.SourceTaskId <= rootID || raw.RunId != middleRun || snapshot.WorkflowState.ExecutionInfo.FirstExecutionRunId != rootRun || snapshot.WorkflowState.ExecutionInfo.NewExecutionRunId != nextRun {
									return fmt.Errorf("unexpected middle LOW %s", raw.RunId)
								}
								midFrame, middleTip = resp, snapshot.WorkflowState.NextEventId-1
								if os.Getenv("RAW_MIDDLE_OUTAGE") == "true" {
									if os.Getenv("RAW_BOOTSTRAP_RUST_RECEIVER") == "true" || os.Getenv("RAW_SWAP_RECEIVER") == "true" {
										r.retryReplay.Store(&retryReplay{rootRun, middleRun, map[string]int64{nextRun: r.firstID.Load(), rootRun: rootID, middleRun: task.SourceTaskId}})
									}
									r.middleOutage.Store(&middleOutage{runID: middleRun})
								}
								r.reverseReport(rawReport{Kind: "middle-state", Page: data})
								r.reverseReport(rawReport{Kind: "reverse-task", Shard: reverseShard, ID: task.SourceTaskId, Run: rootRun})
							} else {
								middleRun = snapshot.WorkflowState.ExecutionInfo.NewExecutionRunId
								if raw.RunId != rootRun || (!three && middleRun != nextRun) || task.SourceTaskId <= r.firstID.Load() || len(heldFrames) == 0 {
									return fmt.Errorf("unexpected delayed predecessor LOW %s", raw.RunId)
								}
								rootFrame = resp
								snapshotTip = snapshot.WorkflowState.NextEventId - 1
								r.reverseReport(rawReport{Kind: "snapshot", Page: data})
								if three {
									rootID = task.SourceTaskId
									continue
								}
								r.reverseReport(rawReport{Kind: "reverse-task", Shard: reverseShard, ID: task.SourceTaskId, Run: rootRun})
							}
							continue
						}
						if chain && r.firstID.Load() != 0 {
							if raw.RunId != nextRun || task.SourceTaskId <= r.firstID.Load() {
								return fmt.Errorf("unexpected retry LOW run=%s tips=%v", raw.RunId, tips)
							}
							data, err := proto.Marshal(&historyservice.ReplicateWorkflowStateRequest{
								NamespaceId: raw.NamespaceId, RemoteCluster: "standby", WorkflowState: snapshot.WorkflowState,
								IsForceReplication: snapshot.IsForceReplication, IsCloseTransferTaskAcked: snapshot.IsCloseTransferTaskAcked,
							})
							if err != nil {
								return err
							}
							tailTip = snapshot.WorkflowState.NextEventId - 1
							r.reverseReport(rawReport{Kind: "tail-state", Page: data})
							r.reverseReport(rawReport{Kind: "reverse-task", Shard: reverseShard, ID: task.SourceTaskId, Run: rootRun})
							continue
						}
						if r.firstID.CompareAndSwap(0, task.SourceTaskId) {
							snapshotTip = snapshot.WorkflowState.NextEventId - 1
							if chain {
								rootRun, nextRun = raw.RunId, snapshot.WorkflowState.ExecutionInfo.NewExecutionRunId
							}
							if os.Getenv("RAW_BOOTSTRAP") == "true" {
								data, err := proto.Marshal(&historyservice.ReplicateWorkflowStateRequest{
									NamespaceId: raw.NamespaceId, RemoteCluster: "standby", WorkflowState: snapshot.WorkflowState,
									IsForceReplication: snapshot.IsForceReplication, IsCloseTransferTaskAcked: snapshot.IsCloseTransferTaskAcked,
								})
								if err != nil {
									return err
								}
								r.reverseReport(rawReport{Kind: "snapshot", Page: data})
							}
							fmt.Printf("live LOW snapshot held id=%d run=%s\n", task.SourceTaskId, raw.RunId)
							if chain {
								continue
							}
							r.reverseReport(rawReport{Kind: "reverse-task", Shard: reverseShard, ID: task.SourceTaskId, Run: raw.RunId})
						}
					}
					if strings.HasPrefix(a.GetWorkflowId(), "live-high-") && batch.Priority == freePriority && task.Priority == freePriority && task.SourceTaskId > r.firstID.Load() {
						marker = task.SourceTaskId
						fmt.Printf("live HIGH marker id=%d run=%s\n", marker, a.RunId)
					}
					continue
				}
				if !strings.HasPrefix(a.GetWorkflowId(), "gap-") {
					continue
				}
				if r.firstID.CompareAndSwap(0, task.SourceTaskId) && r.reverseReport != nil && firstShard {
					r.reverseReport(rawReport{Kind: "reverse-task", Shard: reverseShard, ID: task.SourceTaskId, Run: a.RunId})
				}
				if split {
					if batch.Priority != enums.TASK_PRIORITY_HIGH {
						return fmt.Errorf("termination priority %v, expected high", batch.Priority)
					}
					continue
				}
				if os.Getenv("GAP_ORDER") != "catchup" {
					select {
					case <-r.release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if os.Getenv("FORMER_PREFIX") == "stream" {
					if task.SourceTaskId == r.firstID.Load() {
						n := r.attempt.Add(1)
						fmt.Printf("mixed stream delivery=%d id=%d stream=%d\n", n, task.SourceTaskId, stream)
						if n <= resetProbes() {
							// A local-origin event and an unrelated prefix both require
							// redelivery of this exact task on a replacement stream.
							r.originalStream.Store(stream)
							if len(a.VersionHistoryItems) != 1 || a.VersionHistoryItems[0].Version != 2 {
								return fmt.Errorf("unexpected delayed signal branch")
							}
							if n == 1 {
								blob := a.Events
								if blob == nil && len(a.EventsBatches) == 1 {
									blob = a.EventsBatches[0]
								}
								var h historypb.History
								if proto.Unmarshal(blob.GetData(), &h) != nil || len(h.Events) != 2 {
									return fmt.Errorf("invalid delayed signal batch")
								}
								for _, e := range h.Events {
									e.Version = 11
								}
								a.VersionHistoryItems[0].Version = 11
								blob.Data, err = proto.Marshal(&h)
								if err != nil {
									return err
								}
							} else {
								a.VersionHistoryItems = append([]*historyspb.VersionHistoryItem{{EventId: 3, Version: 1}}, a.VersionHistoryItems...)
							}
							fmt.Printf("reset rejection probe=%d id=%d stream=%d\n", n, task.SourceTaskId, stream)
							continue
						}
						n -= resetProbes()
						if n == 2 {
							r.retryStream.Store(stream)
						}
						if n == 1 && r.disconnect != nil {
							r.originalStream.Store(stream)
						} else if n == 1 {
							return status.Error(codes.Unavailable, "disconnect before delayed signals")
						}
					}
					r.mixedLast.Store(task.SourceTaskId)
				}
				if formerNegative() && task.SourceTaskId == r.firstID.Load() {
					attempt := r.attempt.Add(1)
					if attempt <= 3 {
						blob := a.Events
						if blob == nil && len(a.EventsBatches) > 0 {
							blob = a.EventsBatches[0]
						}
						h := new(historypb.History)
						if proto.Unmarshal(blob.GetData(), h) != nil || len(h.Events) == 0 || h.Events[0].GetWorkflowExecutionStartedEventAttributes() == nil {
							return fmt.Errorf("expected a delayed start")
						}
						start := h.Events[0].GetWorkflowExecutionStartedEventAttributes()
						switch attempt {
						case 1:
							start.WorkflowId = uuid.NewString()
						case 2:
							start.FirstExecutionRunId = uuid.NewString()
						case 3:
							start.ContinuedExecutionRunId = uuid.NewString()
						}
						blob.Data, err = proto.Marshal(h)
						if err != nil {
							return err
						}
					}
					fmt.Printf("former start delivery=%d id=%d\n", attempt, task.SourceTaskId)
				}
				if os.Getenv("GAP_ORDER") == "restart" {
					attempt := r.attempt.Add(1)
					fmt.Printf("reverse restart delivery=%d id=%d\n", attempt, task.SourceTaskId)
					if task.SourceTaskId != r.firstID.Load() {
						return fmt.Errorf("changed redelivery ID")
					}
					if attempt <= 2 {
						// Keep the branch and event internally consistent. The first
						// forged version belongs to the local cluster, the second is
						// a future version of the remote cluster.
						v := []int64{11, 12}[attempt-1]
						blob := a.Events
						if blob == nil && len(a.EventsBatches) == 1 {
							blob = a.EventsBatches[0]
						}
						h := new(historypb.History)
						if proto.Unmarshal(blob.GetData(), h) != nil || len(h.Events) != 1 || h.Events[0].Version != 2 || len(a.VersionHistoryItems) == 0 {
							return fmt.Errorf("unexpected reverse event")
						}
						h.Events[0].Version = v
						a.VersionHistoryItems[len(a.VersionHistoryItems)-1].Version = v
						blob.Data, err = proto.Marshal(h)
						if err != nil {
							return err
						}
						fmt.Printf("reverse negative version=%d id=%d\n", v, task.SourceTaskId)
					}
				}
			}
			// Keep all original tasks and watermarks in native mode. The grouped
			// control holds frames until the start and uses its real task ID and
			// watermark for the three consecutive events from the same run.
			if os.Getenv("GROUP_STREAM") == "true" && r.gate.Load() {
				for _, task := range batch.ReplicationTasks {
					a := task.GetHistoryTaskAttributes()
					if !strings.HasPrefix(a.GetWorkflowId(), "gap-") {
						if len(grouped.Events) != 0 {
							return fmt.Errorf("interleaved task in mixed stream")
						}
						pending = append(pending, task)
						continue
					}
					blob := a.Events
					if blob == nil && len(a.EventsBatches) == 1 {
						blob = a.EventsBatches[0]
					}
					var h historypb.History
					if proto.Unmarshal(blob.GetData(), &h) != nil || len(h.Events) != 1 || h.Events[0].EventId != int64(3+len(grouped.Events)) || (groupedRun != "" && groupedRun != a.RunId) {
						return fmt.Errorf("unexpected grouped stream task %v", a)
					}
					groupedRun = a.RunId
					grouped.Events = append(grouped.Events, h.Events[0])
					if len(grouped.Events) == 3 {
						blob.Data, err = proto.Marshal(&grouped)
						if err != nil {
							return err
						}
						fmt.Printf("grouped mixed events 3..5 run=%s task=%d\n", groupedRun, task.SourceTaskId)
						pending = append(pending, task)
						grouped.Events = nil
					}
				}
				if len(grouped.Events) != 0 {
					continue
				}
				batch.ReplicationTasks, pending = pending, nil
			}
		} else if batch != nil && r.cleanup != nil {
			if liveMapped() {
				for _, task := range batch.ReplicationTasks {
					source, target := strings.Join(md.Get("temporal-server-shard-id"), ""), strings.Join(md.Get("temporal-client-shard-id"), "")
					if r.cleanup.cold != nil {
						if err := r.cleanup.cold.frame(ctx, task, source, target, stream); err != nil {
							return err
						}
					} else if r.cleanup.repair != nil {
						if err := r.cleanup.repair.frame(r.cleanup, task, source, target, stream); err != nil {
							return err
						}
					} else if mappedStandalone() {
						r.cleanup.standaloneRoute(task, source, target, stream)
					} else {
						r.cleanup.route(task, source, target)
					}
				}
			}
			if stream != 0 {
				for _, task := range batch.ReplicationTasks {
					r.cleanup.observe(task)
				}
			}
		} else if batch != nil && r.buffered != nil {
			if stream != 0 {
				for _, task := range batch.ReplicationTasks {
					if err := r.buffered.observe(stream, task); err != nil {
						return err
					}
				}
			}
		} else if batch != nil && os.Getenv("RESET_REPLAY") == "true" {
			for _, task := range batch.ReplicationTasks {
				a := task.GetHistoryTaskAttributes()
				if a.GetBaseExecutionInfo() == nil {
					continue
				}
				if strings.HasPrefix(a.WorkflowId, "reset-closed-") {
					blob := a.Events
					if blob == nil && len(a.EventsBatches) == 1 {
						blob = a.EventsBatches[0]
					}
					var h historypb.History
					if proto.Unmarshal(blob.GetData(), &h) != nil || len(h.Events) != 1 || h.Events[0].EventId != 7 || h.Events[0].Version != 2 || h.Events[0].GetWorkflowExecutionTerminatedEventAttributes() == nil {
						return fmt.Errorf("unexpected reset termination %v", a)
					}
					r.early.CompareAndSwap(nil, proto.Clone(task).(*replicationspb.ReplicationTask))
				}
				if strings.HasPrefix(a.WorkflowId, "reset-running-") {
					early := r.early.Load()
					if early == nil || early.SourceTaskId >= task.SourceTaskId || strings.Join(md.Get("temporal-server-shard-id"), "") != "1" {
						return fmt.Errorf("missing earlier shard 1 reset termination")
					}
					// Preserve real task IDs and watermarks on every retry.
					duplicate := proto.Clone(early).(*replicationspb.ReplicationTask)
					if os.Getenv("RESTORE_RUST_PEERS") == "sender-rust" {
						r.firstID.CompareAndSwap(0, task.SourceTaskId)
						if r.firstID.Load() != task.SourceTaskId || rejectedTask.Load() != 0 {
							return fmt.Errorf("expected same reset task on a new stream")
						}
						attempt := r.attempt.Add(1)
						if attempt <= 3 {
							rejectedTask.Store(task.SourceTaskId)
							if err := corruptResetReplay(duplicate, attempt); err != nil {
								return err
							}
							fmt.Printf("negative reset replay probe=%d blocked=%d\n", attempt, task.SourceTaskId)
						}
					}
					batch.ReplicationTasks = append([]*replicationspb.ReplicationTask{duplicate}, batch.ReplicationTasks...)
					fmt.Printf("replay reset termination run=%s id=%d before=%d exclusive=%d\n", early.GetHistoryTaskAttributes().RunId, early.SourceTaskId, task.SourceTaskId, batch.ExclusiveHighWatermark)
					r.replayed.Store(true)
					break
				}
			}
		} else if batch != nil {
			if os.Getenv("GAP_ORDER") == "restart" {
				for _, task := range batch.ReplicationTasks {
					a := task.GetHistoryTaskAttributes()
					if strings.HasPrefix(a.GetWorkflowId(), "gap-") {
						r.early.CompareAndSwap(nil, proto.Clone(task).(*replicationspb.ReplicationTask))
						fmt.Printf("forward retry delivery id=%d run=%s versions=%v\n", task.SourceTaskId, a.RunId, a.VersionHistoryItems)
					}
					if strings.HasPrefix(a.GetWorkflowId(), "reset-gap-") && a.GetBaseExecutionInfo() != nil && !r.replayed.Load() {
						early := r.early.Load()
						if early == nil || early.SourceTaskId >= batch.ExclusiveHighWatermark {
							return fmt.Errorf("missing old forward task")
						}
						batch.ReplicationTasks = append([]*replicationspb.ReplicationTask{proto.Clone(early).(*replicationspb.ReplicationTask)}, batch.ReplicationTasks...)
						fmt.Printf("replaying forward epoch 1 id=%d before reset id=%d\n", early.SourceTaskId, task.SourceTaskId)
						r.replayed.Store(true)
						break
					}
				}
			}
			keep := batch.ReplicationTasks[:0]
			for _, task := range batch.ReplicationTasks {
				a := task.GetHistoryTaskAttributes()
				if id := r.conflictID.Load(); id != nil && a.GetWorkflowId() == *id {
					// Keep the new active execution isolated from the old sibling.
					continue
				}
				if strings.HasPrefix(a.GetWorkflowId(), "reset-gap-") {
					if a.GetBaseExecutionInfo() == nil {
						r.resetDropped.Store(true)
						continue
					}
					id := a.RunId
					r.resetRun.Store(&id)
				}
				if strings.HasPrefix(a.GetWorkflowId(), "gap-") {
					blob := a.GetEvents()
					if blob == nil && len(a.EventsBatches) == 1 {
						blob = a.EventsBatches[0]
					}
					h := new(historypb.History)
					if proto.Unmarshal(blob.GetData(), h) == nil && len(h.Events) == 1 && h.Events[0].EventId == 3 {
						r.dropped.Store(true)
						if r.terminal != nil && r.terminal.report != nil {
							r.terminal.report(rawReport{Kind: "drop"})
						}
						continue
					}
					if r.terminal != nil && firstShard && len(h.Events) > 0 && h.Events[0].EventId == 4 {
						if r.terminal.blocked.CompareAndSwap(0, task.SourceTaskId) && r.terminal.report != nil {
							r.terminal.report(rawReport{Kind: "blocked", ID: task.SourceTaskId})
						}
					}
				}
				keep = append(keep, task)
			}
			batch.ReplicationTasks = keep
		}
		// Keep each priority ordered. In LOW hold mode require a later HIGH
		// history payload before waiting for the controller's release byte.
		if split && r.firstID.Load() > 0 {
			switch resp.GetMessages().GetPriority() {
			case heldPriority:
				heldFrames = append(heldFrames, resp)
			case freePriority:
				if err := down.SendMsg(resp); err != nil {
					return err
				}
			default:
				return fmt.Errorf("unknown tiered priority")
			}
			if freeEnd <= r.firstID.Load() || (holdLow && (marker == 0 || freeEnd <= marker)) {
				continue
			}
			if holdLow && os.Getenv("RAW_BOOTSTRAP") == "true" {
				count := 2
				if os.Getenv("RAW_ACTIVITY_ROOT") == "true" {
					if chain {
						suppressedTip = tips[rootRun]
						if (three && (len(tips) != 3 || middleTip == 0 || middleTip != tips[middleRun])) || (!three && len(tips) != 2) || tailTip != tips[nextRun] || tailTip == 0 {
							return fmt.Errorf("wrong retry HIGH tips %v tail=%d", tips, tailTip)
						}
					}
					if suppressedTip != snapshotTip || len(suppressed) == 0 {
						return fmt.Errorf("withheld HIGH tip %d differs from LOW %d", suppressedTip, snapshotTip)
					}
					count = len(suppressed)
				} else if os.Getenv("RAW_COMPLETED") == "true" {
					count = 3 // start, workflow task started, completion
				}
				fmt.Printf("bootstrap suppressed HIGH payloads=%v\n", suppressed)
				if len(suppressed) != count || suppressed[count-1] >= r.firstID.Load() {
					return fmt.Errorf("unexpected bootstrap HIGH tasks %v", suppressed)
				}
				for i := 1; i < count; i++ {
					if suppressed[i-1] >= suppressed[i] {
						return fmt.Errorf("unordered bootstrap HIGH tasks %v", suppressed)
					}
				}
			}
			select {
			case <-r.release:
			case <-ctx.Done():
				return ctx.Err()
			}
			for _, frame := range heldFrames {
				if frame == midFrame {
					select {
					case <-r.midRelease:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if frame == rootFrame {
					select {
					case <-r.rootRelease:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if err := down.SendMsg(frame); err != nil {
					return err
				}
			}
			heldFrames, split = nil, false
			continue
		}
		if err := down.SendMsg(resp); err != nil {
			return err
		}
	}
}

// Replay the same history under fresh keys so no live sender can fill the
// holes for the direct RPC. Deliver the successor first and the old close
// before its prefix. At each step the current pointer must stay on the new run.
func delayedPredecessor(ctx context.Context, peer *restoreCluster, client historyservice.HistoryServiceClient, name, ns string, closed, opened *historypb.History) error {
	old := &commonpb.WorkflowExecution{WorkflowId: uuid.NewString(), RunId: uuid.NewString()}
	next := &commonpb.WorkflowExecution{WorkflowId: old.WorkflowId, RunId: uuid.NewString()}
	oldHistory := proto.Clone(closed).(*historypb.History)
	newHistory := proto.Clone(opened).(*historypb.History)
	first := oldHistory.Events[0].GetWorkflowExecutionStartedEventAttributes()
	first.WorkflowId, first.FirstExecutionRunId, first.OriginalExecutionRunId = old.WorkflowId, old.RunId, old.RunId
	oldHistory.Events[4].GetWorkflowExecutionFailedEventAttributes().NewExecutionRunId = next.RunId
	start := newHistory.Events[0].GetWorkflowExecutionStartedEventAttributes()
	start.WorkflowId, start.ContinuedExecutionRunId, start.FirstExecutionRunId, start.OriginalExecutionRunId = old.WorkflowId, old.RunId, old.RunId, next.RunId
	for _, point := range start.GetPrevAutoResetPoints().GetPoints() {
		point.RunId = old.RunId
	}
	v := oldHistory.Events[0].Version
	deliver := func(run *commonpb.WorkflowExecution, events []*historypb.HistoryEvent) error {
		raw, err := proto.Marshal(&historypb.History{Events: events})
		if err != nil {
			return err
		}
		_, err = client.ReplicateEventsV2(ctx, &historyservice.ReplicateEventsV2Request{NamespaceId: ns, WorkflowExecution: run, VersionHistoryItems: []*historyspb.VersionHistoryItem{{Version: v, EventId: events[len(events)-1].EventId}}, Events: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: raw}})
		return err
	}
	current := func() error {
		s, err := client.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: next.WorkflowId}})
		if err != nil {
			return err
		}
		if !proto.Equal(s.Execution, next) || s.NextEventId != 3 || s.FirstExecutionRunId != old.RunId || s.WorkflowStatus != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return fmt.Errorf("current changed during backfill %v", s)
		}
		return nil
	}
	for _, events := range [][]*historypb.HistoryEvent{newHistory.Events[:1], newHistory.Events[1:]} {
		if err := deliver(next, events); err != nil {
			return fmt.Errorf("deliver successor first: %w", err)
		}
	}
	if err := current(); err != nil {
		return err
	}
	for _, id := range []int64{0, 2} {
		if id == 2 {
			if err := deliver(old, oldHistory.Events[:2]); err != nil {
				return fmt.Errorf("late start: %w", err)
			}
		}
		err := deliver(old, oldHistory.Events[3:])
		st := status.Convert(err)
		if st.Code() != codes.Aborted || len(st.Details()) != 1 {
			return fmt.Errorf("missing retry detail after %d: %v", id, err)
		}
		retry, ok := st.Details()[0].(*details.RetryReplicationFailure)
		if !ok || retry.NamespaceId != ns || retry.WorkflowId != old.WorkflowId || retry.RunId != old.RunId || retry.StartEventId != id || retry.EndEventId != 4 || retry.EndEventVersion != v || (id == 0 && retry.StartEventVersion != 0) || (id == 2 && retry.StartEventVersion != v) {
			return fmt.Errorf("wrong retry range %v", st.Details())
		}
		if err := current(); err != nil {
			return err
		}
	}
	for i := 0; i < 2; i++ {
		for _, events := range [][]*historypb.HistoryEvent{oldHistory.Events[:2], oldHistory.Events[2:3], oldHistory.Events[3:]} {
			if err := deliver(old, events); err != nil {
				return fmt.Errorf("predecessor event %d pass %d: %w", events[0].EventId, i, err)
			}
			if err := current(); err != nil {
				return err
			}
		}
		for run, want := range map[*commonpb.WorkflowExecution]*historypb.History{old: oldHistory, next: newHistory} {
			got, err := fullLocalHistory(ctx, peer.workflow, name, run)
			if err != nil {
				return err
			}
			if !proto.Equal(got, want) {
				return fmt.Errorf("backfilled run %s differs: %v vs %v", run.RunId, got, want)
			}
		}
	}
	fmt.Println("verified successor-first delivery, exclusive retry ranges (0,4) (2,4), predecessor backfill and duplicate replay")
	return delayedAncestry(ctx, peer, client, name, ns, closed)
}

// Change one property per reconnect while preserving the original task and cursor.
func corruptResetReplay(task *replicationspb.ReplicationTask, attempt int32) error {
	a := task.GetHistoryTaskAttributes()
	switch attempt {
	case 1:
		// Move the version boundary back one event, retaining the fork and v2 close.
		if len(a.VersionHistoryItems) != 2 || a.VersionHistoryItems[0].EventId != 6 {
			return fmt.Errorf("unexpected reset version history %v", a.VersionHistoryItems)
		}
		a.VersionHistoryItems[0].EventId--
	case 2:
		a.BaseExecutionInfo.RunId = uuid.NewString()
	case 3:
		blob := a.Events
		if blob == nil && len(a.EventsBatches) == 1 {
			blob = a.EventsBatches[0]
		}
		var h historypb.History
		if err := proto.Unmarshal(blob.GetData(), &h); err != nil {
			return err
		}
		h.Events[0].GetWorkflowExecutionTerminatedEventAttributes().Reason += "-changed"
		data, err := proto.Marshal(&h)
		if err != nil {
			return err
		}
		blob.Data = data
	}
	return nil
}
