package main

import (
	"context"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

// One real standby reader per round. Never synthesize an acknowledgement or
// let a new stream reuse evidence from the previous Frontend process.
type adminRound struct {
	ctx         context.Context
	workflow    string
	ready       chan struct{}
	done        chan error
	last        atomic.Int64
	ack         atomic.Int64
	winning     chan *history.History
	split       bool
	startID     atomic.Int64
	startAck    atomic.Int64
	dropAck     bool
	replayID    int64
	forward     string
	version     int64
	timerClose  int64
	checkpoint  bool
	scheduleRun atomic.Pointer[common.WorkflowExecution]
	branchStart bool
	continueRun atomic.Pointer[common.WorkflowExecution]
	successor   string
	lag         *heartbeatLag
	tip         atomic.Int64
	stopAtStart bool
	startEvent  *history.HistoryEvent
}

func (r *adminRound) bridge(down grpc.ServerStream, md metadata.MD, source *grpc.ClientConn) error {
	ctx, cancel := context.WithCancel(metadata.NewOutgoingContext(r.ctx, md))
	defer cancel()
	stop := context.AfterFunc(down.Context(), cancel)
	defer stop()
	up, err := admin.NewAdminServiceClient(source).StreamWorkflowReplicationMessages(ctx)
	if err != nil {
		return err
	}
	var received atomic.Bool
	started := time.Now()
	if r.lag != nil {
		upDeadline, _ := up.Context().Deadline()
		downDeadline, _ := down.Context().Deadline()
		fmt.Printf("heartbeat deadlines upstream=%v downstream=%v\n", upDeadline, downDeadline)
	}
	go func() {
		first := true
		for {
			req := new(admin.StreamWorkflowReplicationMessagesRequest)
			if err := down.RecvMsg(req); err != nil {
				if r.lag != nil {
					fmt.Printf("heartbeat receiver ended: %v\n", err)
				}
				cancel()
				return
			}
			ack := req.GetSyncReplicationState().GetInclusiveLowWatermark()
			if r.lag != nil {
				fmt.Printf("heartbeat status elapsed=%v ack=%d held=%d\n", time.Since(started), ack, r.last.Load())
			}
			if id := r.last.Load(); r.dropAck && id > 0 && ack > id {
				fmt.Printf("dropping reverse ACK %d for task %d\n", ack, id)
				r.ack.Store(ack)
				cancel()
				return
			}
			if err := up.Send(req); err != nil {
				if r.lag != nil {
					fmt.Printf("heartbeat ACK %d forwarding failed: %v\n", ack, err)
				}
				cancel()
				return
			}
			if id := r.last.Load(); r.lag != nil && id > 0 && ack <= id && ack >= r.startAck.Load() {
				r.lag.idle.Add(1)
			}
			if id := r.startID.Load(); id > 0 && ack > id {
				r.startAck.CompareAndSwap(0, ack)
			}
			if first && received.Load() && ack > 0 {
				fmt.Printf("Admin stream initial ack=%d\n", ack)
				close(r.ready)
				first = false
			}
			if id := r.last.Load(); id > 0 && ack > id {
				r.ack.Store(ack)
				if up.CloseSend() != nil {
					cancel()
				}
				return
			}
		}
	}()
	var held *common.DataBlob
	var winning *history.History
	for {
		resp, err := up.Recv()
		if err != nil && r.lag != nil {
			fmt.Printf("heartbeat upstream ended elapsed=%v context=%v downstream=%v err=%v\n", time.Since(started), ctx.Err(), down.Context().Err(), err)
		}
		if err == io.EOF && r.ack.Load() > r.last.Load() && r.last.Load() > 0 {
			return nil
		}
		if err != nil {
			return fmt.Errorf("stream ended task=%d ack=%d: %w", r.last.Load(), r.ack.Load(), err)
		}
		received.Store(true)
		if r.winning != nil {
			// Hold the watermark with the start. Deliver both original blobs in
			// one HistoryV2 task so no transaction opens between the batches.
			batch := resp.GetMessages()
			keep := batch.ReplicationTasks[:0]
			for _, task := range batch.ReplicationTasks {
				a := task.GetHistoryTaskAttributes()
				if a.GetWorkflowId() == r.workflow {
					if winning == nil {
						fmt.Printf("holding reverse task %d\n", task.SourceTaskId)
						select {
						case winning = <-r.winning:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					blobs := a.EventsBatches
					if a.Events != nil {
						blobs = []*common.DataBlob{a.Events}
					}
					for _, blob := range blobs {
						var events history.History
						if err := proto.Unmarshal(blob.Data, &events); err != nil {
							return err
						}
						if held == nil && proto.Equal(&events, &history.History{Events: winning.Events[6:7]}) {
							if r.split {
								if len(blobs) != 1 || len(batch.ReplicationTasks) != 1 {
									return fmt.Errorf("expected isolated start")
								}
								r.startID.Store(task.SourceTaskId)
								continue
							}
							held = blob
							continue
						}
						if (!r.split && held == nil) || !proto.Equal(&events, &history.History{Events: winning.Events[7:]}) {
							return fmt.Errorf("unexpected reverse task: %v", &events)
						}
						if r.replayID != 0 {
							if task.SourceTaskId != r.replayID || len(blobs) != 1 {
								return fmt.Errorf("unexpected reconnect task %d", task.SourceTaskId)
							}
							fmt.Printf("replayed displaced completion %d\n", task.SourceTaskId)
						} else if r.split {
							if r.startID.Load() == 0 || task.SourceTaskId <= r.startID.Load() {
								return fmt.Errorf("missing separate start")
							}
							if err := awaitRestoreFor(ctx, 20*time.Second, "separate start acknowledged", func(context.Context) error {
								if r.startAck.Load() <= r.startID.Load() {
									return fmt.Errorf("no start ACK")
								}
								return nil
							}); err != nil {
								return err
							}
						} else {
							a.Events, a.EventsBatches = nil, []*common.DataBlob{held, blob}
						}
						held = nil
						r.last.Store(task.SourceTaskId)
					}
					if held != nil {
						continue
					}
				}
				keep = append(keep, task)
			}
			if held != nil {
				if len(keep) != 0 {
					return fmt.Errorf("unrelated reverse tasks during hold")
				}
				continue
			}
			batch.ReplicationTasks = keep
		}
		for _, task := range resp.GetMessages().GetReplicationTasks() {
			if beat := task.GetSyncActivityTaskAttributes(); r.checkpoint && beat.GetWorkflowId() == r.workflow && beat.GetDetails() != nil {
				if r.lag == nil {
					r.last.Store(task.SourceTaskId)
				} else {
					run := r.lag.run.Load()
					if run == nil || beat.RunId != run.RunId || beat.Version != 1 || beat.Attempt != 1 || beat.ScheduledEventId != 5 || beat.StartedEventId == 0 || beat.LastHeartbeatTime == nil {
						return fmt.Errorf("unexpected heartbeat task: %v", beat)
					}
					switch {
					case proto.Equal(beat.Details, activityBeat(run, 1)):
						r.startID.CompareAndSwap(0, task.SourceTaskId)
					case proto.Equal(beat.Details, activityBeat(run, 2)):
						if r.last.Load() == 0 {
							r.last.Store(task.SourceTaskId)
							r.lag.held <- beat.LastHeartbeatTime.AsTime()
							select {
							case <-r.lag.release:
							case <-ctx.Done():
								return ctx.Err()
							}
						}
					default:
						return fmt.Errorf("unexpected checkpoint: %v", beat.Details)
					}
				}
			}
			a := task.GetHistoryTaskAttributes()
			if a.GetWorkflowId() != r.workflow {
				continue
			}
			blobs := a.EventsBatches
			if a.Events != nil {
				blobs = []*common.DataBlob{a.Events}
			}
			for _, blob := range blobs {
				var events history.History
				if err := proto.Unmarshal(blob.Data, &events); err != nil {
					return err
				}
				for _, event := range events.Events {
					fmt.Printf("Admin stream task=%d event=%d type=%v\n", task.SourceTaskId, event.EventId, event.EventType)
					if run := r.continueRun.Load(); run != nil && event.EventId == 5 {
						next := event.GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId()
						if a.GetRunId() != run.RunId || event.Version != 1 || next == "" || next != a.GetNewRunId() || a.GetNewRunEvents() == nil {
							return fmt.Errorf("unexpected continuation task=%d next=%s linked=%s", task.SourceTaskId, next, a.GetNewRunId())
						}
						if r.successor == "" {
							r.last.Store(task.SourceTaskId)
						} else if next != r.successor || !r.startID.CompareAndSwap(0, task.SourceTaskId) {
							return fmt.Errorf("unexpected replayed continuation %s", next)
						}
					}
					if r.successor != "" && a.GetRunId() == r.successor && event.EventId == 2 {
						if event.GetWorkflowTaskScheduledEventAttributes() == nil || event.Version != 1 || r.startID.Load() <= 0 || task.SourceTaskId <= r.startID.Load() {
							return fmt.Errorf("unexpected successor schedule %v", event)
						}
						r.last.Store(task.SourceTaskId)
					}
					if r.branchStart && event.EventId == 1 {
						if r.lag != nil {
							select {
							case <-r.lag.release:
							case <-ctx.Done():
								return ctx.Err()
							}
						}
						run := r.scheduleRun.Load()
						if run == nil || run.RunId != a.GetRunId() || event.Version != 1 || event.GetWorkflowExecutionStartedEventAttributes() == nil {
							return fmt.Errorf("unexpected branch start: %v", event)
						}
						r.last.Store(task.SourceTaskId)
					}
					if run := r.scheduleRun.Load(); run != nil && event.EventId == 5 {
						if a.GetRunId() != run.RunId || event.Version != 1 || event.GetActivityTaskScheduledEventAttributes().GetActivityId() != "checkpoint" {
							return fmt.Errorf("unexpected schedule history: %v", event)
						}
						if r.lag != nil {
							r.last.Store(task.SourceTaskId)
						} else {
							r.startID.Store(task.SourceTaskId)
						}
					}
					if r.forward != "" && event.Version == r.version {
						if !r.stopAtStart && r.startEvent != nil && r.tip.Load() == 10 && event.EventId == 10 &&
							a.GetRunId() == r.forward && task.SourceTaskId == r.replayID && proto.Equal(event, r.startEvent) {
							fmt.Printf("verified repeated forward start task=%d\n", task.SourceTaskId)
							r.startEvent = nil
							continue
						}
						if a.GetRunId() != r.forward || event.EventId != r.tip.Load()+1 {
							return fmt.Errorf("unexpected forward event %d after %d", event.EventId, r.tip.Load())
						}
						r.tip.Store(event.EventId)
						if r.stopAtStart && event.EventId == 10 && event.EventType == enums.EVENT_TYPE_WORKFLOW_TASK_STARTED {
							r.startEvent = event
							r.last.Store(task.SourceTaskId)
						}
						if (event.EventId == 13 || event.EventId == r.timerClose) && event.EventType == enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED {
							r.last.Store(task.SourceTaskId)
						}
					}
					if event.EventId == 3 && event.EventType == enums.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED {
						r.last.Store(task.SourceTaskId)
					}
				}
			}
		}
		if err := down.SendMsg(resp); err != nil {
			return err
		}
		if r.lag != nil && r.last.Load() > 0 && len(resp.GetMessages().GetReplicationTasks()) > 0 {
			fmt.Printf("forwarded delayed heartbeat frame through %d\n", resp.GetMessages().GetExclusiveHighWatermark())
		}
	}
}

func adminStreamRound(parent context.Context, local, peer *restoreCluster, name, ns string, round int) error {
	ctx, cancel := context.WithTimeout(parent, 80*time.Second)
	defer cancel()
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(ns, "admin-stream-")
	r := &adminRound{ctx: ctx, workflow: req.WorkflowId, ready: make(chan struct{}), done: make(chan error, 1)}
	select {
	case local.adminRounds <- r:
	case <-ctx.Done():
		return fmt.Errorf("no standby reader: %w", ctx.Err())
	}
	select {
	case <-r.ready:
	case err := <-r.done:
		return fmt.Errorf("early stream end: %v", err)
	case <-ctx.Done():
		return fmt.Errorf("no stream response: %w", ctx.Err())
	}
	start, err := local.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: start.RunId}
	if _, err := local.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Reason: "admin stream"}); err != nil {
		return err
	}
	want, err := fullLocalHistory(ctx, local.workflow, name, run)
	if err != nil || len(want.GetEvents()) != 3 || want.Events[2].EventType != enums.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED {
		return fmt.Errorf("expected three source events: %v", err)
	}
	select {
	case err := <-r.done:
		if err != nil {
			return err
		}
	case <-ctx.Done():
		return fmt.Errorf("stream timeout task=%d ack=%d", r.last.Load(), r.ack.Load())
	}
	got, err := fullLocalHistory(ctx, peer.workflow, name, run)
	if err != nil || !proto.Equal(want, got) {
		return fmt.Errorf("standby history mismatch events=%d: %v", len(got.GetEvents()), err)
	}
	fmt.Printf("Admin stream round=%d shard=1 task=%d ack=%d exact events=3 EOF\n", round, r.last.Load(), r.ack.Load())
	return adminDLQReplication(ctx, local, ns, run, r.last.Load(), want.Events[2])
}
