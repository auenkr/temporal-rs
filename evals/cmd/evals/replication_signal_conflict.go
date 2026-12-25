package main

import (
	"context"
	"fmt"
	"os"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	serverenum "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Fork a lower-clock sibling from a real v1 reset. After takeover and
// failback, deliver a delayed v2 signal while the active owner runs at v11.
type signalConflict struct {
	relay   *gapRelay
	request *historyservice.ReplicateEventsV2Request
	history *historypb.History
}

func (p *signalConflict) seed(ctx context.Context, client historyservice.HistoryServiceClient, replay *historyservice.ReplicateEventsV2Request, opened *historypb.History) error {
	p.request = proto.Clone(replay).(*historyservice.ReplicateEventsV2Request)
	p.request.WorkflowExecution.RunId = uuid.NewString()
	p.history = proto.Clone(opened).(*historypb.History)
	p.history.Events = p.history.Events[:5]
	p.history.Events[3].GetWorkflowTaskFailedEventAttributes().NewRunId = p.request.WorkflowExecution.RunId
	raw, err := proto.Marshal(&historypb.History{Events: p.history.Events[3:]})
	if err != nil {
		return err
	}
	p.request.Events.Data = raw
	_, err = client.ReplicateEventsV2(ctx, p.request)
	return err
}

func (p *signalConflict) verify(ctx context.Context, active, peer *restoreCluster, name string, winner *commonpb.WorkflowExecution) error {
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", peer.httpPort-9), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := historyservice.NewHistoryServiceClient(conn)
	req := p.request
	check := func() error {
		s, err := client.GetMutableState(local, &historyservice.GetMutableStateRequest{NamespaceId: req.NamespaceId, Execution: req.WorkflowExecution})
		if err != nil {
			return err
		}
		if s.WorkflowState != serverenum.WORKFLOW_EXECUTION_STATE_ZOMBIE || s.NextEventId != int64(len(p.history.Events)+1) {
			return fmt.Errorf("unexpected suppressed state %v", s)
		}
		got, err := fullLocalHistory(local, peer.workflow, name, req.WorkflowExecution)
		if err != nil || !proto.Equal(got, p.history) {
			return fmt.Errorf("wrong suppressed history %v: %v", got, err)
		}
		current, err := client.GetMutableState(local, &historyservice.GetMutableStateRequest{NamespaceId: req.NamespaceId, Execution: &commonpb.WorkflowExecution{WorkflowId: winner.WorkflowId}})
		if err != nil || !proto.Equal(current.GetExecution(), winner) || current.GetNextEventId() != 8 {
			return fmt.Errorf("passive current changed %v: %v", current, err)
		}
		return nil
	}
	if err := check(); err != nil {
		return err
	}
	start := smokeStartRequest(name)
	start.WorkflowId = winner.WorkflowId
	p.relay.conflictID.Store(&start.WorkflowId)
	started, err := active.workflow.StartWorkflowExecution(local, start)
	if err != nil {
		return fmt.Errorf("fresh active run: %w", err)
	}
	run := &commonpb.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: started.RunId}
	attr := &historypb.WorkflowExecutionSignaledEventAttributes{SignalName: "advance-sibling", Identity: "delayed-v2", RequestId: uuid.NewString()}
	event := &historypb.HistoryEvent{EventId: 6, Version: 2, TaskId: 1, EventTime: p.history.Events[4].EventTime, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, Attributes: &historypb.HistoryEvent_WorkflowExecutionSignaledEventAttributes{WorkflowExecutionSignaledEventAttributes: attr}}
	send := func(events ...*historypb.HistoryEvent) error {
		raw, err := proto.Marshal(&historypb.History{Events: events})
		if err != nil {
			return err
		}
		req.Events.Data = raw
		req.VersionHistoryItems = []*historyspb.VersionHistoryItem{{EventId: 5, Version: 1}, {EventId: events[len(events)-1].EventId, Version: 2}}
		_, err = client.ReplicateEventsV2(local, req)
		return err
	}
	mode := os.Getenv("RESTORE_RUST_PEERS")
	if mode == "receiver" || mode == "sender-rust" {
		for _, version := range []int64{1, 12} {
			bad := proto.Clone(event).(*historypb.HistoryEvent)
			bad.Version = version
			raw, err := proto.Marshal(&historypb.History{Events: []*historypb.HistoryEvent{bad}})
			if err != nil {
				return err
			}
			req.Events.Data = raw
			req.VersionHistoryItems = []*historyspb.VersionHistoryItem{{EventId: 5, Version: 1}, {EventId: 6, Version: version}}
			if _, err := client.ReplicateEventsV2(local, req); status.Code(err) != codes.Unavailable || p.relay.reapplications.Load() != 0 {
				return fmt.Errorf("unexpected redrive for epoch %d: %v", version, err)
			}
		}
		if err := send(event, &historypb.HistoryEvent{EventId: 7, Version: 2, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED}); status.Code(err) != codes.InvalidArgument || p.relay.reapplications.Load() != 0 {
			return fmt.Errorf("unsupported mixed batch: %v", err)
		}
	}
	events := []*historypb.HistoryEvent{event}
	mixed := os.Getenv("MIXED_REAPPLY") == "true"
	activeEvents := 3
	rustPeer := mode == "receiver" || mode == "sender-rust"
	if mixed {
		second := proto.Clone(event).(*historypb.HistoryEvent)
		second.EventId = 7
		second.GetWorkflowExecutionSignaledEventAttributes().SignalName = "second-sibling"
		second.GetWorkflowExecutionSignaledEventAttributes().RequestId = uuid.NewString()
		task := proto.Clone(p.history.Events[2]).(*historypb.HistoryEvent)
		task.EventId, task.Version, task.TaskId, task.EventTime = 8, 2, 1, event.EventTime
		task.GetWorkflowTaskStartedEventAttributes().ScheduledEventId = 5
		task.GetWorkflowTaskStartedEventAttributes().RequestId = uuid.NewString()
		activeEvents = 4
		if rustPeer {
			invalid := proto.Clone(task).(*historypb.HistoryEvent)
			invalid.GetWorkflowTaskStartedEventAttributes().ScheduledEventId = 2
			if err := send(event, second, invalid); status.Code(err) != codes.InvalidArgument || p.relay.reapplications.Load() != 0 {
				return fmt.Errorf("unrelated task schedule accepted: %v", err)
			}
			if err := check(); err != nil {
				return err
			}
		}
		events = append(events, second, task)
		p.relay.expectedSignals.Store(&historypb.History{Events: events[:2]})
	}
	restart := func(cluster *restoreCluster, rust bool, label string, ready func() error) error {
		oldPID := cluster.peers[0].Process.Pid
		if err := stopRestoreServer(cluster.peers[0]); err != nil {
			return err
		}
		cluster.peers[0] = nil
		binary, services := os.Getenv("GO_SERVER"), []string{"worker", "matching", "history"}
		if cluster == active {
			services = []string{"history"}
		}
		if rust {
			binary, services = os.Getenv("RUST_SERVER"), []string{"history"}
		}
		restarted, err := cluster.launch(ctx, binary, label, services...)
		if err != nil {
			return err
		}
		cluster.peers[0] = restarted
		fmt.Printf("%s History pid %d -> %d binary=%s\n", label, oldPID, restarted.Process.Pid, binary)
		return awaitRestore(ctx, label, func(context.Context) error { return ready() })
	}
	if err := send(events...); status.Code(err) != codes.InvalidArgument || p.relay.reapplications.Load() != 1 {
		return fmt.Errorf("expected lost reply, got %v calls=%d", err, p.relay.reapplications.Load())
	}
	if err := check(); err != nil {
		return fmt.Errorf("passive progress on failure: %w", err)
	}
	if mixed {
		if err := restart(peer, rustPeer, "passive-after-lost-reply", check); err != nil {
			return err
		}
	}
	first, err := fullLocalHistory(local, active.workflow, name, run)
	if err != nil || len(first.GetEvents()) != activeEvents || first.Events[2].Version != 11 || !proto.Equal(first.Events[2].GetWorkflowExecutionSignaledEventAttributes(), attr) {
		return fmt.Errorf("active signal missing %v: %v", first, err)
	}
	if mixed && (first.Events[3].Version != 11 || !proto.Equal(first.Events[3].GetWorkflowExecutionSignaledEventAttributes(), events[1].GetWorkflowExecutionSignaledEventAttributes())) {
		return fmt.Errorf("second active signal differs %v", first)
	}
	restartActive := mixed && os.Getenv("ACTIVE_REAPPLY_RESTART") == "true"
	if restartActive {
		ready := func() error {
			got, err := fullLocalHistory(local, active.workflow, name, run)
			if err != nil || !proto.Equal(first, got) {
				return fmt.Errorf("committed history after active restart %v: %v", got, err)
			}
			return nil
		}
		wasRust := mode == "sender" || mode == "sender-rust"
		toRust := wasRust != (os.Getenv("ACTIVE_REAPPLY_SWAP") == "true")
		fmt.Printf("active History before Rust=%t after Rust=%t\n", wasRust, toRust)
		if err := restart(active, toRust, "active-after-lost-reply", ready); err != nil {
			return err
		}
		fmt.Printf("active restart preserved %d events before retry\n", len(first.Events))
	}
	p.history.Events = append(p.history.Events, events...)
	for i := 0; i < 2; i++ {
		if mixed && i == 1 {
			if err := restart(peer, rustPeer, "passive-after-commit", check); err != nil {
				return err
			}
		}
		if mixed && rustPeer && i == 1 {
			changed := proto.Clone(event).(*historypb.HistoryEvent)
			changed.GetWorkflowExecutionSignaledEventAttributes().SignalName = "changed"
			if err := send(changed, events[1], events[2]); err == nil || p.relay.reapplications.Load() != 2 {
				return fmt.Errorf("changed duplicate accepted: %v", err)
			}
		}
		if err := send(events...); err != nil {
			return fmt.Errorf("retry %d: %w", i, err)
		}
		if err := check(); err != nil {
			return err
		}
		got, err := fullLocalHistory(local, active.workflow, name, run)
		if restartActive && i == 0 {
			// Go tracks applied source IDs in memory. A cold owner appends both signals again.
			if err != nil || len(got.GetEvents()) != 6 || !proto.Equal(first, &historypb.History{Events: got.Events[:4]}) {
				return fmt.Errorf("unexpected active retry history %v: %v", got, err)
			}
			for j, signal := range got.Events[4:] {
				if signal.EventId != int64(5+j) || signal.Version != 11 || signal.EventType != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED || !proto.Equal(signal.GetWorkflowExecutionSignaledEventAttributes(), events[j].GetWorkflowExecutionSignaledEventAttributes()) {
					return fmt.Errorf("unexpected redelivered signal %v", signal)
				}
			}
			first = got
		}
		if err != nil || !proto.Equal(first, got) || p.relay.reapplications.Load() != 2 {
			return fmt.Errorf("redelivery %d changed active history %v calls=%d: %v", i, got, p.relay.reapplications.Load(), err)
		}
	}
	fmt.Printf("verified suppressed v2 -> v11, lost response, retry and duplicate with two Admin calls and %d active signals\n", len(first.Events)-2)
	return nil
}
