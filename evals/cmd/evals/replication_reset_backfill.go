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
	details "go.temporal.io/server/api/errordetails/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	workflowspb "go.temporal.io/server/api/workflow/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Fresh keys keep the live stream from repairing the intentionally omitted base.
func delayedReset(ctx context.Context, peer *restoreCluster, client historyservice.HistoryServiceClient, name, ns string, closed, opened *historypb.History) error {
	for _, openBase := range []bool{false, true} {
		if err := competingResets(ctx, peer, client, name, ns, closed, opened, openBase); err != nil {
			return fmt.Errorf("open base %v: %w", openBase, err)
		}
	}
	return nil
}

func competingResets(ctx context.Context, peer *restoreCluster, client historyservice.HistoryServiceClient, name, ns string, closed, opened *historypb.History, openBase bool) error {
	wid := uuid.NewString()
	run := func() *commonpb.WorkflowExecution {
		return &commonpb.WorkflowExecution{WorkflowId: wid, RunId: uuid.NewString()}
	}
	old, a, b, stale := run(), run(), run(), run()
	base := proto.Clone(closed).(*historypb.History)
	start := base.Events[0].GetWorkflowExecutionStartedEventAttributes()
	start.WorkflowId, start.FirstExecutionRunId, start.OriginalExecutionRunId = wid, old.RunId, old.RunId
	v := base.Events[0].Version
	fork := func(target *commonpb.WorkflowExecution, delta int64) *historypb.History {
		h := proto.Clone(opened).(*historypb.History)
		copy(h.Events[:3], base.Events[:3])
		f := h.Events[3].GetWorkflowTaskFailedEventAttributes()
		f.BaseRunId, f.NewRunId = old.RunId, target.RunId
		for _, e := range h.Events[3:] {
			e.TaskId += delta
		}
		return h
	}
	ha, hb, hs := fork(a, 0), fork(b, 100), fork(stale, 50)
	send := func(target *commonpb.WorkflowExecution, events []*historypb.HistoryEvent) error {
		raw, err := proto.Marshal(&historypb.History{Events: events})
		if err != nil {
			return err
		}
		req := &historyservice.ReplicateEventsV2Request{NamespaceId: ns, WorkflowExecution: target, VersionHistoryItems: []*historyspb.VersionHistoryItem{{Version: v, EventId: events[len(events)-1].EventId}}, Events: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: raw}}
		if target != old && events[0].EventId > 3 {
			req.BaseExecutionInfo = &workflowspb.BaseExecutionInfo{RunId: old.RunId, LowestCommonAncestorEventId: 3, LowestCommonAncestorEventVersion: v}
		}
		_, err = client.ReplicateEventsV2(ctx, req)
		return err
	}
	current := func(want *commonpb.WorkflowExecution) error {
		s, err := client.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: wid}})
		if err != nil {
			return err
		}
		if !proto.Equal(s.Execution, want) || s.NextEventId != 6 || s.WorkflowStatus != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return fmt.Errorf("want current %v got %v", want, s)
		}
		return nil
	}
	zombie := func(target *commonpb.WorkflowExecution, want *historypb.History) error {
		s, err := client.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: target})
		if err != nil {
			return err
		}
		if !proto.Equal(s.Execution, target) || s.WorkflowState != serverenum.WORKFLOW_EXECUTION_STATE_ZOMBIE || s.WorkflowStatus != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING || s.NextEventId != int64(len(want.Events)+1) {
			return fmt.Errorf("wrong suppressed state %v", s)
		}
		got, err := fullLocalHistory(ctx, peer.workflow, name, target)
		if err != nil {
			return err
		}
		if !proto.Equal(got, want) {
			return fmt.Errorf("suppression changed history %v vs %v", got, want)
		}
		return nil
	}
	if openBase {
		for _, events := range [][]*historypb.HistoryEvent{base.Events[:2], base.Events[2:3]} {
			if err := send(old, events); err != nil {
				return err
			}
		}
		for i := 0; i < 2; i++ {
			if err := send(a, ha.Events[3:]); err != nil {
				return fmt.Errorf("suppress base: %w", err)
			}
			if err := current(a); err != nil {
				return err
			}
			if err := zombie(old, &historypb.History{Events: base.Events[:3]}); err != nil {
				return err
			}
		}
		for i := 0; i < 2; i++ {
			if err := send(old, base.Events[3:]); err != nil {
				return fmt.Errorf("late close: %w", err)
			}
			if err := current(a); err != nil {
				return err
			}
		}
		for target, want := range map[*commonpb.WorkflowExecution]*historypb.History{old: base, a: ha} {
			got, err := fullLocalHistory(ctx, peer.workflow, name, target)
			if err != nil {
				return err
			}
			if !proto.Equal(got, want) {
				return fmt.Errorf("late close history differs %v vs %v", got, want)
			}
		}
		fmt.Println("verified open base suppression, duplicate reset, delayed close and duplicate close")
		return nil
	}
	for _, bounds := range [][3]int64{{3, v, 5}, {0, 0, 4}} {
		st := status.Convert(send(a, ha.Events[bounds[2]-1:]))
		if st.Code() != codes.Aborted || len(st.Details()) != 1 {
			return fmt.Errorf("missing retry for %v: %v", bounds, st)
		}
		r, ok := st.Details()[0].(*details.RetryReplicationFailure)
		if !ok || r.NamespaceId != ns || r.WorkflowId != wid || r.RunId != a.RunId || r.StartEventId != bounds[0] || r.StartEventVersion != bounds[1] || r.EndEventId != bounds[2] || r.EndEventVersion != v {
			return fmt.Errorf("wrong retry %v", st.Details())
		}
	}
	for _, events := range [][]*historypb.HistoryEvent{ha.Events[:2], ha.Events[2:3], ha.Events[3:]} {
		if err := send(a, events); err != nil {
			return fmt.Errorf("repair %d: %w", events[0].EventId, err)
		}
	}
	for i := 0; i < 2; i++ {
		for _, events := range [][]*historypb.HistoryEvent{base.Events[:2], base.Events[2:3], base.Events[3:]} {
			if err := send(old, events); err != nil {
				return fmt.Errorf("late base %d: %w", events[0].EventId, err)
			}
			if err := current(a); err != nil {
				return err
			}
		}
		if err := send(a, ha.Events[3:]); err != nil {
			return err
		}
	}
	last := ha.Events[4]
	end := &historypb.HistoryEvent{EventId: 6, Version: v, TaskId: last.TaskId + 1, EventTime: last.EventTime, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, Attributes: &historypb.HistoryEvent_WorkflowExecutionTerminatedEventAttributes{WorkflowExecutionTerminatedEventAttributes: &historypb.WorkflowExecutionTerminatedEventAttributes{Reason: "second reset"}}}
	ha.Events = append(ha.Events, end)
	if err := send(a, ha.Events[5:]); err != nil {
		return fmt.Errorf("close first reset: %w", err)
	}
	for i := 0; i < 2; i++ {
		for _, entry := range []struct {
			target *commonpb.WorkflowExecution
			h      *historypb.History
		}{{b, hb}, {stale, hs}} {
			if err := send(entry.target, entry.h.Events[3:]); err != nil {
				return fmt.Errorf("sibling reset %s: %w", entry.target.RunId, err)
			}
			if err := current(b); err != nil {
				return err
			}
		}
	}
	c := run()
	hc := fork(c, 200)
	for i := 0; i < 2; i++ {
		for _, entry := range []struct {
			target *commonpb.WorkflowExecution
			h      *historypb.History
		}{{c, hc}, {b, hb}, {stale, hs}} {
			if err := send(entry.target, entry.h.Events[3:]); err != nil {
				return fmt.Errorf("open sibling suppression %s: %w", entry.target.RunId, err)
			}
			if err := current(c); err != nil {
				return err
			}
			if err := zombie(b, hb); err != nil {
				return err
			}
		}
	}
	fmt.Println("verified newer reset suppressed open sibling without changing its history and duplicates retained current")
	// Compare Go's existing-workflow path with Rust's explicit redrive guard.
	// Each trial advances a different zombie so even a rejected delivery has
	// a contiguous event ID. Run the winning clock last.
	tied := run()
	ht := fork(tied, 75)
	if err := send(tied, ht.Events[3:]); err != nil {
		return fmt.Errorf("create tied trial: %w", err)
	}
	mode := os.Getenv("RESTORE_RUST_PEERS")
	rust := mode == "receiver" || mode == "receiver-reverse" || mode == "sender-rust"
	for _, trial := range []struct {
		target *commonpb.WorkflowExecution
		h      *historypb.History
		offset int64
	}{{stale, hs, -1}, {tied, ht, 0}, {b, hb, 1}} {
		if err := zombie(trial.target, trial.h); err != nil {
			return err
		}
		// A workflow task start advances the clock without remote signal reapplication.
		advance := proto.Clone(base.Events[2]).(*historypb.HistoryEvent)
		advance.EventId, advance.EventTime, advance.TaskId = 6, hc.Events[4].EventTime, hc.Events[4].TaskId+trial.offset
		started := advance.GetWorkflowTaskStartedEventAttributes()
		started.ScheduledEventId, started.RequestId = 5, uuid.NewString()
		winner, loser := c, trial.target
		wantCurrent, wantZombie := hc, trial.h
		if !rust {
			trial.h.Events = append(trial.h.Events, advance)
			if trial.offset > 0 {
				winner, loser = trial.target, c
				wantCurrent, wantZombie = trial.h, hc
			}
		}
		for pass := 0; pass < 2; pass++ {
			err := send(trial.target, []*historypb.HistoryEvent{advance})
			if rust {
				if status.Code(err) != codes.Unimplemented || status.Convert(err).Message() != "advancing a suppressed reset" {
					return fmt.Errorf("unexpected Rust guard offset %d: %v", trial.offset, err)
				}
			} else if err != nil {
				return fmt.Errorf("Go sibling offset %d: %w", trial.offset, err)
			}
			s, err := client.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: wid}})
			if err != nil {
				return err
			}
			if !proto.Equal(s.Execution, winner) || s.WorkflowState != serverenum.WORKFLOW_EXECUTION_STATE_RUNNING || s.NextEventId != int64(len(wantCurrent.Events)+1) {
				return fmt.Errorf("offset %d expected current %v got %v", trial.offset, winner, s)
			}
			if err := zombie(loser, wantZombie); err != nil {
				return fmt.Errorf("offset %d: %w", trial.offset, err)
			}
			got, err := fullLocalHistory(ctx, peer.workflow, name, winner)
			if err != nil {
				return err
			}
			if !proto.Equal(got, wantCurrent) {
				return fmt.Errorf("offset %d unexpected winner history %v", trial.offset, got)
			}
		}
		fmt.Printf("verified suppressed sibling offset=%d guarded=%v promoted=%v duplicate=true\n", trial.offset, rust, winner == trial.target)
	}
	if !rust {
		// This synthetic run only exists on the standby. Close the promoted
		// task before failover so its timeout cannot enter the live stream.
		closeEvent := proto.Clone(end).(*historypb.HistoryEvent)
		closeEvent.EventId, closeEvent.TaskId = 7, hb.Events[5].TaskId+1
		closeEvent.EventTime = hb.Events[5].EventTime
		hb.Events = append(hb.Events, closeEvent)
		if err := send(b, hb.Events[6:]); err != nil {
			return fmt.Errorf("close promoted sibling: %w", err)
		}
	}
	for target, want := range map[*commonpb.WorkflowExecution]*historypb.History{old: base, a: ha, b: hb, stale: hs, c: hc} {
		got, err := fullLocalHistory(ctx, peer.workflow, name, target)
		if err != nil {
			return err
		}
		if !proto.Equal(got, want) {
			return fmt.Errorf("reset history differs %v vs %v", got, want)
		}
	}
	fmt.Println("verified reset retry ranges (3,5) (0,4), delayed base, duplicate delivery, newer and stale sibling resets")
	return nil
}
