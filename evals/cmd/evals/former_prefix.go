package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Only inject malformed identities on the Rust receiver. The valid task
// must be redelivered on the same stream cursor after each rejection.
func formerNegative() bool {
	mode := os.Getenv("RESTORE_RUST_PEERS")
	return os.Getenv("FORMER_PREFIX") == "absent" && (mode == "sender" || mode == "sender-rust")
}

func resetProbes() int32 {
	mode := os.Getenv("RESTORE_RUST_PEERS")
	if os.Getenv("DIVERGENT_RESET") == "true" && (mode == "sender" || mode == "sender-rust") {
		return 2
	}
	return 0
}

func formerPrefix(ctx context.Context, a, b *restoreCluster, name, mode string) error {
	r := b.reverse
	switchOwner := func(from, to *restoreCluster, v int64) error {
		_, err := a.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, ReplicationConfig: &replicationpb.NamespaceReplicationConfig{ActiveClusterName: to.name}})
		if err != nil {
			return err
		}
		for _, peer := range []*restoreCluster{a, b} {
			if err := awaitRestore(ctx, "observed ownership", func(ctx context.Context) error {
				d, err := peer.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
				if err != nil {
					return err
				}
				if d.FailoverVersion != v {
					return fmt.Errorf("version %d", d.FailoverVersion)
				}
				return nil
			}); err != nil {
				return err
			}
		}
		return checkFailoverRouting(ctx, name, from, to, v, nil)
	}
	d, err := a.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	cursor := func(ctx context.Context) (int64, error) {
		shard, err := adminservice.NewAdminServiceClient(b.conn).GetShard(ctx, &adminservice.GetShardRequest{ShardId: 1})
		if err != nil {
			return 0, err
		}
		reader := shard.GetShardInfo().GetQueueStates()[3].GetReaderStates()[1<<32|1]
		if len(reader.GetScopes()) == 0 {
			return -1, nil
		}
		return reader.Scopes[0].GetRange().GetInclusiveMin().GetTaskId(), nil
	}
	if err := awaitRestore(ctx, "durable reverse reader", func(ctx context.Context) error {
		n, err := cursor(ctx)
		if err != nil {
			return err
		}
		if n < 0 {
			return fmt.Errorf("absent reader")
		}
		return nil
	}); err != nil {
		return err
	}
	if err := switchOwner(a, b, 2); err != nil {
		return err
	}
	var delayed *wf.StartWorkflowExecutionRequest
	start := func(prefix string) (*commonpb.WorkflowExecution, error) {
		req := smokeStartRequest(name)
		req.WorkflowId = shardOnePrefixed(d.NamespaceInfo.Id, prefix)
		req.WorkflowExecutionTimeout = durationpb.New(10 * time.Minute)
		if mode == "stream" && prefix == "gap-" {
			req.WorkflowTaskTimeout = durationpb.New(2 * time.Minute)
			delayed = req
		}
		res, err := b.workflow.StartWorkflowExecution(ctx, req)
		if err != nil {
			return nil, err
		}
		return &commonpb.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: res.RunId}, nil
	}
	divergent := os.Getenv("DIVERGENT_RESET") == "true"
	losing := os.Getenv("LOSING_INPUTS") == "true"
	if losing && (divergent || mode != "stream" || os.Getenv("STREAM_COMMIT") != "cold" || os.Getenv("GITHUB_ACTIONS") != "true") {
		return fmt.Errorf("losing inputs require isolated cold stream")
	}
	completion := os.Getenv("DELAYED_COMPLETION") == "true"
	flush := os.Getenv("STARTED_FLUSH") == "true"
	if flush && (!completion || losing || divergent || mode != "stream" || os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("STREAM_COMMIT") != "cold") {
		return fmt.Errorf("started flush requires isolated cold completion relay")
	}
	markers := []string{"delayed-marker"}
	if os.Getenv("DELAYED_MARKERS") == "true" {
		markers = append(markers, "second-marker", "third-marker")
	}
	closeID := 7 + len(markers)
	var winner *commonpb.WorkflowExecution
	var prefix, committed, beforeDisconnect, partial *historypb.History
	exact := func(ctx context.Context, run *commonpb.WorkflowExecution, count int) error {
		local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
		if losing && prefix != nil && run.WorkflowId == delayed.WorkflowId {
			h, err := checkLosingInputs(local, a, name, run, prefix, committed)
			if err != nil {
				return err
			}
			if beforeDisconnect != nil && !proto.Equal(beforeDisconnect, h) {
				return fmt.Errorf("winner changed on replay")
			}
			beforeDisconnect = h
			return nil
		}
		if winner != nil && run.RunId == winner.RunId {
			current, err := a.workflow.DescribeWorkflowExecution(local, &wf.DescribeWorkflowExecutionRequest{Namespace: name, Execution: &commonpb.WorkflowExecution{WorkflowId: winner.WorkflowId}})
			if err != nil || !proto.Equal(current.GetWorkflowExecutionInfo().GetExecution(), winner) {
				return fmt.Errorf("wrong current reset %v: %v", current.GetWorkflowExecutionInfo().GetExecution(), err)
			}
			h, err := fullLocalHistory(local, a.workflow, name, winner)
			if err != nil || len(h.GetEvents()) != 7 || !proto.Equal(prefix, &historypb.History{Events: h.Events[:5]}) {
				return fmt.Errorf("winning history %v: %v", h, err)
			}
			for i, event := range h.Events[5:] {
				if event.EventId != int64(i+6) || event.Version != 11 || !proto.Equal(event.GetWorkflowExecutionSignaledEventAttributes(), committed.Events[4+2*i].GetWorkflowExecutionSignaledEventAttributes()) {
					return fmt.Errorf("wrong reapplied signal %v", event)
				}
			}
			if partial != nil && !proto.Equal(partial, &historypb.History{Events: h.Events[:6]}) {
				return fmt.Errorf("partial commit changed on replay %v", h)
			}
			if beforeDisconnect != nil && !proto.Equal(beforeDisconnect, h) {
				return fmt.Errorf("winning history changed after replay %v", h)
			}
			beforeDisconnect = h
			return nil
		}
		source, err := fullLocalHistory(local, b.workflow, name, run)
		if err != nil {
			return err
		}
		replica, err := fullLocalHistory(local, a.workflow, name, run)
		fmt.Printf("prefix=%s run=%s source=%d replica=%d err=%v\n", mode, run.RunId, len(source.Events), len(replica.GetEvents()), err)
		if err != nil {
			return err
		}
		if len(source.Events) != count || !proto.Equal(source, replica) {
			return fmt.Errorf("history mismatch %s", run.RunId)
		}
		if count == 7 {
			if beforeDisconnect != nil && !proto.Equal(beforeDisconnect, replica) {
				return fmt.Errorf("committed history changed on replay %v", replica)
			}
			failed := source.Events[5].GetWorkflowTaskFailedEventAttributes()
			if !proto.Equal(&historypb.History{Events: committed.Events[:5]}, &historypb.History{Events: source.Events[:5]}) || failed.GetCause() != enumspb.WORKFLOW_TASK_FAILED_CAUSE_FAILOVER_CLOSE_COMMAND || failed.GetStartedEventId() != 5 || failed.GetScheduledEventId() != 2 || source.Events[5].Version != 11 || source.Events[6].Version != 11 || source.Events[6].GetWorkflowTaskScheduledEventAttributes() == nil {
				return fmt.Errorf("unexpected failover history %v", source)
			}
			if completion {
				for _, peer := range []*restoreCluster{a, b} {
					state, err := adminservice.NewAdminServiceClient(peer.conn).DescribeMutableState(local, &adminservice.DescribeMutableStateRequest{Namespace: name, Execution: run})
					branches := state.GetDatabaseMutableState().GetExecutionInfo().GetVersionHistories()
					if err != nil || len(branches.GetHistories()) != 2 || branches.CurrentVersionHistoryIndex < 0 || branches.CurrentVersionHistoryIndex > 1 {
						return fmt.Errorf("%s missing completion fork %v: %v", peer.name, branches, err)
					}
					winning := branches.Histories[branches.CurrentVersionHistoryIndex].Items
					losing := branches.Histories[1-branches.CurrentVersionHistoryIndex].Items
					if len(winning) != 2 || winning[0].EventId != 5 || winning[0].Version != 2 || winning[1].EventId != 7 || winning[1].Version != 11 || len(losing) != 1 || losing[0].EventId != int64(closeID) || losing[0].Version != 2 {
						return fmt.Errorf("%s wrong completion branches %v", peer.name, branches)
					}
					fmt.Printf("%s winner=5@2,7@11 retained=%d@2\n", peer.name, closeID)
				}
			}
			if r.disconnect != nil && beforeDisconnect == nil {
				beforeDisconnect = replica
			}
		}
		return nil
	}
	marker, err := start("marker-")
	if err != nil {
		return err
	}
	if err := awaitRestore(ctx, "marker prefix", func(ctx context.Context) error { return exact(ctx, marker, 2) }); err != nil {
		return err
	}
	markerStart := r.resetID.Load()
	r.gate.Store(mode == "absent")
	first, err := start("gap-")
	if err != nil {
		return err
	}
	if mode == "known" || mode == "stream" {
		if err := awaitRestore(ctx, "known prefix", func(ctx context.Context) error { return exact(ctx, first, 2) }); err != nil {
			return err
		}
		if divergent {
			poll, cancel := context.WithTimeout(ctx, 45*time.Second)
			defer cancel()
			task, err := b.workflow.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: delayed.TaskQueue, Identity: delayed.Identity})
			if err != nil || !proto.Equal(task.GetWorkflowExecution(), first) || task.GetStartedEventId() != 3 {
				return fmt.Errorf("unexpected base task %v: %v", task, err)
			}
			if _, err := b.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Identity: delayed.Identity}); err != nil {
				return err
			}
			if err := awaitRestore(ctx, "completed reset base", func(ctx context.Context) error { return exact(ctx, first, 4) }); err != nil {
				return err
			}
		}
		r.gate.Store(!flush)
	}
	runs := []*commonpb.WorkflowExecution{first, marker}
	count := 3
	if mode == "stream" {
		local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
		for _, signal := range []string{"first-delayed", "second-delayed"} {
			if _, err := b.workflow.SignalWorkflowExecution(local, &wf.SignalWorkflowExecutionRequest{Namespace: name, WorkflowExecution: first, SignalName: signal, RequestId: uuid.NewString()}); err != nil {
				return err
			}
		}
		if losing {
			committed, err = acceptLosingUpdate(local, b, name, d.NamespaceInfo.Id, first, delayed)
			if err != nil {
				return err
			}
		} else if divergent {
			committed, err = fullLocalHistory(local, b.workflow, name, first)
			if err != nil || len(committed.GetEvents()) != 7 || committed.Events[4].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "first-delayed" || committed.Events[5].GetWorkflowTaskScheduledEventAttributes() == nil || committed.Events[6].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "second-delayed" {
				return fmt.Errorf("wrong divergent source %v: %v", committed, err)
			}
		} else {
			if flush {
				// Hold both the start and completion so failover queue scans
				// cannot close the started task before stream delivery.
				if err := awaitRestore(ctx, "replicated signal prefix", func(ctx context.Context) error {
					return checkFlushRow(ctx, a, first.RunId, false)
				}); err != nil {
					return err
				}
				r.gate.Store(true)
			}
			poll, cancel := context.WithTimeout(ctx, 90*time.Second)
			defer cancel()
			var task *wf.PollWorkflowTaskQueueResponse
			for {
				task, err = b.workflow.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: delayed.TaskQueue, Identity: delayed.Identity})
				if err != nil || len(task.GetTaskToken()) != 0 || poll.Err() != nil {
					break
				}
			}
			if err != nil || !proto.Equal(task.GetWorkflowExecution(), first) || task.GetStartedEventId() != 5 {
				return fmt.Errorf("wrong delayed task %v: %v", task.GetWorkflowExecution(), err)
			}
			committed, err = fullLocalHistory(local, b.workflow, name, first)
			if err != nil || len(committed.GetEvents()) != 5 || committed.Events[2].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "first-delayed" || committed.Events[3].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "second-delayed" || committed.Events[4].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 2 {
				return fmt.Errorf("unexpected mixed source history %v: %v", committed, err)
			}
			if completion {
				commands := make([]*commandpb.Command, 0, len(markers)+1)
				for _, label := range markers {
					commands = append(commands, &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER, Attributes: &commandpb.Command_RecordMarkerCommandAttributes{RecordMarkerCommandAttributes: &commandpb.RecordMarkerCommandAttributes{MarkerName: label}}})
				}
				commands = append(commands, &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{}}})
				if _, err := b.workflow.RespondWorkflowTaskCompleted(local, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Identity: delayed.Identity, Commands: commands}); err != nil {
					return fmt.Errorf("complete delayed task: %w", err)
				}
				closed, err := fullLocalHistory(local, b.workflow, name, first)
				if err != nil || len(closed.GetEvents()) != closeID || !proto.Equal(committed, &historypb.History{Events: closed.Events[:5]}) {
					return fmt.Errorf("unexpected delayed completion %v: %v", closed, err)
				}
				done := closed.Events[5].GetWorkflowTaskCompletedEventAttributes()
				for index, label := range markers {
					mark := closed.Events[6+index].GetMarkerRecordedEventAttributes()
					if mark.GetMarkerName() != label || mark.GetWorkflowTaskCompletedEventId() != 6 {
						return fmt.Errorf("wrong delayed marker %d: %v", index, mark)
					}
				}
				if done.GetScheduledEventId() != 2 || done.GetStartedEventId() != 5 || closed.Events[closeID-1].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 6 {
					return fmt.Errorf("wrong delayed task links %v", closed)
				}
				fmt.Printf("delayed v2 completion run=%s events=%d scheduled=2 started=5 completed=6 markers=%v close=%d\n", first.RunId, closeID, markers, closeID)
				committed = closed
			}
			for i, event := range committed.Events {
				if event.Version != 2 || event.EventId != int64(i+1) {
					return fmt.Errorf("wrong source epoch or event ID %v", event)
				}
			}
		}
		runs, count = runs[1:], 7
		// The v11 failover closes the in-flight task before its v2 completion arrives.
		// The closing batch belongs on a losing branch, never the current history.
	}
	for _, run := range runs {
		if _, err := b.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Reason: "replication takeover"}); err != nil {
			return err
		}
	}
	if err := awaitRestore(ctx, "held reverse task", func(context.Context) error {
		if r.firstID.Load() <= markerStart {
			return fmt.Errorf("missing task")
		}
		return nil
	}); err != nil {
		return err
	}
	if err := switchOwner(b, a, 11); err != nil {
		return err
	}
	cut := os.Getenv("RESET_CUT") == "true"
	baseID := first.RunId
	if losing {
		local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
		_, err = a.workflow.SignalWorkflowExecution(local, &wf.SignalWorkflowExecutionRequest{Namespace: name, WorkflowExecution: first, SignalName: "winner", RequestId: uuid.NewString()})
		if err != nil {
			return err
		}
		prefix, err = fullLocalHistory(local, a.workflow, name, first)
		if err != nil || len(prefix.GetEvents()) != 3 || prefix.Events[2].Version != 11 || prefix.Events[2].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "winner" {
			return fmt.Errorf("bad winner %v: %v", prefix, err)
		}
	}
	if divergent {
		local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
		reset, err := a.workflow.ResetWorkflowExecution(local, &wf.ResetWorkflowExecutionRequest{Namespace: name, WorkflowExecution: first, WorkflowTaskFinishEventId: 4, RequestId: uuid.NewString(), Reason: "divergent reset"})
		if err != nil {
			return fmt.Errorf("winning reset: %w", err)
		}
		winner = &commonpb.WorkflowExecution{WorkflowId: first.WorkflowId, RunId: reset.RunId}
		prefix, err = fullLocalHistory(local, a.workflow, name, winner)
		if err != nil || len(prefix.GetEvents()) != 5 || !proto.Equal(&historypb.History{Events: prefix.Events[:3]}, &historypb.History{Events: committed.Events[:3]}) || prefix.Events[3].GetWorkflowTaskFailedEventAttributes().GetBaseRunId() != first.RunId || prefix.Events[3].Version != 11 || prefix.Events[4].GetWorkflowTaskScheduledEventAttributes() == nil || prefix.Events[4].Version != 11 {
			return fmt.Errorf("wrong winning prefix %v: %v", prefix, err)
		}
		fmt.Printf("divergent base=%s winner=%s version=11 held=%d\n", first.RunId, winner.RunId, r.firstID.Load())
		first = winner
	}
	n, err := cursor(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("v11 release held=%d markerStart=%d persisted=%d wire=%d\n", r.firstID.Load(), markerStart, n, r.cursor.Load())
	if n < 0 || n > r.firstID.Load() || r.cursor.Load() > r.firstID.Load() {
		return fmt.Errorf("unsafe pre-release cursor")
	}
	if cut {
		if err := installResetCut(ctx, a, baseID, winner.RunId); err != nil {
			return err
		}
	}
	if flush {
		if err := checkFlushRow(ctx, a, first.RunId, false); err != nil {
			return fmt.Errorf("signal prefix changed before release: %w", err)
		}
	}
	close(r.release)
	if r.disconnect != nil {
		if cut {
			partial, err = interruptReset(ctx, a, r, baseID, winner.RunId, prefix, committed, cursor)
			if err != nil {
				return err
			}
		} else if err := awaitRestore(ctx, "committed before disconnect", func(ctx context.Context) error {
			if flush {
				// A normal history read can itself trigger the flush. Prove the
				// new schedule and saved fork directly in SQL before reading.
				if err := checkFlushRow(ctx, a, first.RunId, true); err != nil {
					return err
				}
			}
			if err := exact(ctx, first, count); err != nil {
				return err
			}
			n, err := cursor(ctx)
			fmt.Printf("commit proof stream=%d first=%d last=%d withheld=%d persisted=%d wire=%d\n", r.originalStream.Load(), r.firstID.Load(), r.mixedLast.Load(), r.heldAck.Load(), n, r.cursor.Load())
			if err != nil || n < 0 || n > r.firstID.Load() || r.cursor.Load() > r.firstID.Load() || r.heldAck.Load() <= r.firstID.Load() || r.attempt.Load() != 1+resetProbes() || r.resetID.Load() != markerStart {
				return fmt.Errorf("missing commit window: %v", err)
			}
			return nil
		}); err != nil {
			return err
		}
		cold := cut || os.Getenv("STREAM_COMMIT") == "cold"
		if cold && !cut {
			if err := stopRestoreServer(a.peers[0]); err != nil {
				return err
			}
			a.peers[0] = nil
		}
		close(r.disconnect)
		r.blockAck.Store(false)
		if cold {
			binary := os.Getenv("GO_SERVER")
			mode := os.Getenv("RESTORE_RUST_PEERS")
			if (mode == "sender" || mode == "sender-rust") != (os.Getenv("STREAM_COMMIT") == "takeover") {
				binary = os.Getenv("RUST_SERVER")
			}
			restarted, err := a.launch(ctx, binary, "receiver-after-commit", "history")
			if err != nil {
				return err
			}
			a.peers[0] = restarted
			fmt.Printf("receiver restarted pid=%d binary=%s\n", restarted.Process.Pid, binary)
		}
	}
	return awaitRestore(ctx, "both histories and marker checkpoint", func(ctx context.Context) error {
		n, err := cursor(ctx)
		if err != nil {
			return err
		}
		fmt.Printf("held=%d marker=%d persisted=%d wire=%d\n", r.firstID.Load(), r.resetID.Load(), n, r.cursor.Load())
		x, y := exact(ctx, first, count), exact(ctx, marker, 3)
		if x != nil {
			return x
		}
		if y != nil {
			return y
		}
		if r.disconnect != nil && (r.retryStream.Load() <= r.originalStream.Load() || r.markerStream.Load() < r.retryStream.Load()) {
			return fmt.Errorf("missing replacement stream retry or marker")
		}
		if flush {
			if err := checkFlushRow(ctx, a, first.RunId, true); err != nil {
				return err
			}
		}
		if mode == "stream" && (r.attempt.Load() < 2+resetProbes() || r.unsafeAck.Load() || r.mixedLast.Load() <= r.firstID.Load() || r.resetID.Load() <= r.mixedLast.Load()) {
			return fmt.Errorf("missing ordered retry attempts=%d last=%d unsafe=%t", r.attempt.Load(), r.mixedLast.Load(), r.unsafeAck.Load())
		}
		if formerNegative() && (r.unsafeAck.Load() || r.attempt.Load() < 4) {
			return fmt.Errorf("unsafe former start ack after %d attempts", r.attempt.Load())
		}
		if r.resetID.Load() <= r.firstID.Load() || n <= r.resetID.Load() || r.cursor.Load() <= r.resetID.Load() {
			return fmt.Errorf("missing marker acknowledgement")
		}
		if r.disconnect != nil {
			fmt.Printf("commit retry stream=%d marker stream=%d unchanged events=%d signals=2 duplicates=0\n", r.retryStream.Load(), r.markerStream.Load(), len(beforeDisconnect.Events))
		}
		return nil
	})
}
