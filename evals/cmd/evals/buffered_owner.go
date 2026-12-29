package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	replication "go.temporal.io/api/replication/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func bufferedOwner(ctx context.Context, a, b *restoreCluster, name string, relay *gapRelay) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("FORMER_PREFIX") != "buffered" || b.reverse == nil || len(a.peers) != 2 {
		return fmt.Errorf("requires isolated former-owner relay")
	}
	d, err := a.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil || d.GetFailoverVersion() != 1 {
		return fmt.Errorf("initial namespace: %v %v", d, err)
	}
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(d.NamespaceInfo.Id, "gap-")
	req.WorkflowExecutionTimeout = durationpb.New(10 * time.Minute)
	req.WorkflowTaskTimeout = durationpb.New(2 * time.Minute)
	res, err := a.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: res.RunId}
	var replay *bufferedReplay
	if relay != nil && relay.buffered != nil {
		replay = relay.buffered
		replay.mu.Lock()
		replay.run = run.RunId
		replay.lag = os.Getenv("BUFFERED_CLEANUP") == "true" && os.Getenv("BUFFERED_SENDER_KILL") == "true"
		replay.mu.Unlock()
	}
	id := uuid.MustParse(run.RunId)
	key := fmt.Sprintf("decode('%x','hex')", id[:])
	poll, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	task, err := a.workflow.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
	if err != nil || !proto.Equal(run, task.GetWorkflowExecution()) || task.GetStartedEventId() != 3 {
		return fmt.Errorf("unexpected started task %v: %v", task.GetWorkflowExecution(), err)
	}
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	prefix, err := fullLocalHistory(local, a.workflow, name, run)
	if err != nil || len(prefix.GetEvents()) != 3 || prefix.Events[2].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 2 {
		return fmt.Errorf("unexpected shared prefix %v: %v", prefix, err)
	}
	if err := awaitRestore(ctx, "shared task started", func(ctx context.Context) error {
		replica, err := fullLocalHistory(metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false"), b.workflow, name, run)
		if err != nil || !proto.Equal(replica, prefix) {
			return fmt.Errorf("missing prefix: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	var inputs []*history.WorkflowExecutionSignaledEventAttributes
	for _, label := range []string{"buffer-one", "buffer-two"} {
		s := &wf.SignalWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, SignalName: label, RequestId: uuid.NewString(), Identity: req.Identity,
			Input: &common.Payloads{Payloads: []*common.Payload{{Data: []byte(label)}}}}
		if _, err := a.workflow.SignalWorkflowExecution(local, s); err != nil {
			return err
		}
		inputs = append(inputs, &history.WorkflowExecutionSignaledEventAttributes{SignalName: label, RequestId: s.RequestId, Identity: s.Identity, Input: s.Input})
	}
	db := &workerCluster{restoreCluster: a}
	rows, err := db.sql(ctx, "SELECT encode(data,'hex') FROM buffered_events WHERE run_id="+key+" ORDER BY id")
	if err != nil {
		return err
	}
	buffer, err := bufferedBatches(rows)
	if err != nil || len(buffer) != 2 || !proto.Equal(buffer[0].GetWorkflowExecutionSignaledEventAttributes(), inputs[0]) || !proto.Equal(buffer[1].GetWorkflowExecutionSignaledEventAttributes(), inputs[1]) {
		return fmt.Errorf("wrong persisted buffer %v: %v", buffer, err)
	}
	fmt.Printf("buffered run=%s scheduled=2 started=3 persisted signals=2\n", run.RunId)
	b.reverse.gate.Store(true)
	_, err = a.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, ReplicationConfig: &replication.NamespaceReplicationConfig{ActiveClusterName: b.name}})
	if err != nil {
		return err
	}
	if err := checkFailoverRouting(ctx, name, a, b, 2, nil); err != nil {
		return err
	}
	if err := awaitRestore(ctx, "new owner failure held", func(ctx context.Context) error {
		_, err := b.workflow.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: name, Execution: run})
		if err != nil || b.reverse.firstID.Load() == 0 || b.reverse.cursor.Load() > b.reverse.firstID.Load() {
			return fmt.Errorf("missing held failover: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	close(b.reverse.release)
	var saved *history.History
	check := func(ctx context.Context) error {
		for _, cell := range []*restoreCluster{a, b} {
			db := &workerCluster{restoreCluster: cell}
			row, err := db.sql(ctx, "SELECT encode(e.data,'hex') FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id) WHERE e.run_id="+key+" AND e.next_event_id=8 AND NOT EXISTS (SELECT 1 FROM buffered_events WHERE run_id="+key+")")
			if err != nil || row == "" {
				return fmt.Errorf("%s waiting for seven events and cleared buffer: %v", cell.name, err)
			}
			data, err := hex.DecodeString(row)
			var info pb.WorkflowExecutionInfo
			if err != nil || proto.Unmarshal(data, &info) != nil || info.WorkflowTaskScheduledEventId != 5 || info.WorkflowTaskStartedEventId != 0 || info.SignalCount != 2 {
				return fmt.Errorf("%s incorrect SQL task=%d count=%d", cell.name, info.WorkflowTaskScheduledEventId, info.SignalCount)
			}
			vh := info.VersionHistories
			if len(vh.GetHistories()) != 2 || vh.CurrentVersionHistoryIndex < 0 || vh.CurrentVersionHistoryIndex > 1 {
				return fmt.Errorf("%s missing fork %v", cell.name, vh)
			}
			win := vh.Histories[vh.CurrentVersionHistoryIndex].Items
			lose := vh.Histories[1-vh.CurrentVersionHistoryIndex]
			if len(win) != 2 || win[0].EventId != 3 || win[0].Version != 1 || win[1].EventId != 7 || win[1].Version != 2 || len(lose.Items) != 1 || lose.Items[0].EventId != 7 || lose.Items[0].Version != 1 {
				return fmt.Errorf("unexpected branches %v", vh)
			}
			var branch pb.HistoryBranch
			if err := proto.Unmarshal(lose.BranchToken, &branch); err != nil {
				return err
			}
			bid := uuid.MustParse(branch.BranchId)
			raw, err := db.sql(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM history_node WHERE tree_id=%s AND branch_id=decode('%x','hex') AND node_id>=4 ORDER BY node_id,txn_id", key, bid[:]))
			if err != nil {
				return err
			}
			old, err := bufferedBatches(raw)
			if err != nil || !bufferedSuffix(old, inputs, 1) {
				return fmt.Errorf("%s wrong original branch %v: %v", cell.name, old, err)
			}
			current, err := fullLocalHistory(metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false"), cell.workflow, name, run)
			if err != nil || len(current.GetEvents()) != 7 || !proto.Equal(prefix, &history.History{Events: current.Events[:3]}) || !bufferedSuffix(current.Events[3:], inputs, 2) || (saved != nil && !proto.Equal(saved, current)) {
				return fmt.Errorf("%s wrong winner %v: %v", cell.name, current, err)
			}
			saved = current
		}
		if b.reverse.cursor.Load() <= b.reverse.firstID.Load() {
			return fmt.Errorf("waiting for reverse cursor")
		}
		fmt.Printf("buffered both owners retained=7@1 winner=3@1,7@2 signals=2 duplicates=0 held=%d cursor=%d\n", b.reverse.firstID.Load(), b.reverse.cursor.Load())
		return nil
	}
	if err := awaitRestore(ctx, "buffered convergence", check); err != nil {
		return err
	}
	restart := a
	mode := os.Getenv("RESTORE_RUST_PEERS")
	senderRestart := os.Getenv("BUFFERED_SENDER_RESTART") == "true"
	abrupt := os.Getenv("BUFFERED_SENDER_KILL") == "true"
	if abrupt && (!senderRestart || os.Getenv("SQL_PLUGIN") != "postgres12") {
		return fmt.Errorf("abrupt sender requires isolated PostgreSQL sender restart")
	}
	if senderRestart && (replay == nil || (mode != "receiver" && mode != "sender-rust")) {
		return fmt.Errorf("sender restart requires duplicate relay and promoted Rust History")
	}
	var receiverPID int
	var snapshot string
	if replay != nil {
		source, target := os.Getenv("GO_SERVER"), os.Getenv("GO_SERVER")
		switch mode {
		case "go":
		case "receiver":
			target = os.Getenv("RUST_SERVER")
		case "sender":
			source = os.Getenv("RUST_SERVER")
		case "sender-rust":
			source, target = os.Getenv("RUST_SERVER"), os.Getenv("RUST_SERVER")
		default:
			return fmt.Errorf("unsupported duplicate pair %q", mode)
		}
		if len(b.peers) != 2 || a.peers[0].Path != source || b.peers[0].Path != target {
			return fmt.Errorf("unexpected History binaries for %s", mode)
		}
		fmt.Printf("buffered pair sender=%s pid=%d receiver=%s pid=%d\n", source, a.peers[0].Process.Pid, target, b.peers[0].Process.Pid)
		if err := awaitRestore(ctx, "buffered ACK withheld", func(ctx context.Context) error {
			return replay.checkpoint(ctx, a, false)
		}); err != nil {
			return err
		}
		snapshot, err = bufferedSnapshot(ctx, a, b, key)
		if err != nil {
			return err
		}
	}
	if senderRestart {
		receiverPID = b.peers[0].Process.Pid
		if err := replay.senderState(ctx, a, false); err != nil {
			return err
		}
		if abrupt && os.Getenv("BUFFERED_CLEANUP") == "true" {
			// Span the one-minute cleanup interval including its 15% jitter.
			start := time.Now()
			for time.Since(start) < 72*time.Second {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(3 * time.Second):
				}
				if err := replay.checkpoint(ctx, a, false); err != nil {
					return err
				}
				if err := replay.senderState(ctx, a, false); err != nil {
					return err
				}
			}
			fmt.Printf("buffered lagging reader retained task for %s\n", time.Since(start))
		}
	} else if replay != nil || mode == "receiver" || mode == "sender-rust" {
		restart = b
	}
	if len(restart.peers) != 2 {
		return fmt.Errorf("missing isolated History for %s", restart.name)
	}
	oldPID := restart.peers[0].Process.Pid
	// Preserve the selected History implementation across the restart.
	binary := restart.peers[0].Path
	if abrupt {
		cmd := restart.peers[0]
		if restart != a || cmd.Process.Pid == receiverPID || os.Getenv("GITHUB_ACTIONS") != "true" {
			return fmt.Errorf("expected isolated sender process")
		}
		if err := cmd.Process.Kill(); err != nil {
			return err
		}
		_ = cmd.Wait()
		restart.peers[0] = nil
		if cmd.ProcessState == nil || cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			return fmt.Errorf("unexpected sender exit %v", cmd.ProcessState)
		}
		fmt.Printf("buffered sender SIGKILL pid=%d receiver=%d\n", oldPID, receiverPID)
	} else if err := stopRestoreServer(restart.peers[0]); err != nil {
		return err
	}
	restart.peers[0] = nil
	if replay != nil {
		if err := replay.checkpoint(ctx, a, false); err != nil {
			return err
		}
		if senderRestart {
			if err := replay.senderState(ctx, a, false); err != nil {
				return err
			}
		}
		replay.mu.Lock()
		replay.restarting = true
		replay.mu.Unlock()
	}
	launch := time.Now()
	restart.peers[0], err = restart.launch(ctx, binary, "buffered-cold", "history")
	if err != nil {
		return err
	}
	fmt.Printf("buffered restart cell=%s binary=%s old=%d new=%d\n", restart.name, binary, oldPID, restart.peers[0].Process.Pid)
	var durable time.Time
	if replay != nil {
		if restart.peers[0].Process.Pid == oldPID || restart.peers[0].Path != binary {
			return fmt.Errorf("History process was not replaced with the expected binary")
		}
		if err := awaitRestore(ctx, "buffered retry durably acknowledged", func(ctx context.Context) error {
			return replay.checkpoint(ctx, a, true)
		}); err != nil {
			return err
		}
		durable = time.Now()
		after, err := bufferedSnapshot(ctx, a, b, key)
		if err != nil || snapshot != after {
			return fmt.Errorf("stored buffered history changed after retry: %v", err)
		}
		fmt.Println("buffered duplicate verified both history trees unchanged")
		if senderRestart {
			if err := replay.senderState(ctx, a, true); err != nil {
				return err
			}
			if b.peers[0].Process.Pid != receiverPID || b.peers[0].Path != os.Getenv("RUST_SERVER") {
				return fmt.Errorf("promoted Rust History changed during sender restart")
			}
			fmt.Printf("buffered sender restart verified fixed receiver pid=%d\n", receiverPID)
		}
	}
	if err := awaitRestore(ctx, "buffered cold restart verified", check); err != nil {
		return err
	}
	if abrupt {
		if err := replay.observeCleanup(ctx, a, launch, durable); err != nil {
			return err
		}
		if err := replay.checkpoint(ctx, a, true); err != nil {
			return err
		}
		after, err := bufferedSnapshot(ctx, a, b, key)
		if err != nil || after != snapshot {
			return fmt.Errorf("history changed during cleanup observation: %v", err)
		}
		return awaitRestore(ctx, "buffered post-observation histories verified", check)
	}
	return nil
}

func bufferedBatches(rows string) ([]*history.HistoryEvent, error) {
	var events []*history.HistoryEvent
	for _, row := range strings.Fields(rows) {
		data, err := hex.DecodeString(row)
		var batch history.History
		if err != nil || proto.Unmarshal(data, &batch) != nil {
			return nil, fmt.Errorf("bad stored history batch")
		}
		events = append(events, batch.Events...)
	}
	return events, nil
}

func bufferedSuffix(events []*history.HistoryEvent, inputs []*history.WorkflowExecutionSignaledEventAttributes, version int64) bool {
	if len(events) != 4 {
		return false
	}
	for i, event := range events {
		if event.EventId != int64(i+4) || event.Version != version {
			return false
		}
	}
	failure := events[0].GetWorkflowTaskFailedEventAttributes()
	schedule, first := 3, 1
	if version == 2 {
		schedule, first = 1, 2
	}
	return failure.GetCause() == enums.WORKFLOW_TASK_FAILED_CAUSE_FAILOVER_CLOSE_COMMAND && failure.GetStartedEventId() == 3 && failure.GetScheduledEventId() == 2 &&
		events[schedule].GetWorkflowTaskScheduledEventAttributes() != nil && proto.Equal(events[first].GetWorkflowExecutionSignaledEventAttributes(), inputs[0]) && proto.Equal(events[first+1].GetWorkflowExecutionSignaledEventAttributes(), inputs[1])
}
