package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"time"

	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Pinned Go starts Frontend alone and looks back 20s for ringpop seeds
// across all roles. Its own address is reused, but History and Matching
// cannot answer until Frontend reports ready.
func awaitStandbySeedExpiry(ctx context.Context, standby *restoreCluster) error {
	db := &workerCluster{restoreCluster: standby}
	started := time.Now()
	err := awaitRestoreFor(ctx, 30*time.Second, "standby bootstrap peers expired", func(call context.Context) error {
		remaining, err := db.sql(call, `SELECT count(*) FROM cluster_membership
WHERE last_heartbeat > (clock_timestamp() AT TIME ZONE 'UTC') - interval '20 seconds'
  AND NOT (rpc_address = '127.0.0.1' AND rpc_port = 7933)`)
		if err != nil {
			return err
		}
		if remaining != "0" {
			return fmt.Errorf("%s standby peers still eligible for bootstrap", remaining)
		}
		return nil
	})
	if err != nil {
		return err
	}
	fmt.Printf("standby restart waited %s for ringpop seeds\n", time.Since(started))
	return nil
}

func nativeStream(ctx context.Context, active, standby *restoreCluster, name string) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_PLUGIN") != "postgres12" || standby.relayAddress != "" || active.address != "127.0.0.1:7233" {
		return fmt.Errorf("native stream requires isolated unproxied Actions clusters")
	}
	desc, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	defaults := os.Getenv("NATIVE_STANDBY") == "true"
	swapSender := os.Getenv("TIERED_SENDER_SWAP") == "true"
	coldSender := swapSender || os.Getenv("TIERED_SENDER_RESTART") == "true"
	limit := 90 * time.Second
	if defaults {
		limit = 7 * time.Minute
	}
	if err := awaitRestoreFor(ctx, limit, "native standby acknowledged initial watermark", func(ctx context.Context) error {
		_, next, err := pollCheckpoint(ctx)
		if err != nil || next <= 0 {
			return fmt.Errorf("initial checkpoint=%d: %v", next, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if os.Getenv("TIERED_CLOSED_STATE") == "true" {
		return tieredClosedState(ctx, active, standby, name, desc.NamespaceInfo.Id)
	}
	if err := standby.close(); err != nil {
		return err
	}
	*standby = restoreCluster{name: "standby"}
	epoch, next, err := pollCheckpoint(ctx)
	if err != nil {
		return err
	}
	req := smokeStartRequest(name)
	if defaults || coldSender {
		req.WorkflowExecutionTimeout = durationpb.New(20 * time.Minute)
	}
	req.WorkflowId = shardOnePrefixed(desc.NamespaceInfo.Id, "native-")
	started, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	const address = "127.0.0.1:7234"
	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithDisableRetry(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	source := history.NewHistoryServiceClient(conn)
	var bounds []int64
	capture := !defaults && os.Getenv("STREAM_PROOF") == "true"
	if capture {
		if err := streamProof(ctx, "before", active, nil, nil); err != nil {
			return err
		}
	}
	tiered := os.Getenv("TIERED_ACK") == "true"
	pauseLow := tiered && os.Getenv("TIERED_PAUSE_LOW") == "true"
	var split [3]int64
	var signal *replication.ReplicationTask
	var priorAck *history.StreamWorkflowReplicationMessagesRequest
	repeatAck := false
	read := func() (*replication.ReplicationTask, error) {
		call, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		call = metadata.AppendToOutgoingContext(call, "temporal-client-cluster-id", "2", "temporal-client-shard-id", "1", "temporal-server-cluster-id", "1", "temporal-server-shard-id", "1")
		stream, err := source.StreamWorkflowReplicationMessages(call)
		if err != nil {
			return nil, err
		}
		var held *replication.ReplicationTask
		var followup *replication.ReplicationTask
		var low int64
		for {
			frame, err := stream.Recv()
			if err != nil {
				return nil, err
			}
			remote, ok := peer.FromContext(stream.Context())
			if !ok || remote.Addr == nil || remote.Addr.String() != address {
				return nil, fmt.Errorf("unexpected direct stream peer %v", remote)
			}
			batch := frame.GetMessages()
			if tiered {
				switch batch.GetPriority() {
				case enums.TASK_PRIORITY_LOW:
					if len(batch.ReplicationTasks) != 0 {
						return nil, fmt.Errorf("unexpected LOW payload")
					}
					low = batch.ExclusiveHighWatermark
				case enums.TASK_PRIORITY_HIGH:
				default:
					return nil, fmt.Errorf("missing priority on tiered frame")
				}
			}
			for _, task := range batch.GetReplicationTasks() {
				attrs := task.GetHistoryTaskAttributes()
				if attrs.GetWorkflowId() != run.WorkflowId || attrs.GetRunId() != run.RunId || attrs.GetNamespaceId() != desc.NamespaceInfo.Id || task.SourceTaskId < next || task.SourceTaskId >= frame.GetMessages().ExclusiveHighWatermark {
					return nil, fmt.Errorf("unexpected direct task %d at checkpoint %d", task.SourceTaskId, next)
				}
				bounds = append(bounds, frame.GetMessages().ExclusiveHighWatermark)
				if !tiered {
					return task, nil
				}
				if task.Priority != enums.TASK_PRIORITY_HIGH {
					return nil, fmt.Errorf("unexpected task priority %v", task.Priority)
				}
				if coldSender {
					raw := task.RawTaskInfo
					if raw == nil || raw.TaskId != task.SourceTaskId || raw.TaskType != enums.TASK_TYPE_REPLICATION_HISTORY ||
						raw.NamespaceId != attrs.NamespaceId || raw.WorkflowId != attrs.WorkflowId || raw.RunId != attrs.RunId ||
						!proto.Equal(raw.VisibilityTime, task.VisibilityTime) {
						return nil, fmt.Errorf("missing or inconsistent raw HistoryV2 task %d", task.SourceTaskId)
					}
				}
				if held == nil {
					held = task
				} else if pauseLow && followup == nil && task.SourceTaskId > held.SourceTaskId {
					followup = task
				} else {
					return nil, fmt.Errorf("unexpected duplicate or wrong priority task")
				}
			}
			if held != nil && low > held.SourceTaskId {
				if split == [3]int64{} {
					split = [3]int64{held.SourceTaskId, held.SourceTaskId, low}
					command := enums.REPLICATION_FLOW_CONTROL_COMMAND_RESUME
					if pauseLow {
						command = enums.REPLICATION_FLOW_CONTROL_COMMAND_PAUSE
					}
					if err := sendTieredAck(call, stream, tieredAck(split, command)); err != nil {
						return nil, err
					}
					if pauseLow {
						if _, err := active.workflow.SignalWorkflowExecution(call, &wf.SignalWorkflowExecutionRequest{
							Namespace: name, WorkflowExecution: run, SignalName: "paused-low", RequestId: run.RunId,
						}); err != nil {
							return nil, err
						}
						continue
					}
				} else if pauseLow && (followup == nil || low <= followup.SourceTaskId) {
					continue
				} else if pauseLow && signal == nil {
					signal = followup
					if signal.SourceTaskId < split[2] {
						return nil, fmt.Errorf("signal predates paused LOW checkpoint %v", split)
					}
					fmt.Printf("paused LOW advanced from %d to %d past HIGH signal %d\n", split[2], low, signal.SourceTaskId)
					split[2] = low
					priorAck = tieredAck(split, enums.REPLICATION_FLOW_CONTROL_COMMAND_RESUME)
					if err := sendTieredAck(call, stream, priorAck); err != nil {
						return nil, err
					}
				} else if pauseLow && !proto.Equal(signal, followup) {
					return nil, fmt.Errorf("signal task changed after shard reacquisition")
				} else if repeatAck && low <= split[2] {
					continue
				} else if err := checkTieredAck(call, split); err != nil {
					return nil, err
				}
				if repeatAck {
					for attempt := 1; attempt <= 2; attempt++ {
						if err := stream.Send(priorAck); err != nil {
							return nil, fmt.Errorf("handover ACK repeat %d: %w", attempt, err)
						}
					}
					before := split
					split[2] = low
					if err := sendTieredAck(call, stream, tieredAck(split, enums.REPLICATION_FLOW_CONTROL_COMMAND_RESUME)); err != nil {
						return nil, fmt.Errorf("LOW barrier after duplicate ACKs: %w", err)
					}
					fmt.Printf("tiered duplicate ACKs after handover prior=%v barrier=%v\n", before, split)
				}
				return held, nil
			}
		}
	}
	first, err := read()
	if err != nil {
		return fmt.Errorf("direct stream: %w", err)
	}
	if tiered {
		next = split[0]
	}
	if coldSender {
		if !pauseLow || signal == nil || len(active.peers) != 2 || os.Getenv("NATIVE_SOURCE_SWAP") == "" {
			return fmt.Errorf("tiered replacement requires isolated active History and split signal checkpoint")
		}
		if _, err := source.CloseShard(ctx, &history.CloseShardRequest{ShardId: 1}); err != nil {
			return err
		}
		warm, err := read()
		if err != nil || !proto.Equal(first, warm) {
			return fmt.Errorf("warm replay changed before cold restart: %v", err)
		}
		warmEpoch, cursor, err := pollCheckpoint(ctx)
		if err != nil || warmEpoch <= epoch || cursor != next {
			return fmt.Errorf("warm epoch %d->%d checkpoint %d->%d: %v", epoch, warmEpoch, next, cursor, err)
		}
		epoch = warmEpoch
		from, to := "go", "rust"
		if os.Getenv("RESTORE_RUST_PEERS") == "sender" {
			from, to = "rust", "go"
		}
		if !swapSender {
			to = from
		}
		if err := replaceDeliveryPeer(ctx, active, from, to, "tiered-replacement", 0, "history", "7234"); err != nil {
			return err
		}
		conn.ResetConnectBackoff()
		if err := awaitRestore(ctx, "replacement owns active workflow", func(call context.Context) error {
			_, err := fullLocalHistory(call, active.workflow, name, run)
			return err
		}); err != nil {
			return err
		}
	} else if _, err := source.CloseShard(ctx, &history.CloseShardRequest{ShardId: 1}); err != nil {
		return err
	}
	repeatAck = swapSender && os.Getenv("TIERED_DUPLICATE_ACK") == "true"
	replay, err := read()
	if err != nil {
		return fmt.Errorf("replay task %d: %w", first.SourceTaskId, err)
	}
	if coldSender {
		items := first.GetHistoryTaskAttributes().VersionHistoryItems
		if len(items) != 1 || items[0].EventId != 2 || first.RawTaskInfo.FirstEventId != 1 || first.RawTaskInfo.NextEventId != 3 ||
			signal.RawTaskInfo.FirstEventId != 3 || signal.RawTaskInfo.NextEventId != 4 {
			return fmt.Errorf("unexpected original version history %v", items)
		}
		first = proto.Clone(first).(*replication.ReplicationTask)
		first.GetHistoryTaskAttributes().VersionHistoryItems[0].EventId = 3
	}
	if !proto.Equal(first, replay) {
		return fmt.Errorf("unacknowledged task changed: want %v got %v", first, replay)
	}
	if coldSender {
		fmt.Printf("tiered warm tip=2 cold tip=3 unchanged raw range=[%d,%d) signal=%d\n", replay.RawTaskInfo.FirstEventId, replay.RawTaskInfo.NextEventId, signal.SourceTaskId)
	}
	current, cursor, err := pollCheckpoint(ctx)
	if err != nil || current <= epoch || cursor != next {
		return fmt.Errorf("epoch %d->%d checkpoint %d->%d: %v", epoch, current, next, cursor, err)
	}
	fmt.Printf("direct History replay peer=%s task=%d epoch=%d->%d unchanged_next=%d\n", address, first.SourceTaskId, epoch, current, next)
	if defaults {
		if err := awaitStandbySeedExpiry(ctx, standby); err != nil {
			return err
		}
	}
	if err := standby.start(ctx, 1000); err != nil {
		return err
	}
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	want, err := fullLocalHistory(local, active.workflow, name, run)
	if err != nil {
		return err
	}
	start := time.Now()
	var durable, ackEpoch int64
	var delivered proto.Message
	expectedEvents := 2
	lastTask := first.SourceTaskId
	if pauseLow {
		expectedEvents++
		lastTask = signal.SourceTaskId
	}
	if err := awaitRestoreFor(local, limit, "native reconnect delivered history and persisted acknowledgement", func(ctx context.Context) error {
		got, err := fullLocalHistory(ctx, standby.workflow, name, run)
		if err != nil || len(want.Events) != expectedEvents || !proto.Equal(want, got) {
			return fmt.Errorf("standby history differs: %v", err)
		}
		owner, ack, err := pollCheckpoint(ctx)
		if err != nil || ack <= lastTask {
			return fmt.Errorf("native checkpoint %d behind task %d: %v", ack, lastTask, err)
		}
		if pauseLow {
			epoch, scopes, err := replicationReaderScopes(ctx)
			if err != nil {
				return err
			}
			ids, err := tieredPositions(scopes)
			if err != nil || epoch != current || ids[0] <= lastTask || ids[2] < split[2] {
				return fmt.Errorf("final tiered epoch=%d positions=%v after split=%v signal=%d: %v", epoch, ids, split, lastTask, err)
			}
			fmt.Printf("tiered delivered epoch=%d positions=%v signal=%d\n", epoch, ids, lastTask)
		}
		durable = ack
		ackEpoch, delivered = owner, got
		fmt.Printf("native ack epoch=%d next=%d task=%d events=%d elapsed=%s\n", owner, ack, first.SourceTaskId, len(got.Events), time.Since(start))
		return nil
	}); err != nil {
		return err
	}
	var trace map[string]any
	if capture {
		trace = map[string]any{
			"method": history.HistoryService_StreamWorkflowReplicationMessages_FullMethodName,
			"peer":   address,
		}
		trace["reader"] = 2<<32 | 1
		trace["namespace"], trace["workflow"], trace["run"] = desc.NamespaceInfo.Id, run.WorkflowId, run.RunId
		trace["task"], trace["bounds"], trace["events"] = first.SourceTaskId, bounds, len(want.Events)
		trace["epochs"] = []int64{epoch, current, ackEpoch}
		trace["checkpoints"] = []int64{next, cursor, durable}
		for key, message := range map[string]proto.Message{"first": first, "replay": replay, "source": want, "delivered": delivered} {
			data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(message)
			if err != nil {
				return err
			}
			trace[key] = fmt.Sprintf("%x", sha256.Sum256(data))
		}
		if err := streamProof(ctx, "after", active, standby, trace); err != nil {
			return err
		}
	} else if !defaults {
		return nil
	}
	if err := standby.close(); err != nil {
		return err
	}
	*standby = restoreCluster{name: "standby"}
	if _, err := source.CloseShard(ctx, &history.CloseShardRequest{ShardId: 1}); err != nil {
		return err
	}
	successor := os.Getenv("RESTORE_RUST_PEERS")
	rustTakeover := capture && os.Getenv("NATIVE_RUST_TAKEOVER") == "true"
	goTakeover := capture && os.Getenv("NATIVE_GO_TAKEOVER") == "true"
	if rustTakeover {
		successor = "receiver"
	} else if goTakeover {
		successor = "go"
	}
	if defaults {
		if err := awaitStandbySeedExpiry(ctx, standby); err != nil {
			return err
		}
	}
	if err := standby.startWithPeers(ctx, 1000, successor); err != nil {
		return err
	}
	cold := map[string]any{}
	var restored, terminated proto.Message
	var restartEpoch, restartNext int64
	if err := awaitRestore(local, "post-ack restart retained history and source checkpoint", func(ctx context.Context) error {
		got, err := fullLocalHistory(ctx, standby.workflow, name, run)
		if err != nil || !proto.Equal(want, got) {
			return fmt.Errorf("post-ack standby history differs: %v", err)
		}
		owner, ack, err := pollCheckpoint(ctx)
		if err != nil || owner <= current || (capture && owner <= ackEpoch) || ack < durable {
			return fmt.Errorf("post-ack epoch=%d next=%d expected at least %d: %v", owner, ack, durable, err)
		}
		fmt.Printf("post-ack epoch=%d next=%d prior=%d\n", owner, ack, durable)
		restored = got
		restartEpoch, restartNext = owner, ack
		cold["epoch"], cold["checkpoint"], cold["events"] = owner, ack, len(got.Events)
		return nil
	}); err != nil {
		return err
	}
	if _, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Reason: "after durable native acknowledgement"}); err != nil {
		return err
	}
	closed, err := fullLocalHistory(local, active.workflow, name, run)
	if err != nil {
		return err
	}
	if err := awaitRestore(local, "native post-ack termination replicated exactly once", func(ctx context.Context) error {
		got, err := fullLocalHistory(ctx, standby.workflow, name, run)
		if err != nil || len(closed.Events) != 3 || !proto.Equal(closed, got) {
			return fmt.Errorf("post-ack termination differs: %v", err)
		}
		if rustTakeover || goTakeover {
			owner, ack, err := pollCheckpoint(ctx)
			if err != nil || owner < restartEpoch || ack <= restartNext {
				return fmt.Errorf("termination checkpoint epoch=%d next=%d prior=%d: %v", owner, ack, restartNext, err)
			}
			trace["closed_epoch"], trace["closed_next"] = owner, ack
		}
		terminated = got
		cold["closedEvents"] = len(got.Events)
		return nil
	}); err != nil || defaults {
		return err
	}
	mode := os.Getenv("RESTORE_RUST_PEERS")
	if mode == "receiver" || mode == "history" {
		return streamProof(ctx, "cold", active, standby, cold)
	}
	trace["restart_epoch"], trace["restart_next"] = restartEpoch, restartNext
	trace["closed_events"] = len(closed.Events)
	for key, message := range map[string]proto.Message{"restored": restored, "closed": closed, "terminated": terminated} {
		data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(message)
		if err != nil {
			return err
		}
		trace[key] = fmt.Sprintf("%x", sha256.Sum256(data))
	}
	return streamProof(ctx, "restart", active, standby, trace)
}

func streamProof(ctx context.Context, phase string, active, standby *restoreCluster, trace map[string]any) error {
	args := []string{"scripts/native-stream.py", phase, fmt.Sprint(active.peers[0].Process.Pid)}
	if standby != nil {
		args = append(args, fmt.Sprint(standby.peers[0].Process.Pid))
	}
	data, err := json.Marshal(trace)
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "python3", args...)
	cmd.Stdin, cmd.Stderr = bytes.NewReader(data), os.Stderr
	return cmd.Run()
}
