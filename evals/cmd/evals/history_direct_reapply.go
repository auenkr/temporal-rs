package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func directHistoryReapply(ctx context.Context, active *restoreCluster, name string) error {
	mode := os.Getenv("RESTORE_RUST_PEERS")
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || len(active.peers) != 2 || (mode != "go" && mode != "sender") {
		return fmt.Errorf("requires isolated active History on disposable Actions postgres")
	}
	desc, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil || !desc.GetIsGlobalNamespace() || desc.GetFailoverVersion() != 1 {
		return fmt.Errorf("expected global namespace at version 1: %v", err)
	}
	ns := desc.NamespaceInfo.Id
	start := smokeStartRequest(name)
	start.WorkflowExecutionTimeout = durationpb.New(8 * time.Minute)
	var execution *commonpb.WorkflowExecution
	if err := awaitRestore(ctx, "active workflow ready", func(ctx context.Context) error {
		response, err := active.workflow.StartWorkflowExecution(ctx, start)
		if err == nil {
			execution = &commonpb.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: response.RunId}
		}
		return err
	}); err != nil {
		return err
	}
	run, err := uuid.Parse(execution.RunId)
	if err != nil {
		return err
	}
	db := &workerCluster{restoreCluster: active}
	source := uuid.NewString()
	attrs := &historypb.WorkflowExecutionSignaledEventAttributes{
		SignalName: "remote-signal", Identity: "standby", RequestId: uuid.NewString(),
		Input: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("reapply")}}},
	}
	signal := func(version int64) *historypb.HistoryEvent {
		return &historypb.HistoryEvent{EventId: 6, Version: version, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionSignaledEventAttributes{WorkflowExecutionSignaledEventAttributes: attrs}}
	}
	var original *historypb.HistoryEvent
	check := func(count int64) (int64, int64, error) {
		text, err := db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,s.range_id,e.next_event_id,encode(e.data,'hex'),
			(SELECT count(*) FROM signals_requested_sets WHERE run_id=e.run_id),
			(SELECT coalesce(string_agg(node_id::text,',' ORDER BY node_id),'-')
			 FROM history_node WHERE tree_id=e.run_id AND node_id>=3)
			FROM executions e JOIN shards s USING (shard_id) JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
			WHERE e.run_id=decode('%x','hex')`, run[:]))
		if err != nil {
			return 0, 0, err
		}
		var version, epoch, next, requested int64
		var raw, nodes string
		fields := strings.Split(text, "|")
		if len(fields) != 6 {
			return 0, 0, fmt.Errorf("expected one current execution")
		}
		if _, err := fmt.Sscan(strings.Join(fields, " "), &version, &epoch, &next, &raw, &requested, &nodes); err != nil {
			return 0, 0, err
		}
		if nodes != []string{"-", "3", "3,4"}[count] {
			return 0, 0, fmt.Errorf("unexpected physical signal nodes %s for count %d", nodes, count)
		}
		data, err := hex.DecodeString(raw)
		if err != nil {
			return 0, 0, err
		}
		var info persistencepb.WorkflowExecutionInfo
		if err := proto.Unmarshal(data, &info); err != nil || next != 3+count || info.SignalCount != count || info.WorkflowTaskScheduledEventId != 2 || requested != 0 {
			return 0, 0, fmt.Errorf("want %d signals, SQL next=%d count=%d task=%d requested=%d: %v", count, next, info.SignalCount, info.WorkflowTaskScheduledEventId, requested, err)
		}
		got, err := fullLocalHistory(ctx, active.workflow, name, execution)
		if err != nil || int64(len(got.GetEvents()))+1 != next {
			return 0, 0, fmt.Errorf("unexpected history length %d: %v", len(got.GetEvents()), err)
		}
		for index, event := range got.Events[2:] {
			if index == 0 {
				if original == nil {
					original = proto.Clone(event).(*historypb.HistoryEvent)
				} else if !proto.Equal(original, event) {
					return 0, 0, fmt.Errorf("first signal changed on redelivery")
				}
			}
			if event.EventId != int64(index+3) || event.Version != 1 || !proto.Equal(event.GetWorkflowExecutionSignaledEventAttributes(), attrs) {
				return 0, 0, fmt.Errorf("unexpected reapplied event %v", event)
			}
		}
		fmt.Printf("durable signals=%d next=%d physical=%s\n", count, next, nodes)
		fmt.Printf("run=%s source=%s signals=%d version=%d range=%d requested=%d\n", execution.RunId, source, count, version, epoch, requested)
		return version, epoch, nil
	}
	const address = "127.0.0.1:7234"
	proof := func(stage string) error {
		cmd := exec.CommandContext(ctx, "python3", "scripts/history-baseline.py", "reapply-"+stage, mode, active.config,
			fmt.Sprint(active.frontend.Process.Pid), fmt.Sprint(active.peers[0].Process.Pid), fmt.Sprint(active.peers[1].Process.Pid))
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		return cmd.Run()
	}
	var lastVersion, lastEpoch int64
	successor, label := os.Getenv("GO_SERVER"), "Go"
	switch os.Getenv("REAPPLY_SUCCESSOR") {
	case "", "go":
	case "rust":
		successor, label = os.Getenv("RUST_SERVER"), "Rust"
	default:
		return fmt.Errorf("invalid ReapplyEvents successor")
	}
	initialPID := active.peers[0].Process.Pid
	for phase, binary := range []string{active.peers[0].Path, successor} {
		if phase == 1 {
			if err := stopRestoreServer(active.peers[0]); err != nil {
				return err
			}
			active.peers[0] = nil
			replacement, err := active.launch(ctx, binary, "reapply-takeover", "history")
			if err != nil {
				return err
			}
			active.peers[0] = replacement
			if replacement.Process.Pid == initialPID {
				return fmt.Errorf("History PID unchanged after restart")
			}
			if err := awaitRestore(ctx, label+" reads original history", func(ctx context.Context) error {
				_, err := fullLocalHistory(ctx, active.workflow, name, execution)
				return err
			}); err != nil {
				return err
			}
		}
		for _, process := range []*exec.Cmd{active.frontend, active.peers[0], active.peers[1]} {
			want := os.Getenv("GO_SERVER")
			if process == active.peers[0] && phase == 1 {
				want = successor
			} else if process == active.peers[0] && mode == "sender" {
				want = os.Getenv("RUST_SERVER")
			}
			actual, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", process.Process.Pid))
			if err != nil || actual != want {
				return fmt.Errorf("pid %d executable %s want %s: %v", process.Process.Pid, actual, want, err)
			}
			fmt.Printf("phase=%d pid=%d executable=%s args=%v\n", phase, process.Process.Pid, actual, process.Args)
		}
		if phase == 0 {
			if err := proof("before"); err != nil {
				return err
			}
		}
		conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			return err
		}
		defer conn.Close()
		history := historyservice.NewHistoryServiceClient(conn)
		send := func(id string, code codes.Code, events ...*historypb.HistoryEvent) error {
			data, err := proto.Marshal(&historypb.History{Events: events})
			if err != nil {
				return err
			}
			call, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			var remote peer.Peer
			response, err := history.ReapplyEvents(call, &historyservice.ReapplyEventsRequest{NamespaceId: ns, Request: &adminservice.ReapplyEventsRequest{
				NamespaceId: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: source},
				Events: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: data},
			}}, grpc.Peer(&remote))
			fmt.Printf("ReapplyEvents peer=%v phase=%d events=%d code=%s err=%v\n", remote.Addr, phase, len(events), status.Code(err), err)
			if remote.Addr == nil || remote.Addr.String() != address || status.Code(err) != code || (err == nil && !proto.Equal(response, &historyservice.ReapplyEventsResponse{})) {
				return fmt.Errorf("expected direct %s, got %v", code, err)
			}
			if phase == 0 {
				return json.NewEncoder(os.Stdout).Encode(map[string]string{
					"method": historyservice.HistoryService_ReapplyEvents_FullMethodName, "peer": remote.Addr.String(),
					"code": status.Code(err).String(), "message": status.Convert(err).Message(),
				})
			}
			return nil
		}
		if err := send(uuid.NewString(), codes.NotFound, signal(2)); err != nil {
			return err
		}
		version, epoch, err := check(int64(phase))
		if err != nil || (phase == 1 && (version != lastVersion || epoch <= lastEpoch)) {
			return fmt.Errorf("takeover version=%d range=%d: %v", version, epoch, err)
		}
		if err := send(start.WorkflowId, codes.OK, signal(1)); err != nil {
			return err
		}
		if local, _, err := check(int64(phase)); err != nil || local != version {
			return fmt.Errorf("local event changed state: %v", err)
		}
		for _, batch := range [][]*historypb.HistoryEvent{{signal(2), signal(2)}, {signal(2)}} {
			if err := send(start.WorkflowId, codes.OK, batch...); err != nil {
				return err
			}
			lastVersion, lastEpoch, err = check(int64(phase + 1))
			if err != nil || lastVersion != version+1 || lastEpoch != epoch {
				return fmt.Errorf("expected one committed mutation for phase %d: %v", phase, err)
			}
		}
		if phase == 0 {
			if err := proof("after"); err != nil {
				return err
			}
		}
	}
	return nil
}
