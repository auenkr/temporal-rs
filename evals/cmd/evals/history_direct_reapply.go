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
	check := func(count int64) (int64, int64, error) {
		text, err := db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,s.range_id,e.next_event_id,encode(e.data,'hex'),
			(SELECT count(*) FROM signals_requested_sets WHERE run_id=e.run_id)
			FROM executions e JOIN shards s USING (shard_id) JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
			WHERE e.run_id=decode('%x','hex')`, run[:]))
		if err != nil {
			return 0, 0, err
		}
		var version, epoch, next, requested int64
		var raw string
		fields := strings.Split(text, "|")
		if len(fields) != 5 {
			return 0, 0, fmt.Errorf("expected one current execution")
		}
		if _, err := fmt.Sscan(strings.Join(fields, " "), &version, &epoch, &next, &raw, &requested); err != nil {
			return 0, 0, err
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
			if event.EventId != int64(index+3) || event.Version != 1 || !proto.Equal(event.GetWorkflowExecutionSignaledEventAttributes(), attrs) {
				return 0, 0, fmt.Errorf("unexpected reapplied event %v", event)
			}
		}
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
	var relay *childRelay
	if os.Getenv("REAPPLY_CHILD_NETWORK") == "true" {
		var stop func()
		relay, stop, err = startChildRelay()
		if err != nil {
			return err
		}
		defer stop()
	}
	var lastVersion, lastEpoch int64
	var verifyNexus func(context.Context) error
	for phase, binary := range []string{active.peers[0].Path, os.Getenv("GO_SERVER")} {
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
			if err := awaitRestore(ctx, "Go reads original history", func(ctx context.Context) error {
				_, err := fullLocalHistory(ctx, active.workflow, name, execution)
				return err
			}); err != nil {
				return err
			}
		}
		for _, process := range []*exec.Cmd{active.frontend, active.peers[0], active.peers[1]} {
			want := os.Getenv("GO_SERVER")
			if process == active.peers[0] && mode == "sender" && phase == 0 {
				want = os.Getenv("RUST_SERVER")
			}
			actual, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", process.Process.Pid))
			if err != nil || actual != want {
				return fmt.Errorf("pid %d executable %s want %s: %v", process.Process.Pid, actual, want, err)
			}
			fmt.Printf("phase=%d pid=%d executable=%s args=%v\n", phase, process.Process.Pid, actual, process.Args)
		}
		if os.Getenv("REAPPLY_NEXUS_REJECTIONS") == "true" {
			if phase == 0 {
				verifyNexus, err = nexusCommandRejections(ctx, active.workflow, name)
				if err != nil {
					return err
				}
			} else if err := verifyNexus(ctx); err != nil {
				return err
			}
		}
		if phase == 0 {
			if err := proof("before"); err != nil {
				return err
			}
		}
		send := func(id string, code codes.Code, events ...*historypb.HistoryEvent) error {
			conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
			if err != nil {
				return err
			}
			defer conn.Close()
			history := historyservice.NewHistoryServiceClient(conn)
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
		if os.Getenv("REAPPLY_UPDATE_CALLBACKS") == "true" {
			if err := reapplyUpdateCallbacks(ctx, active, db, name, send, phase == 0 && mode == "sender"); err != nil {
				return fmt.Errorf("phase %d update callbacks: %w", phase, err)
			}
		}
		if os.Getenv("REAPPLY_REMOTE_CLOCK") == "true" {
			if err := reapplyRemoteClock(ctx, active, db, name, send, phase == 0 && mode == "sender"); err != nil {
				return fmt.Errorf("phase %d clock: %w", phase, err)
			}
		}
		if os.Getenv("REAPPLY_CHILD_NETWORK") == "true" {
			for _, deleted := range []bool{false, true} {
				if err := resetChildRedirect(ctx, active, db, name, ns, "", deleted, relay); err != nil {
					return fmt.Errorf("network phase=%d deleted=%t: %w", phase, deleted, err)
				}
			}
		}
		if os.Getenv("REAPPLY_CHILD_REDIRECT") == "true" {
			if err := resetChildRedirect(ctx, active, db, name, ns, "", os.Getenv("REAPPLY_CHILD_RETENTION") == "true", nil); err != nil {
				return fmt.Errorf("phase %d child redirect: %w", phase, err)
			}
		}
		if os.Getenv("REAPPLY_REMOTE_OPTIONS") == "true" {
			if err := reapplyRemoteOptions(ctx, active, db, name, send, phase == 0 && mode == "sender"); err != nil {
				return fmt.Errorf("phase %d options: %w", phase, err)
			}
		}
		if os.Getenv("REAPPLY_REMOTE_UPDATES") == "true" {
			if err := reapplyRemoteUpdates(ctx, active, db, name, send, nil); err != nil {
				return fmt.Errorf("phase %d updates: %w", phase, err)
			}
		}
		if os.Getenv("REAPPLY_REMOTE_CLOSE") == "true" {
			if err := reapplyRemoteClose(ctx, active, db, name, send); err != nil {
				return fmt.Errorf("phase %d: %w", phase, err)
			}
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
		if phase == 1 && os.Getenv("REAPPLY_PUBLIC_RESET") == "true" {
			if mode != "sender" || active.address != "127.0.0.1:7233" {
				return fmt.Errorf("public reset requires isolated Rust and Go peers")
			}
			for _, target := range []string{"RUST_SERVER", "GO_SERVER"} {
				if err := publicResetRetry(ctx, active, db, name, target, false); err != nil {
					return fmt.Errorf("public reset to %s: %w", target, err)
				}
			}
		}
		if phase == 1 && os.Getenv("REAPPLY_SDK_SWAP") == "true" {
			if mode != "sender" || active.address != "127.0.0.1:7233" {
				return fmt.Errorf("SDK swap requires isolated Rust and Go peers")
			}
			for _, target := range []string{"RUST_SERVER", "GO_SERVER"} {
				swap, err := newResetSwap(target)
				if err != nil {
					return err
				}
				err = reapplyRemoteUpdates(ctx, active, db, name, send, swap)
				if err != nil {
					return fmt.Errorf("SDK reset to %s: %w", target, err)
				}
			}
		}
		if phase == 0 {
			if err := proof("after"); err != nil {
				return err
			}
		}
	}
	if os.Getenv("REAPPLY_NEXUS_DELIVERY") == "true" {
		if mode != "sender" || active.address != "127.0.0.1:7233" {
			return fmt.Errorf("Nexus delivery needs isolated History peers")
		}
		workers := []string{name}
		peers := os.Getenv("REAPPLY_NEXUS_PEERS")
		if os.Getenv("REAPPLY_NEXUS_CROSS") == "true" || peers != "" {
			worker := "nexus-worker-" + uuid.NewString()
			if _, err := active.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
				Namespace: worker, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
			}); err != nil {
				return err
			}
			if err := awaitRestore(ctx, "isolated Nexus worker namespace ready", func(call context.Context) error {
				desc, err := active.workflow.DescribeNamespace(call, &wf.DescribeNamespaceRequest{Namespace: worker})
				if err != nil || desc.GetNamespaceInfo().GetId() == "" || desc.NamespaceInfo.Id == ns {
					return fmt.Errorf("worker namespace not distinct: %v", err)
				}
				return nil
			}); err != nil {
				return err
			}
			workers = append(workers, worker)
		}
		if peers != "" {
			return nexusBackoff(ctx, active, db, name, ns, workers[1], peers)
		}
		if os.Getenv("REAPPLY_NEXUS_CANCEL") == "true" {
			for _, phase := range []string{"before", "after", "late"} {
				for _, target := range []string{"RUST_SERVER", "GO_SERVER"} {
					test := nexusLoss{phase: "command-" + phase}
					if err := nexusDeliveryCase(ctx, active, db, name, ns, name, target, false, false, test); err != nil {
						return fmt.Errorf("Nexus cancel phase=%s target=%s: %w", phase, target, err)
					}
					fmt.Printf("Nexus cancel verified phase=%s target=%s\n", phase, target)
				}
			}
			return nil
		}
		for _, worker := range workers {
			for _, buffered := range []bool{false, true} {
				for _, target := range []string{"RUST_SERVER", "GO_SERVER"} {
					if err := nexusDelivery(ctx, active, db, name, ns, worker, target, buffered, false); err != nil {
						return fmt.Errorf("Nexus delivery worker=%s target=%s buffered=%t: %w", worker, target, buffered, err)
					}
					if !buffered {
						if err := nexusDelivery(ctx, active, db, name, ns, worker, target, false, true); err != nil {
							return fmt.Errorf("Nexus synchronous owner=%s: %w", target, err)
						}
						if worker != name {
							if err := missingNexusEndpoint(ctx, active.workflow, name, target); err != nil {
								return err
							}
						}
					}
				}
			}
		}
		if os.Getenv("REAPPLY_NEXUS_POLICY") == "true" {
			if err := nexusPolicy(ctx, active, db, name, ns, workers[1], execution); err != nil {
				return err
			}
		}
	}
	if os.Getenv("REAPPLY_EXTERNAL_RESET") == "true" {
		if mode != "sender" || active.address != "127.0.0.1:7233" {
			return fmt.Errorf("external reset requires isolated Rust and Go peers")
		}
		for _, exclude := range []bool{false, true} {
			for _, target := range []string{"RUST_SERVER", "GO_SERVER"} {
				if err := resetExternalSignal(ctx, active, db, name, target, exclude); err != nil {
					return fmt.Errorf("external reset target=%s exclude=%t: %w", target, exclude, err)
				}
			}
		}
	}
	if os.Getenv("REAPPLY_CHILD_PRE") == "true" {
		if mode != "sender" || active.address != "127.0.0.1:7233" {
			return fmt.Errorf("child pre-transfer requires isolated Rust and Go peers")
		}
		for _, version := range []string{"inherited", "explicit", "absent"} {
			for _, target := range []string{"RUST_SERVER", "GO_SERVER"} {
				if err := childPreTransfer(ctx, active, db, name, ns, target, version); err != nil {
					return fmt.Errorf("child pre-transfer %s %s: %w", target, version, err)
				}
			}
		}
	} else if os.Getenv("REAPPLY_CHILD_SWAP") == "true" {
		if mode != "sender" || active.address != "127.0.0.1:7233" {
			return fmt.Errorf("child swap requires isolated Rust and Go peers")
		}
		for _, deleted := range []bool{false, true} {
			for _, target := range []string{"RUST_SERVER", "GO_SERVER"} {
				if err := resetChildRedirect(ctx, active, db, name, ns, target, deleted, nil); err != nil {
					return fmt.Errorf("child swap target=%s deleted=%t: %w", target, deleted, err)
				}
			}
		}
	}
	if os.Getenv("REAPPLY_CURRENT_RESET") == "true" {
		if mode != "sender" || active.address != "127.0.0.1:7233" {
			return fmt.Errorf("current reset requires isolated Rust and Go peers")
		}
		for _, frontend := range []string{"GO_SERVER", "RUST_SERVER"} {
			if frontend == "RUST_SERVER" {
				if err := active.swap(ctx, os.Getenv(frontend), "current-reset-rust"); err != nil {
					return err
				}
			}
			for _, target := range []string{"RUST_SERVER", "GO_SERVER"} {
				pid := active.frontend.Process.Pid
				if path, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid)); err != nil || path != os.Getenv(frontend) {
					return fmt.Errorf("frontend %s pid=%d path=%s: %v", frontend, pid, path, err)
				}
				if err := publicResetRetry(ctx, active, db, name, target, true); err != nil {
					return fmt.Errorf("current reset frontend=%s target=%s: %w", frontend, target, err)
				}
				fmt.Printf("current reset verified frontend=%s pid=%d target=%s\n", frontend, pid, target)
			}
		}
	}
	return nil
}
