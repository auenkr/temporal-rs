package main

import (
	"context"
	"fmt"
	"os"

	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	replication "go.temporal.io/api/replication/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func snapshotTokens(ctx, local context.Context, active, standby *restoreCluster, source, target hs.HistoryServiceClient, relay *gapRelay, name, ns, mode string) error {
	destination, owner := active.workflow, source
	if mode == "promote" {
		destination, owner = standby.workflow, target
	}
	read := func(call context.Context, client hs.HistoryServiceClient, run *common.WorkflowExecution) (*pb.WorkflowMutableState, error) {
		resp, err := client.DescribeMutableState(call, &hs.DescribeMutableStateRequest{NamespaceId: ns, Execution: run})
		return resp.GetDatabaseMutableState(), err
	}
	var checks []func() error
	var first *common.WorkflowExecution
	for _, kind := range []string{"workflow", "activity"} {
		run, events, finish, err := openSnapshotTask(local, active.workflow, destination, name, ns, kind)
		if err != nil {
			return err
		}
		if first == nil {
			first = run
		}
		state, err := read(ctx, source, run)
		if err != nil || !openTaskMatches(state, kind) {
			return fmt.Errorf("%s source not started: %v", kind, err)
		}
		if err := deliverOwnerBatch(ctx, target, ns, run, events.Events, nil); err != nil {
			return err
		}
		reject := func() error {
			rows, err := snapshotStorage(ctx, ns, run)
			if err != nil || rows == "" {
				return fmt.Errorf("missing seed: %v", err)
			}
			reads := relay.stateReads.Load()
			for _, force := range []bool{false, true} {
				_, err := target.ReplicateWorkflowState(ctx, &hs.ReplicateWorkflowStateRequest{NamespaceId: ns, WorkflowState: state, RemoteCluster: active.name, IsForceReplication: force})
				if status.Code(err) != codes.Internal || status.Convert(err).Message() != "Replicate non completed workflow state is not supported." {
					return fmt.Errorf("%s rejection force=%t: %v", kind, force, err)
				}
				after, err := snapshotStorage(ctx, ns, run)
				if err != nil || after != rows || reads != relay.stateReads.Load() {
					return fmt.Errorf("%s rejection changed rows or fetched history: %v", kind, err)
				}
			}
			return nil
		}
		if err := reject(); err != nil {
			return err
		}
		checks = append(checks, func() error {
			if err := reject(); err != nil {
				return err
			}
			before, err := read(ctx, owner, run)
			if err != nil || (mode == "restart" && !proto.Equal(before, state)) || (mode == "promote" && !openTaskMatches(before, "pending")) {
				return fmt.Errorf("%s %s unexpected owner state next=%d: %v", mode, kind, before.GetNextEventId(), err)
			}
			for attempt := range 2 {
				err := finish()
				fmt.Printf("snapshot token %s %s attempt=%d status=%v\n", mode, kind, attempt, err)
				want := codes.NotFound
				message := "Workflow task not found."
				if mode == "restart" && attempt == 0 {
					want, message = codes.OK, ""
				} else if kind == "activity" && mode == "promote" {
					want, message = codes.Unknown, "something went wrong, please retry (45d663ae)"
				} else if kind == "activity" {
					message = "invalid activityID or activity already timed out or invoking workflow is completed"
				}
				if status.Code(err) != want || status.Convert(err).Message() != message {
					return fmt.Errorf("expected %v %q: %v", want, message, err)
				}
				after, err := read(ctx, owner, run)
				if err != nil || ((attempt != 0 || mode == "promote") && !proto.Equal(before, after)) {
					return fmt.Errorf("%s %s unexpected mutation: %v", mode, kind, err)
				}
				before = after
			}
			stored, err := fullLocalHistory(local, destination, name, run)
			if err != nil || before.NextEventId != int64(len(stored.GetEvents())+1) {
				return fmt.Errorf("%s durable history mismatch: %v", kind, err)
			}
			if mode == "promote" && !proto.Equal(stored, events) {
				return fmt.Errorf("%s stale token advanced promoted history", kind)
			}
			count := 0
			for _, event := range stored.Events {
				if event.EventType == enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED || event.EventType == enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED {
					count++
				}
			}
			fmt.Printf("snapshot token %s %s durable completions=%d next=%d\n", mode, kind, count, before.NextEventId)
			if (mode == "restart" && count != 1) || (mode == "promote" && count != 0) {
				return fmt.Errorf("unexpected completion count %d", count)
			}
			return nil
		})
	}
	if mode == "restart" {
		if len(active.peers) != 2 {
			return fmt.Errorf("source History not isolated")
		}
		if err := stopRestoreServer(active.peers[0]); err != nil {
			return err
		}
		binary := os.Getenv("GO_SERVER")
		if os.Getenv("RESTORE_RUST_PEERS") == "receiver" {
			binary = os.Getenv("RUST_SERVER")
		}
		var err error
		active.peers[0], err = active.launch(ctx, binary, "token-restart", "history")
		if err != nil {
			return err
		}
		if err := awaitRestore(ctx, "source History restarted "+binary, func(call context.Context) error {
			_, err := read(call, source, first)
			return err
		}); err != nil {
			return err
		}
	} else {
		_, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, ReplicationConfig: &replication.NamespaceReplicationConfig{ActiveClusterName: standby.name}})
		if err != nil {
			return err
		}
		for _, cell := range []*restoreCluster{active, standby} {
			if err := awaitRestore(ctx, cell.name+" sees promotion", func(call context.Context) error {
				desc, err := cell.workflow.DescribeNamespace(call, &wf.DescribeNamespaceRequest{Namespace: name})
				if err != nil || desc.GetFailoverVersion() != 2 || desc.GetReplicationConfig().GetActiveClusterName() != standby.name {
					return fmt.Errorf("promotion pending: %v", err)
				}
				return nil
			}); err != nil {
				return err
			}
		}
		req := smokeStartRequest(name)
		req.WorkflowId = shardOnePrefixed(ns, "snapshot-proof-")
		if err := awaitRestore(local, "promoted local write", func(call context.Context) error {
			resp, err := destination.StartWorkflowExecution(call, req)
			if err != nil {
				return err
			}
			proof, err := fullLocalHistory(call, destination, name, &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: resp.RunId})
			if err != nil || len(proof.GetEvents()) == 0 || proof.Events[0].Version != 2 {
				return fmt.Errorf("expected version 2: %v", err)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	for _, check := range checks {
		if err := check(); err != nil {
			return err
		}
	}
	return nil
}
