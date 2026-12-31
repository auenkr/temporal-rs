package main

import (
	"context"
	"fmt"
	"os"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	errorpb "go.temporal.io/api/errordetails/v1"
	replication "go.temporal.io/api/replication/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (f *continuityFixture) rejectFormerOwner(ctx context.Context, old, owner *restoreCluster, run *common.WorkflowExecution) error {
	_, err := old.workflow.SignalWorkflowExecution(ctx, &wf.SignalWorkflowExecutionRequest{
		Namespace: f.name, WorkflowExecution: run, SignalName: "former-owner", RequestId: uuid.NewString(),
	})
	if status.Code(err) == codes.FailedPrecondition {
		for _, detail := range status.Convert(err).Details() {
			if d, ok := detail.(*errorpb.NamespaceNotActiveFailure); ok && d.Namespace == f.name && d.CurrentCluster == old.name && d.ActiveCluster == owner.name {
				return nil
			}
		}
	}
	return fmt.Errorf("expected local rejection on former owner: %v", err)
}

func (f *continuityFixture) promoteDuringImport(ctx context.Context, old, owner *restoreCluster, target admin.AdminServiceClient, req *admin.ImportWorkflowExecutionRequest) error {
	if len(req.Token) == 0 || len(req.HistoryBatches) != 0 || os.Getenv("READER_OWNER") == "true" {
		return fmt.Errorf("expected isolated namespace failover before commit")
	}
	before, err := old.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: f.name})
	if err != nil || before.GetNamespaceInfo().GetId() != f.ns || before.GetReplicationConfig().GetActiveClusterName() != old.name || before.GetFailoverVersion() != 1 {
		return fmt.Errorf("unexpected original namespace owner version=%d: %v", before.GetFailoverVersion(), err)
	}
	_, err = old.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{
		Namespace: f.name, ReplicationConfig: &replication.NamespaceReplicationConfig{ActiveClusterName: owner.name},
	})
	if err != nil {
		return err
	}
	probe := &common.WorkflowExecution{WorkflowId: uuid.NewString()}
	if err := awaitRestore(ctx, "namespace failover during import", func(call context.Context) error {
		for _, cell := range []*restoreCluster{old, owner} {
			ns, err := cell.workflow.DescribeNamespace(call, &wf.DescribeNamespaceRequest{Namespace: f.name})
			if err != nil || !ns.GetIsGlobalNamespace() || ns.GetNamespaceInfo().GetId() != f.ns || ns.GetReplicationConfig().GetActiveClusterName() != owner.name || ns.GetFailoverVersion() != 2 {
				return fmt.Errorf("%s namespace version=%d: %v", cell.name, ns.GetFailoverVersion(), err)
			}
		}
		if err := f.rejectFormerOwner(call, old, owner, probe); err != nil {
			return err
		}
		_, err := owner.workflow.SignalWorkflowExecution(call, &wf.SignalWorkflowExecutionRequest{
			Namespace: f.name, WorkflowExecution: probe, SignalName: "routing", RequestId: uuid.NewString(),
		})
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("new owner routing: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := f.rejectFormerOwner(ctx, old, owner, f.runs[0]); err != nil {
		return err
	}
	mode := os.Getenv("RESTORE_RUST_PEERS")
	if mode == "receiver" || mode == "sender-rust" {
		if err := rejectSiblingCommit(ctx, target, req); err != nil {
			return err
		}
	}
	prefix, err := fullLocalHistory(ctx, owner.workflow, f.name, f.runs[0])
	if err != nil || len(prefix.GetEvents()) != 2 {
		return fmt.Errorf("staged suffix visible before commit events=%d: %v", len(prefix.GetEvents()), err)
	}
	return nil
}

func (f *continuityFixture) verifyPromotedWrite(ctx context.Context, old, owner *restoreCluster) error {
	if f.inflight != nil {
		if err := f.completeHandoff(ctx, old, owner); err != nil {
			return err
		}
	}
	if err := f.writeSignals(ctx, owner, 5, 5); err != nil {
		return err
	}
	want, err := fullLocalHistory(ctx, owner.workflow, f.name, f.runs[0])
	if err != nil || len(want.GetEvents()) != 7 || want.Events[6].Version != 2 || want.Events[6].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "bounded-5" {
		return fmt.Errorf("unexpected new owner history events=%d: %v", len(want.GetEvents()), err)
	}
	return awaitRestore(ctx, "reverse delivery to former owner", func(call context.Context) error {
		got, err := fullLocalHistory(call, old.workflow, f.name, f.runs[0])
		if err != nil || !proto.Equal(got, want) {
			return fmt.Errorf("former owner history events=%d: %v", len(got.GetEvents()), err)
		}
		return nil
	})
}
