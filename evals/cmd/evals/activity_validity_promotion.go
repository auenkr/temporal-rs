package main

import (
	"context"
	"fmt"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	errorpb "go.temporal.io/api/errordetails/v1"
	rep "go.temporal.io/api/replication/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func promoteValidity(ctx context.Context, active, standby *restoreCluster, clients []hs.HistoryServiceClient, name, ns, id string) error {
	if _, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, ReplicationConfig: &rep.NamespaceReplicationConfig{ActiveClusterName: standby.name}}); err != nil {
		return err
	}
	for _, cell := range []*restoreCluster{active, standby} {
		if err := awaitRestore(ctx, cell.name+" observed promotion while retry held", func(ctx context.Context) error {
			d, err := cell.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
			if err != nil || d.GetNamespaceInfo().GetId() != ns || d.GetFailoverVersion() != 2 || d.GetReplicationConfig().GetActiveClusterName() != standby.name {
				return fmt.Errorf("promotion pending: %v", err)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	shard := func(key string) uint32 { return farm.Fingerprint32([]byte(ns+"_"+key))%4 + 1 }
	missing := uuid.NewString()
	for shard(missing) != shard(id) {
		missing = uuid.NewString()
	}
	probe := &hs.SignalWorkflowExecutionRequest{NamespaceId: ns, SignalRequest: &wf.SignalWorkflowExecutionRequest{
		Namespace: name, WorkflowExecution: &common.WorkflowExecution{WorkflowId: missing}, SignalName: "promotion-probe", RequestId: uuid.NewString(),
	}}
	return awaitRestore(ctx, fmt.Sprintf("retry History ownership shard=%d", shard(id)), func(ctx context.Context) error {
		_, old := clients[0].SignalWorkflowExecution(ctx, probe)
		_, current := clients[1].SignalWorkflowExecution(ctx, probe)
		if old != nil && status.Code(current) == codes.NotFound {
			for _, detail := range status.Convert(old).Details() {
				if d, ok := detail.(*errorpb.NamespaceNotActiveFailure); ok && d.Namespace == name && d.CurrentCluster == active.name && d.ActiveCluster == standby.name {
					return nil
				}
			}
		}
		return fmt.Errorf("ownership pending old=%v new=%v", old, current)
	})
}

func promotedPickup(ctx context.Context, client hs.HistoryServiceClient, req *hs.RecordActivityTaskStartedRequest, run uuid.UUID) error {
	started, err := client.RecordActivityTaskStarted(ctx, req)
	fmt.Printf("promoted pickup run=%s attempt=%d start=%v err=%v\n", started.GetActivityRunId(), started.GetAttempt(), started.GetStartedTime(), err)
	if err != nil || started.GetActivityRunId() != run.String() || started.GetAttempt() != 2 || started.GetStartedTime() == nil {
		return fmt.Errorf("promoted pickup failed: %v", err)
	}
	before, err := standaloneRows(ctx, "global_standby", run)
	if err != nil {
		return err
	}
	replay, err := client.RecordActivityTaskStarted(ctx, req)
	fmt.Printf("promoted replay run=%s attempt=%d start=%v err=%v\n", replay.GetActivityRunId(), replay.GetAttempt(), replay.GetStartedTime(), err)
	if err != nil || replay.GetActivityRunId() != run.String() || replay.GetAttempt() != 2 || !proto.Equal(replay.GetStartedTime(), started.GetStartedTime()) {
		return fmt.Errorf("pickup replay mismatch: %v", err)
	}
	other := proto.Clone(req).(*hs.RecordActivityTaskStartedRequest)
	other.RequestId = uuid.NewString()
	other.PollRequest.Identity = "competing-worker"
	duplicate, err := client.RecordActivityTaskStarted(ctx, other)
	fmt.Printf("competing pickup err=%v\n", err)
	if duplicate != nil || status.Code(err) != codes.FailedPrecondition {
		return fmt.Errorf("competing pickup: %v", err)
	}
	after, err := standaloneRows(ctx, "global_standby", run)
	if err != nil || before != after {
		return fmt.Errorf("duplicate pickup changed storage: %v", err)
	}
	return nil
}
