package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	errorpb "go.temporal.io/api/errordetails/v1"
	rep "go.temporal.io/api/replication/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	details "go.temporal.io/server/api/errordetails/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	activity "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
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

func rejectFormerPickup(ctx context.Context, former hs.HistoryServiceClient, req *hs.RecordActivityTaskStartedRequest, run uuid.UUID) error {
	before, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	resp, err := former.RecordActivityTaskStarted(ctx, req)
	fmt.Printf("former owner pickup err=%v\n", err)
	if resp != nil || status.Code(err) != codes.FailedPrecondition || len(status.Convert(err).Details()) != 1 {
		return fmt.Errorf("former owner pickup: %v", err)
	}
	d, ok := status.Convert(err).Details()[0].(*errorpb.NamespaceNotActiveFailure)
	if !ok || d.Namespace != req.PollRequest.Namespace || d.CurrentCluster != "active" || d.ActiveCluster != "standby" {
		return fmt.Errorf("former owner detail: %v", d)
	}
	after, err := standaloneRows(ctx, "global_active", run)
	if err != nil || before != after {
		return fmt.Errorf("former owner pickup changed storage: %v", err)
	}
	return nil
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
	// Go can persist a new record version on idempotent replay. Check the
	// actual attempt identity and start time on both sides of that replay.
	replayed, err := standaloneRows(ctx, "global_standby", run)
	if err != nil {
		return err
	}
	for _, rows := range []string{before, replayed} {
		var attempt activity.ActivityAttemptState
		for _, row := range strings.Fields(rows) {
			cols := strings.Split(row, "|")
			if len(cols) == 3 && cols[0] == hex.EncodeToString([]byte("LastAttempt")) {
				data, err := hex.DecodeString(cols[2])
				if err != nil || proto.Unmarshal(data, &attempt) != nil {
					return fmt.Errorf("malformed LastAttempt")
				}
			}
		}
		fmt.Printf("persisted count=%d stamp=%d started=%d worker=%s start=%v\n", attempt.Count, attempt.Stamp, attempt.StartedStamp, attempt.LastWorkerIdentity, attempt.StartedTime)
		if attempt.Count != 2 || attempt.Stamp != req.Stamp || attempt.StartedStamp != req.Stamp || attempt.StartRequestId != req.RequestId || attempt.LastWorkerIdentity != req.PollRequest.Identity || !proto.Equal(attempt.StartedTime, started.StartedTime) || !bytes.Equal(attempt.ComponentRef, req.ComponentRef) {
			return fmt.Errorf("persisted retry identity changed")
		}
	}
	other := proto.Clone(req).(*hs.RecordActivityTaskStartedRequest)
	other.RequestId = uuid.NewString()
	other.PollRequest.Identity = "competing-worker"
	duplicate, err := client.RecordActivityTaskStarted(ctx, other)
	fmt.Printf("competing pickup err=%v\n", err)
	if duplicate != nil || status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "invalid transition from Started" || len(status.Convert(err).Details()) != 1 {
		return fmt.Errorf("competing pickup: %v", err)
	}
	if _, ok := status.Convert(err).Details()[0].(*details.ObsoleteMatchingTaskFailure); !ok {
		return fmt.Errorf("missing obsolete task detail")
	}
	after, err := standaloneRows(ctx, "global_standby", run)
	if err != nil || replayed != after {
		return fmt.Errorf("duplicate pickup changed storage: %v", err)
	}
	return nil
}
