package main

import (
	"context"
	"fmt"
	"os"
	"time"

	common "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	details "go.temporal.io/server/api/errordetails/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func existingSnapshot(ctx context.Context, active, standby *restoreCluster, name string, old *common.WorkflowExecution, captured *history.ReplicateWorkflowStateRequest, checkOld func(context.Context) error) error {
	if len(standby.peers) != 2 || captured == nil || os.Getenv("GITHUB_ACTIONS") != "true" {
		return fmt.Errorf("expected isolated standby History and captured snapshot")
	}
	req := smokeStartRequest(name)
	req.WorkflowId = old.WorkflowId
	req.WorkflowIdReusePolicy = enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
	req.WorkflowExecutionTimeout = durationpb.New(20 * time.Minute)
	started, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	current := &common.WorkflowExecution{WorkflowId: old.WorkflowId, RunId: started.RunId}
	want, err := fullLocalHistory(ctx, active.workflow, name, current)
	if err != nil || len(want.GetEvents()) != 2 || current.RunId == old.RunId {
		return fmt.Errorf("unexpected successor history: %v %v", want, err)
	}
	check := func(call context.Context) error {
		if err := checkOld(call); err != nil {
			return err
		}
		got, err := fullLocalHistory(call, standby.workflow, name, &common.WorkflowExecution{WorkflowId: old.WorkflowId})
		if err != nil || !proto.Equal(want, got) {
			return fmt.Errorf("current history changed: %v %v", got, err)
		}
		rows, err := snapshotQuery(call, captured.NamespaceId, current)(`SELECT count(*) FROM current_executions WHERE namespace_id=decode(replace(:'ns','-',''),'hex') AND workflow_id=:'wf' AND run_id=decode(replace(:'run','-',''),'hex') AND status=1;`)
		if err != nil || rows != "1" {
			return fmt.Errorf("missing running owner %q: %v", rows, err)
		}
		return nil
	}
	stale := proto.Clone(captured).(*history.ReplicateWorkflowStateRequest)
	info := stale.WorkflowState.ExecutionInfo
	versions := info.GetVersionHistories().GetHistories()
	tip := captured.WorkflowState.NextEventId - 1
	if len(info.TransitionHistory) != 0 || len(versions) != 1 || len(versions[0].Items) != 1 || versions[0].Items[0].EventId != tip || versions[0].Items[0].Version != 1 {
		return fmt.Errorf("unexpected captured legacy history %v", versions)
	}
	versions[0].Items[0].EventId = tip - 1
	stale.WorkflowState.NextEventId = tip
	expected := &details.RetryReplicationFailure{NamespaceId: captured.NamespaceId, WorkflowId: old.WorkflowId, RunId: old.RunId, StartEventId: tip, StartEventVersion: 1}
	from, to := "go", "rust"
	if os.Getenv("RESTORE_RUST_PEERS") == "receiver" {
		from, to = "rust", "go"
	}
	for phase, impl := range []string{from, to} {
		if phase == 1 {
			if err := replaceDeliveryPeer(ctx, standby, from, to, "snapshot-replacement", 0, "history", "8234"); err != nil {
				return err
			}
		}
		if err := awaitRestore(ctx, impl+" has both local histories", check); err != nil {
			return err
		}
		conn, err := grpc.NewClient("passthrough:///127.0.0.1:8234", grpc.WithDisableRetry(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		client := history.NewHistoryServiceClient(conn)
		before, err := snapshotStorage(ctx, captured.NamespaceId, old)
		if err != nil || before == "" {
			return fmt.Errorf("read snapshot rows: %v", err)
		}
		for index, request := range []*history.ReplicateWorkflowStateRequest{captured, stale, captured} {
			call, cancel := context.WithTimeout(ctx, 15*time.Second)
			_, err := client.ReplicateWorkflowState(call, request)
			cancel()
			if request == stale {
				result := status.Convert(err)
				if result.Code() != codes.Aborted || len(result.Details()) != 1 {
					return fmt.Errorf("%s stale snapshot expected Aborted with retry detail: %v", impl, err)
				}
				retry, ok := result.Details()[0].(*details.RetryReplicationFailure)
				if !ok || !proto.Equal(expected, retry) {
					return fmt.Errorf("%s unexpected retry range %v", impl, result.Details())
				}
			} else if err != nil {
				return fmt.Errorf("%s duplicate snapshot %d: %w", impl, index, err)
			}
			if err := check(ctx); err != nil {
				return err
			}
			after, err := snapshotStorage(ctx, captured.NamespaceId, old)
			if err != nil || after != before {
				return fmt.Errorf("%s replay %d changed rows %q to %q: %v", impl, index, before, after, err)
			}
		}
		fmt.Printf("existing snapshot verified receiver=%s duplicate=OK stale=Aborted retry=%d/1 duplicate=OK owner=%s unchanged\n", impl, tip, current.RunId)
	}
	return nil
}
