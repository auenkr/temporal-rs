package main

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	se "go.temporal.io/server/api/enums/v1"
	rep "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func adminParity(ctx context.Context, local, peer *restoreCluster, original *admin.GetNamespaceResponse, impl string) error {
	svc := admin.NewAdminServiceClient(local.conn)
	health, err := svc.DeepHealthCheck(ctx, &admin.DeepHealthCheckRequest{})
	if err != nil || health.GetState() != se.HEALTH_STATE_SERVING || len(health.Services) != 1 || health.Services[0].Service != "history" || len(health.Services[0].Hosts) != 1 {
		return fmt.Errorf("%s health %v %v", impl, health, err)
	}
	detail := health.Services[0]
	host := detail.Hosts[0]
	if host.Address == "" || host.State != health.State || detail.State != health.State || detail.UnenforcedState != health.UnenforcedState || host.UnenforcedState != health.UnenforcedState || len(host.Checks) == 0 {
		return fmt.Errorf("%s host health %v", impl, detail)
	}
	fmt.Printf("%s deep health %s %d checks\n", impl, host.Address, len(host.Checks))
	if _, err := svc.ResendReplicationTasks(ctx, &admin.ResendReplicationTasksRequest{}); status.Code(err) != codes.Unimplemented {
		return fmt.Errorf("resend %v", err)
	}
	for _, relay := range []bool{false, true} {
		dest := local
		if relay {
			dest = peer
		}
		reader := admin.NewAdminServiceClient(dest.conn)
		task := &rep.NamespaceTaskAttributes{NamespaceOperation: se.NAMESPACE_OPERATION_UPDATE, Id: uuid.NewString(), Info: proto.Clone(original.Info).(*namespacepb.NamespaceInfo), Config: original.Config, ReplicationConfig: original.ReplicationConfig, ConfigVersion: 1, FailoverVersion: original.FailoverVersion}
		task.Info.Id = task.Id
		task.Info.Name = "admin-repair-" + uuid.NewString()
		get := &admin.GetNamespaceRequest{Attributes: &admin.GetNamespaceRequest_Id{Id: task.Id}}
		req := &admin.ApplyNamespaceMutationRequest{TargetCluster: dest.name, SourceCluster: local.name, Attribution: &admin.NamespaceMutationAttribution{Origin: admin.NamespaceMutationAttribution_ORIGIN_OPERATOR_REPAIR, RepairId: uuid.NewString(), Reason: "disposable parity fixture"}}
		apply := func() (*admin.ApplyNamespaceMutationResponse, error) {
			if !relay {
				return svc.ApplyNamespaceMutation(ctx, req)
			}
			result, err := svc.ApplyRemoteClusterNamespaceRepair(ctx, &admin.ApplyRemoteClusterNamespaceRepairRequest{ClusterName: dest.name, Mutation: req})
			if err == nil && result.ClusterName != dest.name {
				return nil, fmt.Errorf("wrong peer %s", result.ClusterName)
			}
			return result.GetResponse(), err
		}
		if _, err := apply(); status.Code(err) != codes.InvalidArgument {
			return fmt.Errorf("missing payload relay=%t %v", relay, err)
		}
		req.NamespaceTaskPayload, err = proto.Marshal(task)
		if err != nil {
			return err
		}
		req.Shadow = true
		if _, err := apply(); status.Code(err) != codes.InvalidArgument {
			return fmt.Errorf("shadow repair %v", err)
		}
		req.Shadow = false
		if !relay {
			shadow := &admin.ApplyNamespaceMutationRequest{Shadow: true, NamespaceTaskPayload: req.NamespaceTaskPayload, ShadowLegacyTaskPayload: req.NamespaceTaskPayload}
			for _, expected := range []admin.ApplyNamespaceMutationResponse_Outcome{admin.ApplyNamespaceMutationResponse_OUTCOME_SHADOW_MATCH, admin.ApplyNamespaceMutationResponse_OUTCOME_SHADOW_MISMATCH} {
				result, err := svc.ApplyNamespaceMutation(ctx, shadow)
				if err != nil || result.Outcome != expected {
					return fmt.Errorf("shadow %v %v", result, err)
				}
				// Legacy field 100 is unknown to both receivers. Dropping it is a mismatch.
				shadow.ShadowLegacyTaskPayload = append(append([]byte(nil), req.NamespaceTaskPayload...), 0xa0, 0x06, 42)
			}
			shadow.ShadowLegacyTaskPayload = []byte{0x30, 1}
			if result, err := svc.ApplyNamespaceMutation(ctx, shadow); err != nil || result.GetOutcome() != admin.ApplyNamespaceMutationResponse_OUTCOME_SHADOW_MISMATCH {
				return fmt.Errorf("shadow changed version %v %v", result, err)
			}
			req.TargetCluster = "wrong-peer"
			if _, err := apply(); status.Code(err) != codes.FailedPrecondition {
				return fmt.Errorf("misroute %v", err)
			}
			req.TargetCluster = dest.name
		}
		if _, err := reader.GetNamespace(ctx, get); status.Code(err) != codes.NotFound {
			return fmt.Errorf("unexpected preexisting repair %v", err)
		}
		for i, expected := range []admin.ApplyNamespaceMutationResponse_Outcome{admin.ApplyNamespaceMutationResponse_OUTCOME_CREATED, admin.ApplyNamespaceMutationResponse_OUTCOME_APPLIED, admin.ApplyNamespaceMutationResponse_OUTCOME_NO_OP_STALE} {
			if i == 1 {
				task.ConfigVersion++
				task.Info.Description = "repaired"
				req.NamespaceTaskPayload, err = proto.Marshal(task)
				if err != nil {
					return err
				}
			}
			result, err := apply()
			if err != nil || result.GetOutcome() != expected {
				return fmt.Errorf("%s relay=%t expected %s got %v %v", impl, relay, expected, result, err)
			}
			got, err := reader.GetNamespace(ctx, get)
			if err != nil || got.GetInfo().GetName() != task.Info.Name || got.GetInfo().GetDescription() != task.Info.Description || got.ConfigVersion != task.ConfigVersion || !got.IsGlobalNamespace {
				return fmt.Errorf("%s repair readback %v %v", impl, got, err)
			}
		}
		fmt.Printf("%s namespace repair relay=%t create, update, stale and readback verified\n", impl, relay)
	}
	return compareAdminImport(ctx, local, svc, original, impl)
}

func compareAdminImport(ctx context.Context, local *restoreCluster, svc admin.AdminServiceClient, ns *admin.GetNamespaceResponse, impl string) error {
	name := ns.Info.Name
	for _, bad := range []*admin.ImportWorkflowExecutionRequest{{Namespace: name}, {Namespace: name, Execution: &common.WorkflowExecution{WorkflowId: "bad", RunId: "invalid"}}, {Namespace: name, Execution: &common.WorkflowExecution{WorkflowId: "bad", RunId: uuid.NewString()}, HistoryBatches: []*common.DataBlob{{EncodingType: enums.ENCODING_TYPE_PROTO3, Data: []byte{0xff}}}}} {
		if _, err := svc.ImportWorkflowExecution(ctx, bad); status.Code(err) != codes.InvalidArgument {
			return fmt.Errorf("invalid import %v", err)
		}
	}
	id := "export-" + uuid.NewString()
	start, err := local.workflow.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{Namespace: name, WorkflowId: id, WorkflowType: &common.WorkflowType{Name: "admin-import"}, TaskQueue: &tq.TaskQueue{Name: id}, RequestId: uuid.NewString()})
	if err != nil {
		return fmt.Errorf("source start: %w", err)
	}
	source := &common.WorkflowExecution{WorkflowId: id, RunId: start.RunId}
	if _, err = local.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: source, Reason: "export"}); err != nil {
		return err
	}
	raw, err := svc.GetWorkflowExecutionRawHistoryV2(ctx, &admin.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns.Info.Id, Execution: source, StartEventVersion: ns.FailoverVersion, MaximumPageSize: 100})
	if err != nil || len(raw.GetHistoryBatches()) < 2 || len(raw.NextPageToken) != 0 {
		return fmt.Errorf("export batches %d: %v", len(raw.GetHistoryBatches()), err)
	}
	target := &common.WorkflowExecution{WorkflowId: "import-" + uuid.NewString(), RunId: uuid.NewString()}
	req := &admin.ImportWorkflowExecutionRequest{Namespace: name, Execution: target, VersionHistory: raw.VersionHistory}
	for _, batch := range raw.HistoryBatches {
		req.HistoryBatches = []*common.DataBlob{batch}
		resp, err := svc.ImportWorkflowExecution(ctx, req)
		if err != nil || len(resp.GetToken()) == 0 {
			return fmt.Errorf("stage import: %v", err)
		}
		req.Token = resp.Token
	}
	req.HistoryBatches = nil
	resp, err := svc.ImportWorkflowExecution(ctx, req)
	if err != nil || len(resp.GetToken()) != 0 {
		return fmt.Errorf("commit import: %v", err)
	}
	actual, err := svc.GetWorkflowExecutionRawHistoryV2(ctx, &admin.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns.Info.Id, Execution: target, StartEventVersion: ns.FailoverVersion, MaximumPageSize: 100})
	if err != nil || len(actual.GetHistoryBatches()) != len(raw.HistoryBatches) {
		return fmt.Errorf("read imported history: %v", err)
	}
	for i, b := range raw.HistoryBatches {
		if !proto.Equal(b, actual.HistoryBatches[i]) {
			return fmt.Errorf("import batch %d changed", i)
		}
	}
	fmt.Printf("%s imported %d exact batches and committed with empty token\n", impl, len(raw.HistoryBatches))
	return nil
}
