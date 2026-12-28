package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	server "go.temporal.io/server/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/chasm"
	mutation "go.temporal.io/server/chasm/lib/namespacereplication/gen/namespacereplicationpb/v1"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var HistoryNamespaceMutation = Scenario{Name: "history_namespace_mutation", Once: true, Run: namespaceMutationProbe}

type mutationReq = mutation.TriggerNamespaceMutationRequest

func namespaceMutationProbe(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != "temporal_history_namespace_mutation_"+os.Getenv("HISTORY_IMPL") {
		return fmt.Errorf("requires disposable namespace mutation database")
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	client := mutation.NewNamespaceReplicationServiceClient(conn)
	id := uuid.NewString()
	detail := &persistence.NamespaceDetail{
		Info:              &persistence.NamespaceInfo{Id: id, Name: "eval-" + id, State: enums.NAMESPACE_STATE_REGISTERED},
		Config:            &persistence.NamespaceConfig{Retention: durationpb.New(24 * time.Hour)},
		ReplicationConfig: &persistence.NamespaceReplicationConfig{ActiveClusterName: "active", Clusters: []string{"active"}},
	}
	base := &mutationReq{NamespaceId: id, SystemNamespaceId: primitives.SystemNamespaceID, BusinessId: id + ":" + uuid.NewString(),
		Mutation: &mutation.NamespaceMutation{IsGlobalNamespace: true, Operation: server.NAMESPACE_OPERATION_CREATE, NamespaceDetail: detail}}
	for _, test := range []struct {
		message string
		change  func(*mutationReq)
	}{
		{"mutation is required", func(req *mutationReq) { req.Mutation = nil }},
		{"mutation.is_global_namespace must be true", func(req *mutationReq) { req.Mutation.IsGlobalNamespace = false }},
		{"mutation.replicate_only and mutation.shadow are mutually exclusive", func(req *mutationReq) { req.Mutation.ReplicateOnly, req.Mutation.Shadow = true, true }},
		{"mutation.replicate_only requires an update operation", func(req *mutationReq) { req.Mutation.ReplicateOnly = true }},
		{"mutation.shadow_legacy_task_payload is required", func(req *mutationReq) { req.Mutation.Shadow = true }},
		{"namespace_id is required", func(req *mutationReq) { req.NamespaceId = "" }},
		{"system_namespace_id is required", func(req *mutationReq) { req.SystemNamespaceId = "" }},
		{"system_namespace_id must be the Temporal system namespace ID", func(req *mutationReq) { req.SystemNamespaceId = id }},
		{"business_id is required", func(req *mutationReq) { req.BusinessId = "" }},
		{"mutation.namespace_detail is required", func(req *mutationReq) { req.Mutation.NamespaceDetail = nil }},
		{"mutation.namespace_detail.info is required", func(req *mutationReq) { req.Mutation.NamespaceDetail.Info = nil }},
		{"mutation.namespace_detail.config is required", func(req *mutationReq) { req.Mutation.NamespaceDetail.Config = nil }},
		{"mutation.namespace_detail.replication_config is required", func(req *mutationReq) { req.Mutation.NamespaceDetail.ReplicationConfig = nil }},
		{"mutation.namespace_detail.info.id is required", func(req *mutationReq) { req.Mutation.NamespaceDetail.Info.Id = "" }},
		{"namespace_id must match mutation.namespace_detail.info.id", func(req *mutationReq) { req.NamespaceId = uuid.NewString() }},
		{"mutation.operation must be create or update", func(req *mutationReq) { req.Mutation.Operation = 0 }},
	} {
		req := proto.Clone(base).(*mutationReq)
		test.change(req)
		reply, err := client.TriggerNamespaceMutation(ctx, req)
		if reply != nil || err == nil || terminalStatus(err, serviceerror.NewInvalidArgument(test.message)) != nil {
			return fmt.Errorf("expected InvalidArgument %q: %v", test.message, err)
		}
		fmt.Printf("mutation probe InvalidArgument %s\n", test.message)
	}
	version := func() (int64, error) {
		value, err := chainSQL(ctx, id, "SELECT notification_version FROM namespace_metadata")
		if err != nil {
			return 0, err
		}
		return strconv.ParseInt(value, 10, 64)
	}
	var expected *persistence.NamespaceDetail
	for _, mode := range []string{"shadow", "create", "replicate-only", "update"} {
		req := proto.Clone(base).(*mutationReq)
		req.BusinessId = id + ":" + uuid.NewString()
		change := req.Mutation
		before, err := version()
		if err != nil {
			return err
		}
		change.ExpectedVersion = before
		wantVersion := before
		outcome := mutation.LOCAL_APPLY_OUTCOME_COMMITTED
		switch mode {
		case "shadow":
			change.Shadow = true
			change.ShadowLegacyTaskPayload, err = proto.Marshal(&replication.NamespaceTaskAttributes{Id: id})
			if err != nil {
				return err
			}
			outcome = mutation.LOCAL_APPLY_OUTCOME_SKIPPED_SHADOW
		case "create":
			expected = change.NamespaceDetail
			wantVersion++
		case "replicate-only":
			change.Operation = server.NAMESPACE_OPERATION_UPDATE
			change.ReplicateOnly = true
		case "update":
			change.Operation = server.NAMESPACE_OPERATION_UPDATE
			change.NamespaceDetail.ConfigVersion++
			change.NamespaceDetail.Info.Description = "updated"
			expected = change.NamespaceDetail
			wantVersion++
		}
		var committed string
		for attempt := 0; attempt < 2; attempt++ {
			call, cancel := context.WithTimeout(ctx, 25*time.Second)
			reply, err := client.TriggerNamespaceMutation(call, req)
			cancel()
			if err != nil || !proto.Equal(reply, &mutation.TriggerNamespaceMutationResponse{}) {
				return fmt.Errorf("%s call %d: %v", mode, attempt, err)
			}
			current, err := version()
			if err != nil || current != wantVersion {
				return fmt.Errorf("%s notification delta=%d: %v", mode, current-before, err)
			}
			row, err := chainSQL(ctx, id, "SELECT encode(data,'hex') FROM namespaces WHERE id=uuid_send(:'wid'::uuid) AND is_global")
			var stored persistence.NamespaceDetail
			data, decodeErr := hex.DecodeString(row)
			if err != nil || decodeErr != nil || (expected == nil && row != "") || (expected != nil && (proto.Unmarshal(data, &stored) != nil || !proto.Equal(&stored, expected))) {
				return fmt.Errorf("%s unexpected namespace %v: %v", mode, &stored, err)
			}
			root, err := chainSQL(ctx, req.BusinessId, fmt.Sprintf(`SELECT encode(n.data,'hex') FROM chasm_node_maps n
                JOIN current_chasm_executions e USING (shard_id,namespace_id,run_id)
                WHERE namespace_id=uuid_send('%s'::uuid) AND n.workflow_id=:'wid' AND e.business_id=n.workflow_id
                AND e.archetype_id=%d AND octet_length(n.chasm_path)=0`, primitives.SystemNamespaceID, chasm.NamespaceReplicationComponentID))
			var state mutation.NamespaceMutationState
			data, decodeErr = hex.DecodeString(root)
			if err != nil || decodeErr != nil || proto.Unmarshal(data, &state) != nil || state.Status != mutation.COMPONENT_STATUS_COMPLETED || state.GetLocalApply().GetOutcome() != outcome || state.GetLocalApply().GetResolvedAt() == nil || !proto.Equal(state.Mutation, change) || (attempt == 1 && committed != root) {
				return fmt.Errorf("%s unexpected mutation root %v: %v", mode, &state, err)
			}
			committed = root
		}
		fmt.Printf("mutation probe %s outcome=%s delta=%d replay=stable\n", mode, outcome, wantVersion-before)
	}
	owner := os.Getenv("HISTORY_IMPL")
	other := "rust"
	if owner == "rust" {
		other = "go"
	}
	current := owner
	for index, target := range []string{owner, owner, other, owner} {
		req := proto.Clone(base).(*mutationReq)
		if index%2 == 0 {
			req.NamespaceId = uuid.NewString()
			req.Mutation.NamespaceDetail.Info.Id = req.NamespaceId
			req.Mutation.NamespaceDetail.Info.Name = "eval-" + req.NamespaceId
		} else {
			req.Mutation.Operation = server.NAMESPACE_OPERATION_UPDATE
			req.Mutation.NamespaceDetail.ConfigVersion = int64(index + 1)
			req.Mutation.NamespaceDetail.Info.Description = uuid.NewString()
		}
		req.BusinessId = req.NamespaceId + ":" + uuid.NewString()
		if err := recoverNamespaceMutation(ctx, env, req, target, version); err != nil {
			return fmt.Errorf("mutation recovery %s->%s: %w", current, target, err)
		}
		current = target
	}
	return nil
}
