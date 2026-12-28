package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	server "go.temporal.io/server/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	mutation "go.temporal.io/server/chasm/lib/namespacereplication/gen/namespacereplicationpb/v1"
	"go.temporal.io/server/common/namespace/nsreplication"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func namespacePeer(ctx context.Context, active, standby *restoreCluster) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || active.name != "active" || standby.name != "standby" {
		return fmt.Errorf("requires disposable namespace peer databases")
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
		ReplicationConfig: &persistence.NamespaceReplicationConfig{ActiveClusterName: "active", Clusters: []string{"active", "standby"}},
	}
	source := &workerCluster{restoreCluster: active}
	target := &workerCluster{restoreCluster: standby}
	row := fmt.Sprintf("SELECT encode(data,'hex') FROM namespaces WHERE id=uuid_send('%s'::uuid) AND is_global", id)
	for _, mode := range []string{"shadow", "mismatch", "create", "update", "stale"} {
		version, err := source.sql(ctx, "SELECT notification_version FROM namespace_metadata")
		if err != nil {
			return err
		}
		expected, err := strconv.ParseInt(version, 10, 64)
		if err != nil {
			return err
		}
		change := &mutation.NamespaceMutation{NamespaceDetail: detail, IsGlobalNamespace: true, PeerCells: []string{"standby"}, Operation: server.NAMESPACE_OPERATION_CREATE}
		want := mutation.PEER_APPLY_OUTCOME_APPLIED
		local := mutation.LOCAL_APPLY_OUTCOME_COMMITTED
		attempts := int32(1)
		switch mode {
		case "create":
			attempts = 2
		case "shadow", "mismatch":
			change.Shadow = true
			legacy := nsreplication.NamespaceDetailToTaskAttributes(change.Operation, detail)
			want = mutation.PEER_APPLY_OUTCOME_SHADOW_MATCH
			if mode == "mismatch" {
				legacy.ConfigVersion++
				want = mutation.PEER_APPLY_OUTCOME_SHADOW_MISMATCH
			}
			change.ShadowLegacyTaskPayload, err = nsreplication.MarshalNamespaceTask(legacy)
			if err != nil {
				return err
			}
			local = mutation.LOCAL_APPLY_OUTCOME_SKIPPED_SHADOW
		case "update", "stale":
			change.Operation = server.NAMESPACE_OPERATION_UPDATE
			change.ExpectedVersion = expected
			detail.ConfigVersion, detail.Info.Description = 2, "updated"
			if mode == "stale" {
				detail.ConfigVersion, detail.Info.Description = 1, "stale"
				change.ReplicateOnly = true
				want = mutation.PEER_APPLY_OUTCOME_NO_OP_STALE
			}
		}
		req := &mutation.TriggerNamespaceMutationRequest{NamespaceId: id, SystemNamespaceId: primitives.SystemNamespaceID, BusinessId: id + ":" + uuid.NewString(), Mutation: change}
		query := fmt.Sprintf(`SELECT encode(n.data,'hex') FROM chasm_node_maps n
			JOIN current_chasm_executions e USING (shard_id,namespace_id,run_id)
			WHERE namespace_id=uuid_send('%s'::uuid) AND n.workflow_id='%s' AND e.business_id=n.workflow_id
			AND e.archetype_id=%d AND octet_length(n.chasm_path)=0`, primitives.SystemNamespaceID, req.BusinessId, chasm.NamespaceReplicationComponentID)
		var saved string
		for replay := range 2 {
			call, cancel := context.WithTimeout(ctx, 30*time.Second)
			_, err := client.TriggerNamespaceMutation(call, req)
			cancel()
			if err != nil {
				return fmt.Errorf("%s trigger: %w", mode, err)
			}
			err = awaitRestore(ctx, mode, func(ctx context.Context) error {
				root, err := source.sql(ctx, query)
				data, decodeErr := hex.DecodeString(root)
				var state mutation.NamespaceMutationState
				if err != nil || decodeErr != nil || proto.Unmarshal(data, &state) != nil || state.Status != mutation.COMPONENT_STATUS_COMPLETED {
					return fmt.Errorf("root %v: %v", &state, err)
				}
				peer := state.PeerApply["standby"]
				if !proto.Equal(state.Mutation, change) || state.GetLocalApply().GetOutcome() != local || len(state.PeerApply) != 1 || peer.GetOutcome() != want || peer.GetAttemptCount() != attempts || peer.FirstAttemptAt == nil || peer.LastAttemptAt == nil || (peer.LastFailure != nil) != (attempts == 2) || (replay == 1 && saved != root) {
					return fmt.Errorf("unexpected %s root %v", mode, &state)
				}
				saved = root
				return nil
			})
			if err != nil {
				return err
			}
			for _, db := range []*workerCluster{source, target} {
				value, err := db.sql(ctx, row)
				if err != nil {
					return err
				}
				if change.Shadow && value == "" {
					continue
				}
				data, err := hex.DecodeString(value)
				var stored persistence.NamespaceDetail
				if change.Shadow || err != nil || proto.Unmarshal(data, &stored) != nil || stored.GetInfo().GetName() != detail.Info.Name || stored.GetInfo().GetId() != id || (mode != "create" && (stored.ConfigVersion != 2 || stored.Info.Description != "updated")) {
					return fmt.Errorf("%s %s unexpected namespace %v", mode, db.name, &stored)
				}
			}
		}
		fmt.Printf("namespace peer %s local=%s remote=%s replay=stable\n", mode, local, want)
	}
	return nil
}
