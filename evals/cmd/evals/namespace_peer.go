package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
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

func namespacePeer(ctx context.Context, active, standby, replica *restoreCluster) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || active.name != "active" || standby.name != "standby" || replica.name != "replica" {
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
		ReplicationConfig: &persistence.NamespaceReplicationConfig{ActiveClusterName: "active", Clusters: []string{"active", "standby", "replica"}},
	}
	source := &workerCluster{restoreCluster: active}
	databases := []*workerCluster{source, {restoreCluster: standby}, {restoreCluster: replica}}
	for _, db := range databases {
		_, err := db.sql(ctx, fmt.Sprintf(`CREATE TABLE peer_writes (op text);
			CREATE FUNCTION record_peer_write() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN INSERT INTO peer_writes VALUES (TG_OP); RETURN NEW; END; $$;
			CREATE TRIGGER peer_write AFTER INSERT OR UPDATE ON namespaces
			FOR EACH ROW WHEN (NEW.id = uuid_send('%s'::uuid)) EXECUTE FUNCTION record_peer_write()`, id))
		if err != nil {
			return err
		}
	}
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
		change := &mutation.NamespaceMutation{NamespaceDetail: detail, IsGlobalNamespace: true, PeerCells: []string{"standby", "replica"}, Operation: server.NAMESPACE_OPERATION_CREATE}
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
		var healthy *mutation.PeerApplyStatus
		var partial string
		for replay := range 2 {
			call, cancel := context.WithTimeout(ctx, 30*time.Second)
			_, err := client.TriggerNamespaceMutation(call, req)
			cancel()
			if err != nil {
				return fmt.Errorf("%s trigger: %w", mode, err)
			}
			if mode == "create" && replay == 0 {
				err = awaitRestoreFor(ctx, 20*time.Second, "partial retry persisted", func(ctx context.Context) error {
					root, err := source.sql(ctx, query)
					data, decodeErr := hex.DecodeString(root)
					var state mutation.NamespaceMutationState
					if err != nil || decodeErr != nil || proto.Unmarshal(data, &state) != nil {
						return fmt.Errorf("partial root: %v", err)
					}
					retrying := state.PeerApply["standby"]
					healthy = state.PeerApply["replica"]
					if state.Status != mutation.COMPONENT_STATUS_RUNNING || retrying.GetOutcome() != mutation.PEER_APPLY_OUTCOME_FAILED_RETRIABLE || retrying.GetAttemptCount() != 1 || retrying.LastFailure == nil || healthy.GetOutcome() != want || healthy.GetAttemptCount() != 1 {
						return fmt.Errorf("expected only standby retrying: %v", &state)
					}
					partial = root
					return nil
				})
				if err != nil {
					return err
				}
				if os.Getenv("NAMESPACE_PEER_COLD") == "true" {
					if err := replaceNamespaceHistory(ctx, source, query, partial, req.BusinessId); err != nil {
						return err
					}
				}
			}
			err = awaitRestore(ctx, mode, func(ctx context.Context) error {
				root, err := source.sql(ctx, query)
				data, decodeErr := hex.DecodeString(root)
				var state mutation.NamespaceMutationState
				if err != nil || decodeErr != nil || proto.Unmarshal(data, &state) != nil || state.Status != mutation.COMPONENT_STATUS_COMPLETED {
					return fmt.Errorf("root %v: %v", &state, err)
				}
				peer := state.PeerApply["standby"]
				if !proto.Equal(state.Mutation, change) || state.GetLocalApply().GetOutcome() != local || len(state.PeerApply) != 2 || peer.GetOutcome() != want || peer.GetAttemptCount() != attempts || peer.FirstAttemptAt == nil || peer.LastAttemptAt == nil || (peer.LastFailure != nil) != (attempts == 2) || (replay == 1 && saved != root) {
					return fmt.Errorf("unexpected %s root %v", mode, &state)
				}
				other := state.PeerApply["replica"]
				if other.GetOutcome() != want || other.GetAttemptCount() != 1 || other.FirstAttemptAt == nil || other.LastAttemptAt == nil || other.LastFailure != nil || (healthy != nil && !proto.Equal(healthy, other)) {
					return fmt.Errorf("unexpected %s replica state %v", mode, other)
				}
				saved = root
				return nil
			})
			if err != nil {
				return err
			}
			for _, db := range databases {
				writes, err := db.sql(ctx, "SELECT count(*) FILTER (WHERE op='INSERT'), count(*) FILTER (WHERE op='UPDATE') FROM peer_writes")
				expectedWrites := "1|1"
				if change.Shadow {
					expectedWrites = "0|0"
				} else if mode == "create" {
					expectedWrites = "1|0"
				}
				if err != nil || writes != expectedWrites {
					return fmt.Errorf("%s %s replay=%d writes=%q want=%q: %v", mode, db.name, replay, writes, expectedWrites, err)
				}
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
		fmt.Printf("namespace peer %s local=%s both=%s replay=stable writes=verified\n", mode, local, want)
	}
	return nil
}

func replaceNamespaceHistory(ctx context.Context, source *workerCluster, query, partial, business string) error {
	active := source.restoreCluster
	if len(active.peers) != 2 || os.Getenv("ACTIVE_REAPPLY_RESTART") != "true" {
		return fmt.Errorf("requires isolated source History")
	}
	before, after := os.Getenv("GO_SERVER"), os.Getenv("RUST_SERVER")
	if os.Getenv("RESTORE_RUST_PEERS") == "sender" {
		before, after = after, before
	}
	old := active.peers[0]
	actual, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", old.Process.Pid))
	if err != nil || actual != before || before == after {
		return fmt.Errorf("unexpected History %s want %s: %v", actual, before, err)
	}
	if err := old.Process.Kill(); err != nil {
		return err
	}
	active.peers[0] = nil
	if err := old.Wait(); err == nil || old.ProcessState == nil || old.ProcessState.Success() {
		return fmt.Errorf("History did not crash")
	}
	if root, err := source.sql(ctx, query); err != nil || root != partial {
		return fmt.Errorf("partial root changed at crash: %v", err)
	}
	meta, err := source.sql(ctx, strings.Replace(query, "n.data", "n.metadata", 1))
	data, decodeErr := hex.DecodeString(meta)
	var node persistence.ChasmNodeMetadata
	if err != nil || decodeErr != nil || proto.Unmarshal(data, &node) != nil {
		return fmt.Errorf("invalid retry metadata: %v", err)
	}
	tasks := node.GetComponentAttributes().GetPureTasks()
	var backoff mutation.ApplyPeerBackoffTask
	if len(tasks) != 1 || tasks[0].GetTypeId() != chasm.GenerateTypeID("namespacereplication.apply_peer_backoff") || proto.Unmarshal(tasks[0].GetData().GetData(), &backoff) != nil || backoff.TargetCell != "standby" || backoff.Attempt != 1 {
		return fmt.Errorf("unexpected peer timer %v", tasks)
	}
	rows, err := source.sql(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM timer_tasks WHERE position(convert_to('%s','UTF8') IN data)>0", business))
	if err != nil {
		return err
	}
	count := 0
	for _, row := range strings.Fields(rows) {
		raw, err := hex.DecodeString(row)
		var timer persistence.TimerTaskInfo
		if err != nil || proto.Unmarshal(raw, &timer) != nil {
			return fmt.Errorf("invalid timer")
		}
		if timer.WorkflowId == business && timer.GetTaskType() == server.TASK_TYPE_CHASM_PURE && timer.GetChasmTaskInfo().GetArchetypeId() == chasm.NamespaceReplicationComponentID {
			count++
		}
	}
	if count != 1 {
		return fmt.Errorf("expected one durable pure timer, got %d", count)
	}
	next, err := active.launch(ctx, after, "history-cold", "history")
	if err != nil {
		return err
	}
	active.peers[0] = next
	actual, err = os.Readlink(fmt.Sprintf("/proc/%d/exe", next.Process.Pid))
	if err != nil || actual != after || next.Process.Pid == old.Process.Pid {
		return fmt.Errorf("unexpected replacement %s want %s: %v", actual, after, err)
	}
	fmt.Printf("cold namespace History %s pid=%d -> %s pid=%d partial=stable timers=%d\n", before, old.Process.Pid, after, next.Process.Pid, count)
	return nil
}
