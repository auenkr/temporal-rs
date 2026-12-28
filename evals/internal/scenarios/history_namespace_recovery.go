package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	mutation "go.temporal.io/server/chasm/lib/namespacereplication/gen/namespacereplicationpb/v1"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func recoverNamespaceMutation(ctx context.Context, env *Env, req *mutationReq, target string, version func() (int64, error)) error {
	id := req.NamespaceId
	before, err := version()
	if err != nil {
		return err
	}
	req.Mutation.ExpectedVersion = before
	_, err = chainSQL(ctx, id, `CREATE OR REPLACE FUNCTION eval_unresolved_write() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'INSERT' THEN
    RAISE EXCEPTION 'disposable unresolved create' USING ERRCODE='23505';
  END IF;
  RAISE EXCEPTION 'disposable unresolved update';
END $$;
CREATE TRIGGER eval_unresolved BEFORE INSERT OR UPDATE ON namespaces FOR EACH ROW
WHEN (NEW.id=uuid_send(:'wid'::uuid)) EXECUTE FUNCTION eval_unresolved_write();`)
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	client := mutation.NewNamespaceReplicationServiceClient(conn)
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := client.TriggerNamespaceMutation(call, req)
			done <- err
		}()
	}
	root := func() (*mutation.NamespaceMutationState, string, error) {
		row, err := chainSQL(ctx, req.BusinessId, fmt.Sprintf(`SELECT encode(n.data,'hex') FROM chasm_node_maps n
JOIN current_chasm_executions e USING (shard_id,namespace_id,run_id)
WHERE namespace_id=uuid_send('%s'::uuid) AND n.workflow_id=:'wid' AND e.business_id=n.workflow_id
AND e.archetype_id=%d AND octet_length(n.chasm_path)=0`, primitives.SystemNamespaceID, chasm.NamespaceReplicationComponentID))
		var state mutation.NamespaceMutationState
		data, decodeErr := hex.DecodeString(row)
		if err != nil || decodeErr != nil || row == "" || proto.Unmarshal(data, &state) != nil || !proto.Equal(state.Mutation, req.Mutation) {
			return nil, "", fmt.Errorf("missing mutation root: %v", err)
		}
		return &state, row, nil
	}
	var pending *mutation.LocalApplyStatus
	var snapshot string
	if err := eventually(ctx, 35*time.Second, func() error {
		state, row, err := root()
		local := state.GetLocalApply()
		if err != nil || state.GetStatus() != mutation.COMPONENT_STATUS_RUNNING || local.GetOutcome() != mutation.LOCAL_APPLY_OUTCOME_PENDING || local.GetAttemptCount() < 2 || local.GetFirstAttemptAt() == nil || local.GetLastAttemptAt() == nil || local.GetLastFailure() == nil {
			return fmt.Errorf("waiting for durable backoff: %v %v", state, err)
		}
		pending, snapshot = local, row
		return nil
	}); err != nil {
		return err
	}
	select {
	case err := <-done:
		return fmt.Errorf("trigger returned while unresolved: %v", err)
	default:
	}
	pids := env.Cluster.PIDs()
	if err := env.Cluster.CrashService("history"); err != nil {
		return err
	}
	cancel()
	for range 2 {
		if err := <-done; err == nil {
			return fmt.Errorf("interrupted call reported success")
		}
	}
	if rows, err := chainSQL(ctx, req.BusinessId, "SELECT count(*) FROM chasm_node_maps WHERE workflow_id=:'wid' AND octet_length(chasm_path)=0"); err != nil || rows != "1" {
		return fmt.Errorf("duplicate execution count=%s: %v", rows, err)
	}
	if _, row, err := root(); err != nil || row != snapshot {
		return fmt.Errorf("pending mutation changed at shutdown: %v", err)
	}
	timers, err := chainSQL(ctx, req.BusinessId, "SELECT encode(data,'hex') FROM timer_tasks WHERE position(convert_to(:'wid','UTF8') IN data)>0")
	if err != nil {
		return err
	}
	count := 0
	for _, value := range strings.Fields(timers) {
		data, err := hex.DecodeString(value)
		var timer persistence.TimerTaskInfo
		if err != nil || proto.Unmarshal(data, &timer) != nil {
			return fmt.Errorf("invalid stored timer")
		}
		info := timer.GetChasmTaskInfo()
		if info.GetTypeId() != chasm.GenerateTypeID("namespacereplication.apply_local") || timer.WorkflowId != req.BusinessId {
			continue
		}
		var apply mutation.ApplyLocalTask
		if err := proto.Unmarshal(info.GetData().GetData(), &apply); err != nil {
			return err
		}
		if apply.Attempt == pending.AttemptCount {
			count++
			delay := time.Second << (apply.Attempt - 1)
			due := pending.LastAttemptAt.AsTime().Add(delay)
			if drift := timer.VisibilityTime.AsTime().Sub(due); drift < 0 || drift > time.Millisecond {
				return fmt.Errorf("retry deadline drift %v", drift)
			}
		}
	}
	if count != 1 {
		return fmt.Errorf("expected one current retry timer, got %d", count)
	}
	if current, err := version(); err != nil || current != before {
		return fmt.Errorf("metadata changed under fault: %v", err)
	}
	if _, err := chainSQL(ctx, id, "DROP TRIGGER eval_unresolved ON namespaces"); err != nil {
		return err
	}
	if err := env.Cluster.StartStoppedHistory(ctx, target); err != nil {
		return err
	}
	after := env.Cluster.PIDs()
	for _, peer := range []string{"frontend", "matching", "worker"} {
		if pids[peer] <= 0 || pids[peer] != after[peer] {
			return fmt.Errorf("changed peer %s", peer)
		}
	}
	if pids["history"] == after["history"] {
		return fmt.Errorf("unchanged History PID")
	}
	var committed string
	if err := eventually(ctx, 35*time.Second, func() error {
		state, row, err := root()
		local := state.GetLocalApply()
		if err != nil || state.GetStatus() != mutation.COMPONENT_STATUS_COMPLETED || local.GetOutcome() != mutation.LOCAL_APPLY_OUTCOME_COMMITTED || local.GetResolvedAt() == nil || local.GetAttemptCount() != pending.AttemptCount || !proto.Equal(local.GetFirstAttemptAt(), pending.FirstAttemptAt) || !proto.Equal(local.GetLastAttemptAt(), pending.LastAttemptAt) || !proto.Equal(local.GetLastFailure(), pending.LastFailure) {
			return fmt.Errorf("autonomous resolution: %v %v", state, err)
		}
		committed = row
		return nil
	}); err != nil {
		return err
	}
	check := func() error {
		current, err := version()
		if err != nil || current != before+1 {
			return fmt.Errorf("expected one metadata commit: %d -> %d: %v", before, current, err)
		}
		row, err := chainSQL(ctx, id, "SELECT encode(data,'hex') FROM namespaces WHERE id=uuid_send(:'wid'::uuid) AND is_global")
		data, decodeErr := hex.DecodeString(row)
		var detail persistence.NamespaceDetail
		if err != nil || decodeErr != nil || proto.Unmarshal(data, &detail) != nil || !proto.Equal(req.Mutation.NamespaceDetail, &detail) {
			return fmt.Errorf("missing committed namespace: %v", err)
		}
		return nil
	}
	if err := check(); err != nil {
		return err
	}
	reply, err := client.TriggerNamespaceMutation(ctx, req)
	if err != nil || !proto.Equal(reply, &mutation.TriggerNamespaceMutationResponse{}) {
		return fmt.Errorf("duplicate trigger: %v", err)
	}
	if _, row, err := root(); err != nil || row != committed {
		return fmt.Errorf("duplicate changed root: %v", err)
	}
	if err := check(); err != nil {
		return err
	}
	fmt.Printf("mutation recovery target=%s pending-attempt=%d\n", target, pending.AttemptCount)
	fmt.Printf("mutation probe %s persisted-backoff autonomous=committed delta=1 replay=stable\n", req.Mutation.Operation)
	return nil
}
