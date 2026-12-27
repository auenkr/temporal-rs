package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/tqid"
	"google.golang.org/protobuf/proto"
)

func replaceGated(ctx context.Context, env *Env, query *wf.DescribeActivityExecutionRequest, to string, lostAck bool) error {
	dir := os.Getenv("UNSENT_GATE")
	if os.Getenv("GITHUB_ACTIONS") != "true" || !filepath.IsAbs(dir) {
		return fmt.Errorf("unsent gate requires disposable Actions fixture")
	}
	base := filepath.Join(dir, query.ActivityId)
	blocked := func(phase string) (*matching.AddActivityTaskRequest, error) {
		var data []byte
		if err := eventually(ctx, 20*time.Second, func() error {
			var err error
			data, err = os.ReadFile(base + phase)
			return err
		}); err != nil {
			return nil, fmt.Errorf("no %s dispatch: %w", phase, err)
		}
		var request matching.AddActivityTaskRequest
		var ref persistence.ChasmComponentRef
		if proto.Unmarshal(data, &request) != nil || proto.Unmarshal(request.GetComponentRef(), &ref) != nil ||
			request.GetStamp() != 1 || ref.GetBusinessId() != query.ActivityId ||
			ref.GetNamespaceId() == "" || ref.GetNamespaceId() != request.GetNamespaceId() || ref.GetRunId() != query.RunId ||
			ref.GetArchetypeId() != chasm.GenerateTypeID("activity.activity") || len(ref.GetComponentPath()) != 0 {
			return nil, fmt.Errorf("invalid %s dispatch %v", phase, &request)
		}
		partition, err := tqid.NormalPartitionFromRpcName(request.GetTaskQueue().GetName(), request.GetNamespaceId(), enumspb.TASK_QUEUE_TYPE_ACTIVITY)
		if err != nil || partition.TaskQueue().Name() != query.ActivityId {
			return nil, fmt.Errorf("wrong %s queue %q: %v", phase, request.GetTaskQueue().GetName(), err)
		}
		fmt.Printf("dispatch run=%s phase=%s rpc-queue=%q partition=%d\n", query.RunId, phase, request.GetTaskQueue().GetName(), partition.PartitionId())
		return &request, nil
	}
	original, err := blocked(".original")
	if err != nil {
		return err
	}
	backlog := 0
	var first matchingDelivery
	if lostAck {
		backlog = 1
		if _, err := blocked(".retry"); err != nil {
			return err
		}
		first, err = checkDeliveries(ctx, query, original.GetNamespaceId(), 1, first)
		if err != nil {
			return err
		}
	}
	transfer, err := gatedTransfer(ctx, query, original.GetNamespaceId(), "original", backlog)
	if err != nil {
		return err
	}
	if err := env.Cluster.StopService("history"); err != nil {
		return err
	}
	if _, err := os.Stat(base + ".replacement"); !os.IsNotExist(err) {
		return fmt.Errorf("replacement marker already present: %v", err)
	}
	if err := os.WriteFile(base+".stopped", nil, 0600); err != nil {
		return err
	}
	if err := env.Cluster.StartStoppedHistory(ctx, to); err != nil {
		return err
	}
	replacement, err := blocked(".replacement")
	if err != nil {
		return err
	}
	if replacement.GetNamespaceId() != original.GetNamespaceId() {
		return fmt.Errorf("replacement changed namespace")
	}
	again, err := gatedTransfer(ctx, query, original.GetNamespaceId(), "replacement", backlog)
	if err != nil {
		return err
	}
	if !proto.Equal(transfer, again) {
		return fmt.Errorf("transfer changed across swap: %v -> %v", transfer, again)
	}
	if lostAck {
		if _, err := checkDeliveries(ctx, query, original.GetNamespaceId(), 1, first); err != nil {
			return err
		}
	}
	fmt.Printf("dispatch run=%s transfer=%d replacement=blocked matching=%d\n", query.RunId, transfer.GetTaskId(), backlog)
	if err := os.WriteFile(base+".release", nil, 0600); err != nil {
		return err
	}
	if lostAck {
		if _, err := blocked(".replayed"); err != nil {
			return err
		}
		_, err := checkDeliveries(ctx, query, original.GetNamespaceId(), 2, first)
		return err
	}
	if err := wantStoredTask(ctx, query.ActivityId); err != nil {
		return fmt.Errorf("Matching after release: %w", err)
	}
	rows, err := chainSQL(ctx, query.ActivityId, `SELECT encode(data,'hex') FROM (
 SELECT task_queue_id,data FROM tasks UNION ALL SELECT task_queue_id,data FROM tasks_v2
) q WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0;`)
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(rows)
	var stored persistence.AllocatedTaskInfo
	var ref persistence.ChasmComponentRef
	if err != nil || proto.Unmarshal(data, &stored) != nil || proto.Unmarshal(stored.GetData().GetComponentRef(), &ref) != nil ||
		stored.GetData().GetStamp() != 1 || ref.GetRunId() != query.RunId || ref.GetBusinessId() != query.ActivityId || ref.GetNamespaceId() != original.GetNamespaceId() {
		return fmt.Errorf("unexpected Matching row after release: %v", &stored)
	}
	fmt.Printf("unsent run=%s released=true matching=1 task=%d\n", query.RunId, stored.GetTaskId())
	return nil
}

func gatedTransfer(ctx context.Context, query *wf.DescribeActivityExecutionRequest, namespace, phase string, backlog int) (*persistence.TransferTaskInfo, error) {
	rows, err := executionRows(ctx, namespace, query.ActivityId, query.RunId, `WITH nodes AS (
 SELECT shard_id,chasm_path,metadata FROM chasm_node_maps
 WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid)
), root AS (SELECT * FROM nodes WHERE octet_length(chasm_path)=0)
SELECT json_build_object(
 'Priority',(SELECT count(*) FROM tasks WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0),
 'Fair',(SELECT count(*) FROM tasks_v2 WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0),
 'Nodes',(SELECT count(*) FROM nodes),
 'Root',(SELECT encode(metadata,'hex') FROM root),
 'Transfers',(SELECT json_agg(encode(data,'hex')) FROM transfer_tasks WHERE shard_id IN (SELECT shard_id FROM root)),
 'Timers',(SELECT count(*) FROM timer_tasks WHERE position(convert_to(:'wid','UTF8') IN data)>0));`)
	if err != nil {
		return nil, err
	}
	var snapshot struct {
		Priority, Fair, Nodes, Timers int
		Root                          string
		Transfers                     []string
	}
	if err := json.Unmarshal([]byte(rows), &snapshot); err != nil {
		return nil, fmt.Errorf("decode %s transfer observation: %w", phase, err)
	}
	fmt.Printf("dispatch phase=%s run=%s matching-priority=%d matching-fair=%d nodes=%d root=%t shard-transfers=%d timers=%d\n",
		phase, query.RunId, snapshot.Priority, snapshot.Fair, snapshot.Nodes, snapshot.Root != "", len(snapshot.Transfers), snapshot.Timers)
	if snapshot.Priority+snapshot.Fair != backlog {
		return nil, fmt.Errorf("%s expected %d before release: priority=%d fair=%d", phase, backlog, snapshot.Priority, snapshot.Fair)
	}
	var root persistence.ChasmNodeMetadata
	metadata, err := hex.DecodeString(snapshot.Root)
	if err != nil || len(metadata) == 0 || proto.Unmarshal(metadata, &root) != nil {
		return nil, fmt.Errorf("%s missing or invalid root for %s, nodes=%d", phase, query.RunId, snapshot.Nodes)
	}
	var found *persistence.TransferTaskInfo
	for _, encoded := range snapshot.Transfers {
		var task persistence.TransferTaskInfo
		data, err := hex.DecodeString(encoded)
		if err != nil || proto.Unmarshal(data, &task) != nil {
			return nil, fmt.Errorf("invalid %s transfer record", phase)
		}
		if task.GetNamespaceId() != namespace || task.GetWorkflowId() != query.ActivityId || task.GetRunId() != query.RunId {
			continue
		}
		info := task.GetChasmTaskInfo()
		fmt.Printf("unsent phase=%s transfer=%d type=%v chasm=%d\n", phase, task.GetTaskId(), task.GetTaskType(), info.GetTypeId())
		if task.GetTaskType() != enums.TASK_TYPE_CHASM || info.GetTypeId() != chasm.GenerateTypeID("activity.dispatch") {
			continue
		}
		var payload activitypb.ActivityDispatchTask
		if found != nil || task.GetTaskId() <= 0 ||
			info.GetArchetypeId() != chasm.GenerateTypeID("activity.activity") || len(info.GetPath()) != 0 || info.GetTaskVersionedTransition() == nil ||
			!proto.Equal(info.GetComponentInitialVersionedTransition(), root.GetInitialVersionedTransition()) ||
			proto.Unmarshal(info.GetData().GetData(), &payload) != nil || payload.GetStamp() != 1 {
			return nil, fmt.Errorf("unexpected activity transfer %v", &task)
		}
		for _, logical := range root.GetComponentAttributes().GetSideEffectTasks() {
			if logical.GetTypeId() == info.GetTypeId() && logical.GetDestination() == "" && proto.Equal(logical.GetData(), info.GetData()) &&
				proto.Equal(logical.GetVersionedTransition(), info.GetTaskVersionedTransition()) && logical.GetVersionedTransitionOffset() == info.GetTaskVersionedTransitionOffset() {
				if found != nil {
					return nil, fmt.Errorf("duplicate logical dispatch for %s", query.RunId)
				}
				found = &task
			}
		}
	}
	if found == nil {
		return nil, fmt.Errorf("%s no paired physical and logical activity.dispatch for %s: shard transfers=%d logical tasks=%d timers=%d", phase, query.RunId, len(snapshot.Transfers), len(root.GetComponentAttributes().GetSideEffectTasks()), snapshot.Timers)
	}
	return found, nil
}
