package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	wf "go.temporal.io/api/workflowservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"google.golang.org/protobuf/proto"
)

func replaceUnsent(ctx context.Context, env *Env, query *wf.DescribeActivityExecutionRequest, to string) error {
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
			request.GetStamp() != 1 || request.GetTaskQueue().GetName() != query.ActivityId || ref.GetBusinessId() != query.ActivityId ||
			ref.GetNamespaceId() == "" || ref.GetNamespaceId() != request.GetNamespaceId() || ref.GetRunId() != query.RunId ||
			ref.GetArchetypeId() != chasm.GenerateTypeID("activity.activity") || len(ref.GetComponentPath()) != 0 {
			return nil, fmt.Errorf("invalid %s dispatch %v", phase, &request)
		}
		return &request, nil
	}
	original, err := blocked(".original")
	if err != nil {
		return err
	}
	transfer, err := unsentTransfer(ctx, query, original.GetNamespaceId())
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
	again, err := unsentTransfer(ctx, query, original.GetNamespaceId())
	if err != nil {
		return err
	}
	if !proto.Equal(transfer, again) {
		return fmt.Errorf("transfer changed across swap: %v -> %v", transfer, again)
	}
	fmt.Printf("unsent run=%s transfer=%d original=blocked replacement=blocked matching=0\n", query.RunId, transfer.GetTaskId())
	if err := os.WriteFile(base+".release", nil, 0600); err != nil {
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

func unsentTransfer(ctx context.Context, query *wf.DescribeActivityExecutionRequest, namespace string) (*persistence.TransferTaskInfo, error) {
	rows, err := executionRows(ctx, namespace, query.ActivityId, query.RunId, `SELECT encode(t.data,'hex'),encode(c.metadata,'hex'),
 (SELECT count(*) FROM tasks WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0)
 + (SELECT count(*) FROM tasks_v2 WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0)
 FROM transfer_tasks t JOIN chasm_node_maps c USING(shard_id)
 WHERE c.namespace_id=uuid_send(:'ns'::uuid) AND c.workflow_id=:'wid' AND c.run_id=uuid_send(:'rid'::uuid)
 AND octet_length(c.chasm_path)=0 AND position(convert_to(:'wid','UTF8') IN t.data)>0;`)
	if err != nil {
		return nil, err
	}
	var found *persistence.TransferTaskInfo
	for _, line := range strings.Split(rows, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 || fields[2] != "0" {
			return nil, fmt.Errorf("missing transfer or nonempty Matching backlog for %s", query.RunId)
		}
		var task persistence.TransferTaskInfo
		var root persistence.ChasmNodeMetadata
		for index, message := range []proto.Message{&task, &root} {
			data, err := hex.DecodeString(fields[index])
			if err != nil || proto.Unmarshal(data, message) != nil {
				return nil, fmt.Errorf("invalid transfer metadata at %d", index)
			}
		}
		info := task.GetChasmTaskInfo()
		if task.GetTaskType() != enums.TASK_TYPE_CHASM || info.GetTypeId() != chasm.GenerateTypeID("activity.dispatch") {
			continue
		}
		var payload activitypb.ActivityDispatchTask
		if found != nil || task.GetTaskId() <= 0 || task.GetNamespaceId() != namespace || task.GetWorkflowId() != query.ActivityId || task.GetRunId() != query.RunId ||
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
		return nil, fmt.Errorf("no paired physical and logical activity.dispatch for %s", query.RunId)
	}
	return found, nil
}
