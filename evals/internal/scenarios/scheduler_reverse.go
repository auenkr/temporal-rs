package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"

	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"google.golang.org/protobuf/proto"
)

func SchedulerReverse(original string) Scenario {
	return schedulerScenario(original, "scheduler_reverse")
}

func SchedulerPredispatch(original string) Scenario {
	return schedulerScenario(original, "scheduler_predispatch")
}

type schedulerTask interface {
	proto.Message
	GetChasmTaskInfo() *persistencepb.ChasmTaskInfo
	GetTaskType() enumsspb.TaskType
	GetNamespaceId() string
	GetWorkflowId() string
	GetRunId() string
	GetTaskId() int64
}

// Queue rows may outlive completed tasks. Require the matching live logical
// task as well as the physical task, including its transition offset.
func pendingSchedulerTask(ctx context.Context, ns, id string, transfer bool) error {
	_, err := readPendingSchedulerTask(ctx, ns, id, transfer)
	return err
}

func readPendingSchedulerTask(ctx context.Context, ns, id string, transfer bool) (schedulerTask, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-F", "|", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	query := `SELECT encode(t.data,'hex'),encode(c.metadata,'hex'),encode(c.run_id,'hex') FROM transfer_tasks t JOIN chasm_node_maps c USING(shard_id) WHERE c.namespace_id=uuid_send(:'ns'::uuid) AND c.workflow_id=:'wid' AND c.chasm_path=convert_to('Invoker','UTF8') AND position(convert_to(:'wid','UTF8') IN t.data)>0;`
	destination := ""
	if !transfer {
		query = strings.Replace(query, "transfer_tasks", "history_immediate_tasks", 1)
		query = strings.Replace(query, "WHERE", "WHERE t.category_id=7 AND", 1)
		destination = "http://127.0.0.1:7233"
	}
	cmd.Stdin = strings.NewReader(query)
	data, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("transfer inspection: %w %s", err, data)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		fields := strings.Split(line, "|")
		if len(fields) != 3 {
			continue
		}
		var task schedulerTask = &persistencepb.TransferTaskInfo{}
		if !transfer {
			task = &persistencepb.OutboundTaskInfo{}
		}
		var node persistencepb.ChasmNodeMetadata
		for n, m := range []proto.Message{task, &node} {
			raw, err := hex.DecodeString(fields[n])
			if err != nil {
				return nil, err
			}
			if err := proto.Unmarshal(raw, m); err != nil {
				return nil, err
			}
		}
		if outbound, ok := task.(*persistencepb.OutboundTaskInfo); ok && outbound.Destination != destination {
			continue
		}
		info := task.GetChasmTaskInfo()
		if task.GetTaskType() != enumsspb.TASK_TYPE_CHASM || task.GetNamespaceId() != ns || task.GetWorkflowId() != id || strings.ReplaceAll(task.GetRunId(), "-", "") != fields[2] || info.GetTypeId() != chasm.GenerateTypeID("scheduler.execute") || info.ArchetypeId != chasm.GenerateTypeID("scheduler.scheduler") || len(info.Path) != 1 || info.Path[0] != "Invoker" || info.TaskVersionedTransition == nil || !proto.Equal(info.ComponentInitialVersionedTransition, node.InitialVersionedTransition) {
			continue
		}
		for _, logical := range node.GetComponentAttributes().GetSideEffectTasks() {
			if logical.TypeId == info.TypeId && logical.Destination == destination && proto.Equal(logical.VersionedTransition, info.TaskVersionedTransition) && logical.VersionedTransitionOffset == info.TaskVersionedTransitionOffset {
				fmt.Printf("verified pending scheduler task=%d destination=%q schedule=%s run=%s\n", task.GetTaskId(), destination, id, task.GetRunId())
				return task, nil
			}
		}
	}
	return nil, fmt.Errorf("no matching pending scheduler.execute task for %s", id)
}

func checkRetiredTransfer(ctx context.Context, task schedulerTask) error {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+task.GetNamespaceId(), "-v", "wid="+task.GetWorkflowId(), "-v", "rid="+task.GetRunId())
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT encode(metadata,'hex') FROM chasm_node_maps WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid) AND chasm_path=convert_to('Invoker','UTF8');`)
	data, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("retired transfer inspection: %w %s", err, data)
	}
	raw, err := hex.DecodeString(strings.TrimSpace(string(data)))
	if err != nil {
		return err
	}
	var node persistencepb.ChasmNodeMetadata
	if err := proto.Unmarshal(raw, &node); err != nil {
		return err
	}
	info := task.GetChasmTaskInfo()
	if node.GetComponentAttributes() == nil || !proto.Equal(node.InitialVersionedTransition, info.ComponentInitialVersionedTransition) {
		return fmt.Errorf("missing or replaced Invoker after task %d", task.GetTaskId())
	}
	for _, logical := range node.GetComponentAttributes().GetSideEffectTasks() {
		if logical.TypeId == info.TypeId {
			return fmt.Errorf("live scheduler.execute after acknowledgment of %d: %v", task.GetTaskId(), logical)
		}
	}
	return nil
}
