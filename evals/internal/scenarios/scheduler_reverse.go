package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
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

// Read the unacknowledged physical row after the Invoker has retired the
// logical task. The queue reader, not the harness, must deliver it again.
func heldTransfer(ctx context.Context, original schedulerTask, taskID int64) (*persistencepb.TransferTaskInfo, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+original.GetNamespaceId(), "-v", "wid="+original.GetWorkflowId(), "-v", "rid="+original.GetRunId(), "-v", fmt.Sprintf("tid=%d", taskID))
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT encode(t.data,'hex') FROM transfer_tasks t JOIN chasm_node_maps c USING(shard_id) WHERE t.task_id=:'tid'::bigint AND c.namespace_id=uuid_send(:'ns'::uuid) AND c.workflow_id=:'wid' AND c.run_id=uuid_send(:'rid'::uuid) AND c.chasm_path=convert_to('Invoker','UTF8');`)
	data, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("held transfer: %w %s", err, data)
	}
	raw, err := hex.DecodeString(strings.TrimSpace(string(data)))
	if err != nil {
		return nil, err
	}
	var task persistencepb.TransferTaskInfo
	if err := proto.Unmarshal(raw, &task); err != nil {
		return nil, err
	}
	info := task.GetChasmTaskInfo()
	if task.GetTaskId() != taskID || task.GetNamespaceId() != original.GetNamespaceId() || task.GetRunId() != original.GetRunId() || task.GetWorkflowId() != original.GetWorkflowId() ||
		info.GetTypeId() != original.GetChasmTaskInfo().GetTypeId() || !proto.Equal(info.GetComponentInitialVersionedTransition(), original.GetChasmTaskInfo().GetComponentInitialVersionedTransition()) {
		return nil, fmt.Errorf("unexpected held transfer %v", &task)
	}
	return &task, nil
}

func replayRetiredTransfer(ctx context.Context, env *Env, owner string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, original schedulerTask, start *schedulespb.BufferedStart) error {
	ns, id, rid := original.GetNamespaceId(), original.GetWorkflowId(), original.GetRunId()
	var taskID int64
	if err := eventually(ctx, 10*time.Second, func() error {
		var err error
		taskID, err = env.Cluster.HeldSchedulerTask(rid)
		return err
	}); err != nil {
		return err
	}
	task, err := heldTransfer(ctx, original, taskID)
	if err != nil {
		return err
	}
	if owner == cluster.Rust && !proto.Equal(task, original) {
		return fmt.Errorf("held transfer differs from original Go task: %v", task)
	}
	_, before, err := schedulerRoot(ctx, ns, id, true)
	if err != nil {
		return err
	}
	if before.GetInfo().GetActionCount() != 1 || before.GetSchedule().GetState().GetRemainingActions() != 0 {
		return fmt.Errorf("unexpected committed schedule: %v", before)
	}
	old := env.Cluster.PIDs()["history"]
	env.Cluster.SchedulerQueueProbe = "replay:" + rid
	defer func() { env.Cluster.SchedulerQueueProbe = "" }()
	return run(owner, func(_ schedulerpb.SchedulerServiceClient) error {
		current := env.Cluster.PIDs()["history"]
		if current == old || current == 0 {
			return fmt.Errorf("expected a fresh History process, got %d", current)
		}
		if err := eventually(ctx, 35*time.Second, func() error {
			return env.Cluster.SchedulerQueueReplay(rid, start.RequestId, taskID)
		}); err != nil {
			return err
		}
		if err := checkRetiredTransfer(ctx, task); err != nil {
			return err
		}
		_, inv, _, err := schedulerCallbackRows(ctx, ns, id)
		if err != nil {
			return err
		}
		_, after, err := schedulerRoot(ctx, ns, id, true)
		if err != nil {
			return err
		}
		if len(inv.BufferedStarts) != 1 || !proto.Equal(inv.BufferedStarts[0], start) || !proto.Equal(before, after) {
			return fmt.Errorf("queue replay changed retired scheduler: %v %v", inv, after)
		}
		if err := singleSchedulerTarget(ctx, ns, id); err != nil {
			return err
		}
		fmt.Printf("scheduler queue redelivery owner=%s pid=%d->%d task=%d request=%s target=%s invokerAttempt=%d actions=1 remaining=0\n", owner, old, current, taskID, start.RequestId, start.RunId, start.Attempt)
		return nil
	})
}
