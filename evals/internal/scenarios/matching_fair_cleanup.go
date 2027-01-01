package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Fair deletion is ordered by pass first. A new lease's larger task IDs
// alone do not tell us whether a row is inside a deletion range.
type cleanupLevel struct{ pass, id int64 }

func (l cleanupLevel) less(other cleanupLevel) bool {
	return l.pass < other.pass || l.pass == other.pass && l.id < other.id
}

type fairCleanup struct {
	keys   map[string]string
	levels map[string]cleanupLevel
	ack    cleanupLevel
	first  cleanupLevel
	last   cleanupLevel
	cut    cleanupLevel
}

func (b *reconnectBatch) startFair(ctx context.Context, id string) error {
	key := []string{"amber", "blue", "cyan"}[len(b.runs)%3]
	res, err := b.env.Client.WorkflowService().StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
		Namespace: b.env.Namespace, WorkflowId: id, RequestId: uuid.NewString(),
		WorkflowType: &common.WorkflowType{Name: "completeWorkflow"}, TaskQueue: &tq.TaskQueue{Name: b.queue},
		WorkflowExecutionTimeout: durationpb.New(5 * time.Minute), WorkflowTaskTimeout: durationpb.New(lostTaskTimeout),
		Priority: &common.Priority{FairnessKey: key, FairnessWeight: 1},
	})
	if err != nil {
		return err
	}
	b.fair.keys[id] = key
	b.runs = append(b.runs, b.env.Client.GetWorkflow(ctx, id, res.RunId))
	return nil
}

func (f *fairCleanup) checkAck(phase string, info *persistence.TaskQueueInfo) error {
	var ack cleanupLevel
	if len(info.Subqueues) > 0 {
		level := info.Subqueues[0].GetFairAckLevel()
		ack = cleanupLevel{level.GetTaskPass(), level.GetTaskId()}
	}
	fmt.Printf("fair checkpoint phase=%s ack=%v max=%v\n", phase, ack, f.last)
	if ack.less(f.ack) || f.last.less(ack) {
		return fmt.Errorf("invalid fair checkpoint %v previous %v maximum %v", ack, f.ack, f.last)
	}
	if phase == "stopped" || phase == "restarted" {
		if ack != f.last {
			return fmt.Errorf("%s ack %v does not cover last level %v", phase, ack, f.last)
		}
	} else if !ack.less(f.first) {
		return fmt.Errorf("%s fair ack %v crossed pending %v", phase, ack, f.first)
	}
	f.ack = ack
	return nil
}

func (b *reconnectBatch) fairSnapshot(ctx context.Context, pending map[string]client.WorkflowRun) (int, int64, error) {
	rows, err := chainSQL(ctx, b.queue, `SELECT encode(task_queue_id,'hex'),task_id,encode(data,'hex'),store,pass FROM (
 SELECT task_queue_id,task_id,data,'fair' AS store,pass FROM tasks_v2 UNION ALL
 SELECT task_queue_id,task_id,data,'priority',0 FROM tasks
 ) t WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0 ORDER BY pass,task_id;`)
	if err != nil {
		return 0, 0, err
	}
	f := b.fair
	key := strings.ReplaceAll(b.ns, "-", "") + hex.EncodeToString([]byte(b.queue)) + "01"
	original := make(map[string]bool)
	for _, run := range b.runs[:batchTasks] {
		original[run.GetID()] = true
	}
	seen := make(map[string]bool)
	refillKeys := make(map[string]bool)
	var first, lowest, last cleanupLevel
	old := 0
	for _, row := range strings.Fields(rows) {
		parts := strings.Split(row, "|")
		if len(parts) != 5 || parts[0] != key || parts[3] != "fair" {
			return 0, 0, fmt.Errorf("expected only root tasks_v2 rows for %s", b.queue)
		}
		data, err := hex.DecodeString(parts[2])
		var task persistence.AllocatedTaskInfo
		if err != nil || proto.Unmarshal(data, &task) != nil || task.TaskPass <= 0 || task.TaskId <= 0 || fmt.Sprint(task.TaskPass) != parts[4] || fmt.Sprint(task.TaskId) != parts[1] {
			return 0, 0, fmt.Errorf("invalid fair storage level %s/%s", parts[4], parts[1])
		}
		level := cleanupLevel{task.TaskPass, task.TaskId}
		id := task.GetData().GetWorkflowId()
		want := f.keys[id]
		if !last.less(level) || !f.cut.less(level) || seen[id] || want == "" || task.Data.GetPriority().GetFairnessKey() != want || task.Data.NamespaceId != b.ns {
			return 0, 0, fmt.Errorf("unexpected fair row %v workflow=%s key=%q want=%q", level, dispatchKey(id), task.GetData().GetPriority().GetFairnessKey(), want)
		}
		if lowest.id == 0 {
			lowest = level
		}
		last = level
		seen[id] = true
		stored := strings.Join(parts[:4], "|")
		known := b.cleanup.known[id]
		run := pending[id]
		if known != "" && known != stored || known == "" && (run == nil || run.GetRunID() != task.Data.RunId || !f.ack.less(level)) {
			return 0, 0, fmt.Errorf("changed or unexpected fair task %v", level)
		}
		b.cleanup.known[id] = stored
		f.levels[id] = level
		if run != nil && first.id == 0 {
			first = level
		}
		if original[id] {
			old++
		} else {
			refillKeys[want] = true
		}
	}
	// Deletions must remove a contiguous prefix of completed levels. A
	// missing pending row or a hole above any retained level fails at once.
	for id, level := range f.levels {
		if seen[id] {
			continue
		}
		if pending[id] != nil || !level.less(lowest) {
			return 0, 0, fmt.Errorf("fair deletion crossed pending or retained work at %v, lowest retained %v", level, lowest)
		}
		if f.cut.less(level) {
			f.cut = level
		}
	}
	for id := range pending {
		if !seen[id] {
			return 0, 0, errPendingDispatch
		}
	}
	if len(pending) == batchPollers+refillTasks && len(refillKeys) != 3 {
		return 0, 0, fmt.Errorf("missing refill keys %v", refillKeys)
	}
	if f.last.less(last) {
		f.last = last
	}
	f.first = first
	b.cleanup.lastID = f.last.id
	fmt.Printf("fair SQL tasks_v2=%d original=%d refill=%d cut=%v first_pending=%v max=%v\n", len(seen), old, len(seen)-old, f.cut, first, f.last)
	return old, first.id, nil
}
