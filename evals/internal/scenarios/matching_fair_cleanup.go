package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"sort"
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
	eviction *counterEviction
	weighted bool
	restore  bool
	restored map[string]int64
	keys     map[string]string
	levels   map[string]cleanupLevel
	ack      cleanupLevel
	first    cleanupLevel
	last     cleanupLevel
	cut      cleanupLevel
}

func (f *fairCleanup) weight(key string) float32 {
	if key == liveKey {
		return 0.125
	}
	if f.eviction != nil && f.eviction.overload && key == "fresh" {
		// Use the other probe weight in each trial.
		if f.eviction.victim == "tie-036" {
			return 2
		}
		return 4
	}
	if f.eviction != nil && f.eviction.victim != "" && key == f.eviction.victim {
		if key == "tie-036" {
			return 4
		}
		return 2
	}
	if f.eviction != nil && key == "promoted" {
		return 0.5
	}
	if f.weighted {
		switch key {
		case "blue":
			return 2
		case "cyan":
			return 4
		}
	}
	return 1
}

func (b *reconnectBatch) startFair(ctx context.Context, id string) error {
	key := []string{"amber", "blue", "cyan"}[len(b.runs)%3]
	if b.fair.eviction != nil {
		key = b.fair.eviction.key(len(b.runs))
	} else if b.fair.restore && len(b.runs) >= batchTasks+3 {
		key = "delta" // new key with the same weight as amber
	}
	run, err := b.submitFair(ctx, id, key)
	if err != nil {
		return err
	}
	b.fair.keys[id] = key
	b.runs = append(b.runs, run)
	if b.streaming() && len(b.runs) > b.initialCount()+b.refillCount() {
		return nil
	}
	if b.fair.eviction != nil && (len(b.runs) >= counterLimit || b.streaming() && (len(b.runs) == 1 || len(b.runs) == counterLimit-1)) {
		return b.waitForEvictionWrite(ctx, id)
	}
	return nil
}

func (b *reconnectBatch) submitFair(ctx context.Context, id, key string) (client.WorkflowRun, error) {
	res, err := b.env.Client.WorkflowService().StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
		Namespace: b.env.Namespace, WorkflowId: id, RequestId: uuid.NewString(),
		WorkflowType: &common.WorkflowType{Name: "completeWorkflow"}, TaskQueue: &tq.TaskQueue{Name: b.queue},
		WorkflowExecutionTimeout: durationpb.New(5 * time.Minute), WorkflowTaskTimeout: durationpb.New(lostTaskTimeout),
		Priority: &common.Priority{FairnessKey: key, FairnessWeight: b.fair.weight(key)},
	})
	if err != nil {
		return nil, err
	}
	return b.env.Client.GetWorkflow(ctx, id, res.RunId), nil
}

func (f *fairCleanup) checkAck(phase string, info *persistence.TaskQueueInfo) error {
	var ack cleanupLevel
	if len(info.Subqueues) > 0 {
		level := info.Subqueues[0].GetFairAckLevel()
		ack = cleanupLevel{level.GetTaskPass(), level.GetTaskId()}
		if phase == "rejoined" {
			f.restored = make(map[string]int64)
			for _, entry := range info.Subqueues[0].GetTopKFairnessCounts() {
				f.restored[entry.Key] = entry.Count
			}
		}
	}
	if f.restore && (phase == "departed" || phase == "rejoined") {
		if len(info.Subqueues) == 0 {
			return fmt.Errorf("%s missing fair subqueue", phase)
		}
		want := make(map[string]int64)
		for id, level := range f.levels {
			key := f.keys[id]
			want[key] = max(want[key], level.pass)
		}
		entries := info.Subqueues[0].GetTopKFairnessCounts()
		got := make(map[string]int64)
		for _, entry := range entries {
			got[entry.Key] = entry.Count
		}
		if f.eviction != nil {
			if err := f.eviction.verify(phase, len(entries), got, want, ack); err != nil {
				return err
			}
		} else if len(entries) != 3 || !maps.Equal(got, want) || ack != (cleanupLevel{}) {
			return fmt.Errorf("%s expected three persisted counters %v at zero ack, got %v ack=%v", phase, want, entries, ack)
		}
		fmt.Printf("fair persisted phase=%s counters=%v\n", phase, got)
	}
	if phase == "late-stop" || phase == "late-rejoin" {
		if err := f.checkLateCheckpoint(phase, info, ack); err != nil {
			return err
		}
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
	for _, run := range b.runs[:b.initialCount()] {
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
		if f.weighted && task.GetData().GetPriority().GetFairnessWeight() != f.weight(want) {
			return 0, 0, fmt.Errorf("fair weight mismatch for %s at %v", want, level)
		}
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
	keyCount := 3
	if b.streaming() && f.eviction.late != nil {
		keyCount = 2
	} else if f.restore && (f.eviction == nil || !f.eviction.load) {
		keyCount = 4
	}
	// The drain crosses the same pending count again after overload.
	refilled := len(pending) == b.initialCount()-refillAfter+b.refillCount() && len(b.runs) == b.initialCount()+b.refillCount()
	if refilled && len(refillKeys) != keyCount {
		return 0, 0, fmt.Errorf("missing refill keys %v", refillKeys)
	}
	if f.weighted && (len(pending) == b.initialCount() && len(b.runs) == b.initialCount() || refilled) {
		if err := b.checkWeightedPasses(pending); err != nil {
			return 0, 0, err
		}
	}
	if f.last.less(last) {
		f.last = last
	}
	f.first = first
	b.cleanup.lastID = f.last.id
	fmt.Printf("fair SQL tasks_v2=%d original=%d refill=%d cut=%v first_pending=%v max=%v\n", len(seen), old, len(seen)-old, f.cut, first, f.last)
	return old, first.id, nil
}

// Replay pinned Go fairTaskWriter.pickPasses and mapCounter.GetPass in
// allocation order. Workflow submission order can differ from SQL task IDs.
func (b *reconnectBatch) checkWeightedPasses(pending map[string]client.WorkflowRun) error {
	f := b.fair
	order := append([]client.WorkflowRun(nil), b.runs...)
	sort.Slice(order, func(i, j int) bool { return f.levels[order[i].GetID()].id < f.levels[order[j].GetID()].id })
	if f.eviction != nil {
		return f.checkEvictionPasses(order, pending)
	}
	counts := make(map[string]int64)
	var base, originalMax cleanupLevel
	refill := len(order) > batchTasks
	if refill {
		// The replacement starts from the completed prefix, even if the
		// periodic SQL checkpoint still shows the pre-handover ack.
		var firstOriginal cleanupLevel
		for _, run := range order[:batchTasks] {
			level := f.levels[run.GetID()]
			if pending[run.GetID()] != nil && (firstOriginal.id == 0 || level.less(firstOriginal)) {
				firstOriginal = level
			}
		}
		for _, run := range order[:batchTasks] {
			level := f.levels[run.GetID()]
			if originalMax.less(level) {
				originalMax = level
			}
			if level.less(firstOriginal) && base.less(level) {
				base = level
			}
		}
		for key, count := range f.restored {
			counts[key] = count
		}
		order = order[batchTasks:]
	}
	passes := make(map[string][]int64)
	interleaved := false
	for _, run := range order {
		id := run.GetID()
		level, key := f.levels[id], f.keys[id]
		stride := int64(1000 / f.weight(key))
		want := max(base.pass, counts[key]+stride)
		if pending[id] == nil || level.pass != want || !base.less(level) {
			return fmt.Errorf("weighted %s level=%v want pass=%d base=%v previous=%d", key, level, want, base, counts[key])
		}
		counts[key] = want
		passes[key] = append(passes[key], level.pass)
		interleaved = interleaved || level.less(originalMax)
	}
	if refill && !interleaved {
		return fmt.Errorf("refill did not exercise pass ordering below %v", originalMax)
	}
	if refill && f.restore {
		if len(passes["delta"]) != 2 || len(passes["amber"]) != 1 || passes["amber"][0] <= passes["delta"][0] {
			return fmt.Errorf("expected restored amber above fresh delta at equal weight: %v", passes)
		}
	}
	fmt.Printf("weighted refill=%t base=%v restored=%v passes=%v interleaved=%t\n", refill, base, f.restored, passes, interleaved)
	return nil
}
