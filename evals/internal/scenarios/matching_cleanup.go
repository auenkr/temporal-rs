package scenarios

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

const (
	// The default 15s deletion interval is checked on acknowledgement.
	// Leave one final task to trigger a separate, uncontended deletion.
	cleanupPause = 16 * time.Second
	refillTasks  = batchPollers + 1
	refillAfter  = batchTasks - batchPollers
)

type cleanupProbe struct {
	known    map[string]string
	ack      int64
	lastID   int64
	oldCount int
}

func waitForGCInterval(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(cleanupPause):
		return nil
	}
}

func (b *reconnectBatch) checkAck(ctx context.Context, phase string, floor, ceiling int64) error {
	key := strings.ReplaceAll(b.ns, "-", "") + hex.EncodeToString([]byte(b.queue)) + "01"
	query := `SELECT encode(data,'hex') FROM task_queues WHERE task_queue_id=decode(:'wid','hex');`
	if b.fair != nil {
		query = `SELECT encode(data,'hex') FROM task_queues_v2 WHERE task_queue_id=decode(:'wid','hex');`
	}
	encoded, err := chainSQL(ctx, key, query)
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(encoded)
	var info persistence.TaskQueueInfo
	if err != nil || proto.Unmarshal(data, &info) != nil || info.NamespaceId != b.ns || info.Name != b.queue || info.TaskType != enums.TASK_QUEUE_TYPE_WORKFLOW {
		return fmt.Errorf("%s missing or invalid root queue checkpoint", phase)
	}
	if b.fair != nil {
		return b.fair.checkAck(phase, &info)
	}
	ack := info.AckLevel
	fmt.Printf("cleanup phase=%s ack=%d estimate=%d\n", phase, ack, info.ApproximateBacklogCount)
	if ack < b.cleanup.ack || ack < floor || ceiling > 0 && ack >= ceiling || len(info.Subqueues) > 0 && info.Subqueues[0].GetAckLevel() != ack {
		return fmt.Errorf("%s invalid ack %d previous=%d floor=%d exclusive upper=%d", phase, ack, b.cleanup.ack, floor, ceiling)
	}
	b.cleanup.ack = ack
	return nil
}

// Each snapshot must contain every pending row byte-for-byte once observed.
// Completed rows can linger until the next range deletion. Only missing new
// dispatches and an unfinished asynchronous deletion may be retried.
func (b *reconnectBatch) snapshot(ctx context.Context, pending map[string]client.WorkflowRun) (int, int64, error) {
	if b.fair != nil {
		return b.fairSnapshot(ctx, pending)
	}
	rows, err := matchingTaskRows(ctx, b.queue)
	if err != nil {
		return 0, 0, err
	}
	seen := make(map[string]bool)
	key := strings.ReplaceAll(b.ns, "-", "") + hex.EncodeToString([]byte(b.queue)) + "01"
	old := 0
	var last, firstPending int64
	for _, row := range strings.Fields(rows) {
		f := strings.Split(row, "|")
		if len(f) != 4 || f[0] != key || f[3] != "priority" {
			return 0, 0, errors.New("unexpected cleanup store or partition")
		}
		data, err := hex.DecodeString(f[2])
		var task persistence.AllocatedTaskInfo
		if err != nil || proto.Unmarshal(data, &task) != nil || fmt.Sprint(task.TaskId) != f[1] || task.TaskId <= last {
			return 0, 0, errors.New("invalid cleanup row or duplicate task ID")
		}
		last = task.TaskId
		id := task.GetData().GetWorkflowId()
		run := pending[id]
		known := b.cleanup.known[id]
		if seen[id] || known != "" && known != row || known == "" && (run == nil || task.Data.NamespaceId != b.ns || task.Data.RunId != run.GetRunID() || last <= batchTasks) {
			return 0, 0, fmt.Errorf("changed, foreign or duplicate row %s", dispatchKey(id))
		}
		seen[id] = true
		b.cleanup.known[id] = row
		if run != nil && firstPending == 0 {
			firstPending = last
		}
		if last <= batchTasks {
			old++
		}
	}
	missing := false
	for id := range pending {
		if !seen[id] {
			if b.cleanup.known[id] != "" {
				return 0, 0, fmt.Errorf("pending row deleted %s", dispatchKey(id))
			}
			missing = true
		}
	}
	if missing {
		return 0, 0, errPendingDispatch
	}
	b.cleanup.lastID = max(b.cleanup.lastID, last)
	return old, firstPending, nil
}

func (b *reconnectBatch) afterWave(ctx context.Context, wave int, pending map[string]client.WorkflowRun) error {
	const refillWave = refillAfter/batchPollers - 1
	if b.streaming() && wave > refillWave && wave <= refillWave+streamWaves {
		start := len(b.runs)
		if err := b.appendRuns(ctx, b.hotPerWave()); err != nil {
			return err
		}
		for _, run := range b.runs[start:] {
			pending[run.GetID()] = run
		}
	}
	if wave == refillWave {
		if err := waitForGCInterval(ctx); err != nil {
			return err
		}
		if err := b.appendRuns(ctx, b.refillCount()); err != nil {
			return err
		}
		for _, run := range b.runs[b.initialCount():] {
			pending[run.GetID()] = run
		}
	}
	if wave == refillWave+1 && b.fair == nil {
		for _, run := range b.runs[b.initialCount():] {
			if pending[run.GetID()] == nil {
				return errors.New("refill delivered before original FIFO backlog")
			}
		}
	}
	if len(pending) == 0 {
		return eventually(ctx, 5*time.Second, func() error {
			rows, err := matchingTaskRows(ctx, b.queue)
			if err != nil {
				return err
			}
			if rows != "" {
				return fmt.Errorf("%d physical rows remain after final ack", len(strings.Fields(rows)))
			}
			fmt.Printf("cleanup physical rows=0 last_id=%d\n", b.cleanup.lastID)
			return nil
		})
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		old, first, err := b.snapshot(ctx, pending)
		if err != nil && !errors.Is(err, errPendingDispatch) {
			return err
		}
		if err == nil && (wave != refillWave+1 || old < b.cleanup.oldCount) {
			if b.streaming() && wave > refillWave && wave <= refillWave+streamWaves {
				if err := b.checkStreamWrite(wave-refillWave, len(pending)); err != nil {
					return err
				}
				if b.fair.eviction.late != nil && wave-refillWave == lateWave {
					return b.insertAndReplace(ctx, pending)
				}
			}
			fmt.Printf("cleanup wave=%d original_rows=%d pending=%d first_pending=%d last_id=%d\n", wave, old, len(pending), first, b.cleanup.lastID)
			if wave == refillWave {
				b.cleanup.oldCount = old
				// SQL CreateTasks locks the lease but returns UpdatedMetadata=false.
				// Require durable progress at graceful stop, not on append.
				return b.checkAck(ctx, "refill", 0, first)
			}
			return b.checkAck(ctx, "wave", 0, first)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("cleanup wave %d old rows %d previous %d: %v", wave, old, b.cleanup.oldCount, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (b *reconnectBatch) checkFinalSQL(ctx context.Context, phase string) error {
	rows, err := matchingTaskRows(ctx, b.queue)
	if err != nil || rows != "" {
		return fmt.Errorf("%s expected no physical task rows: %v", phase, err)
	}
	return b.checkAck(ctx, phase, b.cleanup.lastID, 0)
}
