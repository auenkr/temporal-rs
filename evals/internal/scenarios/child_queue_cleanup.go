package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	enums "go.temporal.io/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

// ObserveChildCleanup runs after the timed scenario and PEERS window. Do not
// poll or unload the partition here. Its normal background work must suffice.
func (e *Env) ObserveChildCleanup(ctx context.Context, dir string) error {
	q := e.cleanup
	if q == nil {
		return fmt.Errorf("missing child task proof")
	}
	f, err := os.Create(filepath.Join(dir, "child-cleanup.jsonl"))
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	table, tasks, pass := "task_queues", "tasks", ""
	if q.store == "fair" {
		table, tasks, pass = "task_queues_v2", "tasks_v2", fmt.Sprintf(" AND pass=%d", q.pass)
	}
	// Read metadata and the original row together in one PostgreSQL snapshot.
	sql := fmt.Sprintf(`BEGIN READ ONLY;
SELECT encode(data,'hex'),(SELECT count(*) FROM %s WHERE task_queue_id=decode('%s','hex') AND task_id=%d%s)
FROM %s WHERE task_queue_id=decode(:'wid','hex');
COMMIT;`, tasks, q.key, q.task, pass, table)
	start := time.Now()
	level := childLevel{q.pass, q.task}
	stable := 0
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		row, err := chainSQL(ctx, q.base, sql)
		if err != nil {
			return err
		}
		metadata, count, ok := strings.Cut(row, "|")
		var queue persistence.TaskQueueInfo
		data, err := hex.DecodeString(metadata)
		if !ok || (count != "0" && count != "1") || err != nil || proto.Unmarshal(data, &queue) != nil ||
			queue.GetNamespaceId() != q.namespace || queue.GetName() != q.name || queue.GetTaskType() != enums.TASK_QUEUE_TYPE_WORKFLOW {
			return fmt.Errorf("unexpected cleanup metadata for %s (row bytes=%d)", q.name, len(row))
		}
		ack, err := q.ack(&queue)
		if err != nil {
			return err
		}
		elapsed := time.Since(start)
		if err := enc.Encode(map[string]any{
			"run": q.run, "partition": q.name, "store": q.store, "key": q.key, "subqueue": q.sub,
			"pass": q.pass, "task": q.task, "ack_pass": ack.pass, "ack": ack.id, "present": count == "1",
			"elapsed_ms": elapsed.Milliseconds(), "digest": fmt.Sprintf("%x", q.digest),
		}); err != nil {
			return err
		}
		if !ack.less(level) && count == "0" {
			stable++
		} else {
			stable = 0
		}
		if stable == 2 || elapsed >= 110*time.Second {
			fmt.Printf("child cleanup run=%s physical=%s target=%v ack=%v remaining=%s stable=%d elapsed=%v\n", q.run, q.name, level, ack, count, stable, elapsed)
			// The paired checker requires two clean samples for every direction.
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
