package scenarios

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// The control uses priority partition 1. Match the original digest, including
// the range hash and serialized task, against the same snapshot as the new row.
func (q *childQueueProof) fifoSnapshot(ctx context.Context) (int64, []string, error) {
	raw, err := chainSQL(ctx, q.key, `BEGIN READ ONLY;
SELECT encode(data,'hex') FROM task_queues WHERE task_queue_id=decode(:'wid','hex')
UNION ALL
SELECT concat_ws('|','priority',encode(task_queue_id,'hex'),range_hash,0,task_id,encode(data,'hex'))
FROM tasks WHERE task_queue_id=decode(:'wid','hex');
COMMIT;`)
	if err != nil {
		return 0, nil, err
	}
	var rows []string
	var meta string
	for _, line := range strings.Split(raw, "\n") {
		if strings.HasPrefix(line, "priority|") {
			rows = append(rows, line)
		} else if meta != "" {
			return 0, nil, fmt.Errorf("duplicate queue metadata for %s", q.name)
		} else {
			meta = line
		}
	}
	data, err := hex.DecodeString(meta)
	var queue persistence.TaskQueueInfo
	if err != nil || proto.Unmarshal(data, &queue) != nil || queue.GetNamespaceId() != q.namespace ||
		queue.GetName() != q.name || queue.GetTaskType() != enums.TASK_QUEUE_TYPE_WORKFLOW {
		return 0, nil, fmt.Errorf("wrong queue metadata for %s", q.name)
	}
	return queue.GetAckLevel(), rows, nil
}

func (e *Env) ChildSecondAck(ctx context.Context, dir string) error {
	q := e.cleanup
	if q == nil || q.store != "priority" || q.key != q.base || q.task != 1 || !strings.HasSuffix(q.name, "/1") {
		return fmt.Errorf("expected priority task 1 on partition 1")
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	ack, rows, err := q.fifoSnapshot(ctx)
	if err != nil || ack < q.task || len(rows) != 1 || sha256.Sum256([]byte(rows[0])) != q.digest {
		return fmt.Errorf("missing retained row at second phase ack=%d rows=%d: %v", ack, len(rows), err)
	}
	fmt.Printf("passive cleanup FAILED at 110s run=%s level=%d task=%d retained\n", q.run, ack, q.task)
	queue := strings.TrimSuffix(strings.TrimPrefix(q.name, "/_sys/"), "/1")
	id := "durable-" + queue
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: id, TaskQueue: queue, WorkflowExecutionTimeout: 3 * time.Minute,
	}, completeWorkflow, "second")
	if err != nil {
		return err
	}
	// No worker polls this queue until persistence of the second task is proven.
	var second int64
	if err := eventually(ctx, 20*time.Second, func() error {
		level, stored, err := q.fifoSnapshot(ctx)
		if err != nil || level < ack || len(stored) != 2 {
			return fmt.Errorf("expected two rows on %s ack=%d rows=%d: %v", q.name, level, len(stored), err)
		}
		var original bool
		for _, row := range stored {
			if sha256.Sum256([]byte(row)) == q.digest {
				original = true
				continue
			}
			fields := strings.Split(row, "|")
			if len(fields) != 6 {
				return fmt.Errorf("invalid task row on %s", q.name)
			}
			data, err := hex.DecodeString(fields[5])
			var task persistence.AllocatedTaskInfo
			if err != nil || proto.Unmarshal(data, &task) != nil || task.TaskId <= level || strconv.FormatInt(task.TaskId, 10) != fields[4] ||
				task.GetData().GetNamespaceId() != q.namespace || task.GetData().GetWorkflowId() != id || task.GetData().GetRunId() != run.GetRunID() || task.GetData().GetScheduledEventId() != 2 {
				return fmt.Errorf("second task identity mismatch on %s", q.name)
			}
			second = task.TaskId
		}
		if !original || second <= level {
			return fmt.Errorf("missing original or fresh durable task on %s", q.name)
		}
		return nil
	}); err != nil {
		return err
	}
	fmt.Printf("two durable tasks physical=%s original=%d next=%d run=%s\n", q.name, q.task, second, run.GetRunID())
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	task, err := matching.NewMatchingServiceClient(conn).PollWorkflowTaskQueue(ctx, &matching.PollWorkflowTaskQueueRequest{
		NamespaceId: q.namespace, PollerId: uuid.NewString(),
		PollRequest: &wf.PollWorkflowTaskQueueRequest{Namespace: e.Namespace, Identity: "second-ack", TaskQueue: &tq.TaskQueue{Name: q.name, Kind: enums.TASK_QUEUE_KIND_NORMAL}},
	})
	if err != nil || len(task.GetTaskToken()) == 0 || task.GetWorkflowExecution().GetWorkflowId() != id || task.GetWorkflowExecution().GetRunId() != run.GetRunID() || task.GetStartedEventId() != 3 {
		return fmt.Errorf("incorrect durable delivery on %s: %v", q.name, err)
	}
	_, err = e.Client.WorkflowService().RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: e.Namespace, TaskToken: task.TaskToken, Identity: "second-ack",
		Commands: []*command.Command{{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}}},
	})
	if err != nil {
		return err
	}
	if err := run.Get(ctx, nil); err != nil {
		return err
	}
	f, err := os.Create(filepath.Join(dir, "second-ack.jsonl"))
	if err != nil {
		return err
	}
	defer f.Close()
	start := time.Now()
	stable := 0
	for {
		level, stored, err := q.fifoSnapshot(ctx)
		if err != nil || level < ack {
			return fmt.Errorf("invalid post-delivery level %d: %v", level, err)
		}
		ack = level
		elapsed := time.Since(start)
		if err := json.NewEncoder(f).Encode(map[string]any{
			"child": q.run, "run": run.GetRunID(), "partition": q.name, "key": q.key, "task": second,
			"ack": level, "rows": len(stored), "elapsed_ms": elapsed.Milliseconds(),
		}); err != nil {
			return err
		}
		if level >= second && len(stored) == 0 {
			stable++
			if stable == 2 {
				fmt.Printf("second task=%d level=%d partition=%s both rows absent elapsed=%v\n", second, level, q.name, elapsed)
				return nil
			}
		} else {
			stable = 0
		}
		if elapsed >= 110*time.Second {
			return fmt.Errorf("second task %d level %d remaining %d after %v", second, level, len(stored), elapsed)
		}
		time.Sleep(time.Second)
	}
}
