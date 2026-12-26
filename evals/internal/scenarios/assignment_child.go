package scenarios

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

// Read both stores for the entire fresh queue so extra rows cannot go unnoticed.
func (c *redirectChild) stored(ctx context.Context, runs map[string]client.WorkflowRun) (string, [2]int, [2]int64, error) {
	var counts [2]int
	var high [2]int64
	rows, err := chainSQL(ctx, c.race.queue, `SELECT encode(task_queue_id,'hex'),task_id,encode(data,'hex'),store FROM (
 SELECT task_queue_id,task_id,data,'priority' AS store FROM tasks UNION ALL SELECT task_queue_id,task_id,data,'fair' FROM tasks_v2
 ) t WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0 ORDER BY 1,2,3;`)
	if err != nil || rows == "" {
		return "", counts, high, fmt.Errorf("missing stored tasks for %s (%v)", c.race.queue, err)
	}
	pending := maps.Clone(runs)
	for _, row := range strings.Split(rows, "\n") {
		fields := strings.Split(row, "|")
		if len(fields) != 4 || fields[3] != "priority" {
			return "", counts, high, fmt.Errorf("unexpected task row %q", row)
		}
		partition := 0
		if fields[0] == c.storageKey(1) {
			partition = 1
		} else if fields[0] != c.storageKey(0) {
			return "", counts, high, fmt.Errorf("unexpected physical queue %s", fields[0])
		}
		var task persistence.AllocatedTaskInfo
		data, err := hex.DecodeString(fields[2])
		if err != nil || proto.Unmarshal(data, &task) != nil {
			return "", counts, high, fmt.Errorf("invalid task data for %s", fields[0])
		}
		id, err := strconv.ParseInt(fields[1], 10, 64)
		info := task.GetData()
		run := pending[info.GetWorkflowId()]
		if err != nil || id <= high[partition] || id != task.GetTaskId() || run == nil || info.GetRunId() != run.GetRunID() || info.GetNamespaceId() != c.namespaceID {
			return "", counts, high, fmt.Errorf("unexpected or duplicate task %s/%s on partition %d id %s", info.GetWorkflowId(), info.GetRunId(), partition, fields[1])
		}
		delete(pending, run.GetID())
		counts[partition]++
		high[partition] = id
	}
	if len(pending) != 0 {
		return "", counts, high, fmt.Errorf("missing %d persisted tasks", len(pending))
	}
	return rows, counts, high, nil
}

func (c *redirectChild) storageKey(partition int) string {
	build := base64.URLEncoding.EncodeToString([]byte(c.race.winner))
	name := fmt.Sprintf("/_sys/%s/%s#%d", c.race.queue, build, partition)
	return strings.ReplaceAll(c.namespaceID, "-", "") + hex.EncodeToString([]byte(name)) + "01"
}

func (c *redirectChild) ack(ctx context.Context, partition int, high int64) error {
	return eventually(ctx, 45*time.Second, func() error {
		// A migration probe can create metadata in the other store even when all
		// tasks are in the priority store. Read the lease that owns these rows.
		row, err := chainSQL(ctx, c.storageKey(partition), `SELECT encode(data,'hex') FROM task_queues WHERE task_queue_id=decode(:'wid','hex');`)
		if err != nil {
			return err
		}
		var info persistence.TaskQueueInfo
		data, err := hex.DecodeString(row)
		if err != nil || len(data) == 0 || proto.Unmarshal(data, &info) != nil {
			return fmt.Errorf("expected one priority metadata row for partition %d, got %d hex characters", partition, len(row))
		}
		if info.GetAckLevel() < high || info.GetApproximateBacklogCount() != 0 {
			return fmt.Errorf("partition %d ack=%d want >=%d backlog=%d", partition, info.GetAckLevel(), high, info.GetApproximateBacklogCount())
		}
		fmt.Printf("child queue=%s partition=%d ack=%d high=%d backlog=0\n", c.race.queue, partition, info.GetAckLevel(), high)
		return nil
	})
}

func childTakeover(ctx context.Context, e *Env, next string) error {
	r, err := raceAssignment(ctx, e)
	if err != nil {
		return err
	}
	c, err := openRedirectChild(ctx, e, r)
	if err != nil {
		return err
	}
	defer c.conn.Close()
	if err := c.propagated(ctx, 2, false); err != nil {
		return err
	}
	// History chooses the write partition. Fail closed if sampling misses either one.
	runs := make(map[string]client.WorkflowRun)
	var before string
	var counts [2]int
	var high [2]int64
	for len(runs) < 4 || counts[0] == 0 || counts[1] == 0 {
		if len(runs) == 32 {
			return fmt.Errorf("did not exercise both partitions: %v", counts)
		}
		run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: r.queue, WorkflowExecutionTimeout: 5 * time.Minute}, "compat-fixture")
		if err != nil {
			return err
		}
		runs[run.GetID()] = run
		if len(runs) >= 4 {
			if err := eventually(ctx, 20*time.Second, func() error {
				var readErr error
				before, counts, high, readErr = c.stored(ctx, runs)
				return readErr
			}); err != nil {
				return err
			}
		}
	}
	fmt.Printf("child queue=%s before %s root=%d child=%d high=%v\n", r.queue, next, counts[0], counts[1], high)
	if err := e.Cluster.SwapMatching(ctx, next); err != nil {
		return err
	}
	if err := c.propagated(ctx, 2, false); err != nil {
		return err
	}
	after, _, _, err := c.stored(ctx, runs)
	if err != nil {
		return err
	}
	if before != after {
		return fmt.Errorf("persisted tasks changed on replacement for %s", r.queue)
	}
	for len(runs) > 0 {
		limited, cancel := context.WithTimeout(ctx, 25*time.Second)
		task, err := c.poll(limited, e.Namespace, r.winner)
		cancel()
		if err != nil {
			return err
		}
		run := runs[task.GetWorkflowExecution().GetWorkflowId()]
		if run == nil || len(task.GetTaskToken()) == 0 {
			return fmt.Errorf("empty, duplicate or unexpected delivery %v, remaining %d", task.GetWorkflowExecution(), len(runs))
		}
		if err := e.isFirstDelivery(run, task.GetWorkflowExecution(), task.GetAttempt()); err != nil {
			return err
		}
		_, err = e.Client.WorkflowService().RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: e.Namespace, Identity: "compat-" + r.winner, TaskToken: task.TaskToken,
			WorkerVersionStamp: &common.WorkerVersionStamp{BuildId: r.winner, UseVersioning: true},
			Commands:           []*command.Command{{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}}},
		})
		if err != nil {
			return err
		}
		if err := run.Get(ctx, nil); err != nil {
			return err
		}
		delete(runs, run.GetID())
	}
	for partition, id := range high {
		if err := c.ack(ctx, partition, id); err != nil {
			return err
		}
	}
	fmt.Printf("child queue=%s owner=%s unchanged root=%d child=%d completed=%d\n", r.queue, next, counts[0], counts[1], counts[0]+counts[1])
	return nil
}
