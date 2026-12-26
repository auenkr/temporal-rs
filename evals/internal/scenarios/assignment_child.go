package scenarios

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"maps"
	"os"
	"os/exec"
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

// Use the same binary key and protobuf checks on both disposable SQL fixtures.
func childSQL(ctx context.Context, key, postgres, mysql string) (string, error) {
	if os.Getenv("CHILD_MYSQL") != "1" {
		return chainSQL(ctx, key, postgres)
	}
	db := os.Getenv("DBNAME")
	if os.Getenv("GITHUB_ACTIONS") != "true" || (db != "temporal_baseline" && db != "temporal_rust_matching") {
		return "", fmt.Errorf("unexpected MySQL child fixture %q", db)
	}
	cmd := exec.CommandContext(ctx, "mysql", "--no-defaults", "--protocol=TCP", "-h", "127.0.0.1", "-P", "33306", "-u", os.Getenv("SQL_USER"), "--batch", "--raw", "--skip-column-names", db)
	cmd.Env = append(os.Environ(), "MYSQL_PWD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader("SET @lookup = UNHEX('" + hex.EncodeToString([]byte(key)) + "');\n" + mysql)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("mysql: %w (%s)", err, out)
	}
	return strings.ReplaceAll(strings.TrimSpace(string(out)), "\t", "|"), nil
}

// Fairness levels sort by pass first. Priority levels have a zero pass.
type childLevel struct {
	pass, id int64
}

func (l childLevel) less(other childLevel) bool {
	return l.pass < other.pass || l.pass == other.pass && l.id < other.id
}

// Read both stores for the entire fresh queue so extra rows cannot go unnoticed.
func (c *redirectChild) stored(ctx context.Context, runs map[string]client.WorkflowRun, fair bool) (string, [2]int, [2]childLevel, error) {
	var counts [2]int
	var high [2]childLevel
	store := "priority"
	if fair {
		store = "fair"
	}
	const stores = ` FROM (
 SELECT task_queue_id,task_id,data,'priority' AS store,0 AS pass FROM tasks UNION ALL SELECT task_queue_id,task_id,data,'fair',pass FROM tasks_v2
 ) t `
	rows, err := childSQL(ctx, c.race.queue,
		`SELECT encode(task_queue_id,'hex'),task_id,encode(data,'hex'),store,pass`+stores+`WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0 ORDER BY 1,5,2;`,
		`SELECT LOWER(HEX(task_queue_id)),task_id,HEX(data),store,pass`+stores+`WHERE LOCATE(@lookup,task_queue_id)>0 ORDER BY 1,5,2;`)
	if err != nil || rows == "" {
		return "", counts, high, fmt.Errorf("missing stored tasks for %s (%v)", c.race.queue, err)
	}
	pending := maps.Clone(runs)
	for _, row := range strings.Split(rows, "\n") {
		fields := strings.Split(row, "|")
		if len(fields) != 5 || fields[3] != store {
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
		pass, passErr := strconv.ParseInt(fields[4], 10, 64)
		level := childLevel{pass, id}
		if passErr != nil || pass != task.GetTaskPass() || fair && pass <= 0 || !high[partition].less(level) {
			return "", counts, high, fmt.Errorf("unexpected %s level %v after %v, payload pass=%d", store, level, high[partition], task.GetTaskPass())
		}
		info := task.GetData()
		run := pending[info.GetWorkflowId()]
		if err != nil || id <= 0 || id != task.GetTaskId() || run == nil || info.GetRunId() != run.GetRunID() || info.GetNamespaceId() != c.namespaceID {
			return "", counts, high, fmt.Errorf("unexpected or duplicate task %s/%s on partition %d id %s", info.GetWorkflowId(), info.GetRunId(), partition, fields[1])
		}
		delete(pending, run.GetID())
		counts[partition]++
		high[partition] = level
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

func (c *redirectChild) ack(ctx context.Context, partition int, high childLevel, fair bool) error {
	// A migration probe can create metadata in both stores. Select the owning lease.
	table := "task_queues"
	if fair {
		table = "task_queues_v2"
	}
	return eventually(ctx, 45*time.Second, func() error {
		row, err := childSQL(ctx, c.storageKey(partition),
			`SELECT encode(data,'hex') FROM `+table+` WHERE task_queue_id=decode(:'wid','hex');`,
			`SELECT HEX(data) FROM `+table+` WHERE task_queue_id=UNHEX(@lookup);`)
		if err != nil {
			return err
		}
		var info persistence.TaskQueueInfo
		data, err := hex.DecodeString(row)
		if err != nil || len(data) == 0 || proto.Unmarshal(data, &info) != nil {
			return fmt.Errorf("expected one matching metadata row for partition %d, got %d hex characters", partition, len(row))
		}
		ack := childLevel{id: info.GetAckLevel()}
		if fair {
			if len(info.Subqueues) == 0 || info.Subqueues[0].GetFairAckLevel() == nil {
				return fmt.Errorf("missing fair ack for partition %d", partition)
			}
			level := info.Subqueues[0].GetFairAckLevel()
			ack = childLevel{level.GetTaskPass(), level.GetTaskId()}
			for i, sub := range info.Subqueues {
				if sub.GetApproximateBacklogCount() != 0 {
					return fmt.Errorf("partition %d subqueue %d backlog=%d", partition, i, sub.GetApproximateBacklogCount())
				}
			}
		}
		if ack.less(high) || info.GetApproximateBacklogCount() != 0 {
			return fmt.Errorf("partition %d ack=%v want >=%v backlog=%d", partition, ack, high, info.GetApproximateBacklogCount())
		}
		if fair {
			beyond := fmt.Sprintf(` AND (pass,task_id) > (%d,%d);`, ack.pass, ack.id)
			remaining, err := childSQL(ctx, c.storageKey(partition),
				`SELECT count(*) FROM tasks_v2 WHERE task_queue_id=decode(:'wid','hex')`+beyond,
				`SELECT count(*) FROM tasks_v2 WHERE task_queue_id=UNHEX(@lookup)`+beyond)
			if err != nil || remaining != "0" {
				return fmt.Errorf("partition %d beyond fair ack %v: %s (%v)", partition, ack, remaining, err)
			}
		}
		fmt.Printf("child queue=%s partition=%d fair=%t ack=%v high=%v backlog=0\n", c.race.queue, partition, fair, ack, high)
		return nil
	})
}

func childTakeover(ctx context.Context, e *Env, next string, fair bool) error {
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
	var high [2]childLevel
	for len(runs) < 4 || counts[0] == 0 || counts[1] == 0 {
		if len(runs) == 32 {
			return fmt.Errorf("did not exercise both partitions: %v", counts)
		}
		opts := client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: r.queue, WorkflowExecutionTimeout: 5 * time.Minute}
		if fair {
			opts.Priority.FairnessKey = fmt.Sprintf("tenant-%d", len(runs)%2)
		}
		run, err := e.Client.ExecuteWorkflow(ctx, opts, "compat-fixture")
		if err != nil {
			return err
		}
		runs[run.GetID()] = run
		if len(runs) >= 4 {
			if err := eventually(ctx, 20*time.Second, func() error {
				var readErr error
				before, counts, high, readErr = c.stored(ctx, runs, fair)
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
	after, _, _, err := c.stored(ctx, runs, fair)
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
	for partition, level := range high {
		if err := c.ack(ctx, partition, level, fair); err != nil {
			return err
		}
	}
	fmt.Printf("child queue=%s owner=%s unchanged root=%d child=%d completed=%d\n", r.queue, next, counts[0], counts[1], counts[0]+counts[1])
	return nil
}
