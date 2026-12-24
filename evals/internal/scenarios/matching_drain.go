package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

const (
	drainQueues = 50
	drainWait   = 75 * time.Second
)

type drainQueue struct {
	name string
	runs []client.WorkflowRun
	// Rows before the restart, after it, and at the end.
	before, after, left int
	// Those of the rows at the end that are up to the stored ack level.
	acked int
}

// drainRows counts the stored workflow tasks of each queue, and those of them that are up to the
// stored ack level.
func drainRows(ctx context.Context, queues []*drainQueue) (counts, acked []int, err error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
		"-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"),
		"-d", os.Getenv("DBNAME"))
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader("SELECT t.task_id, encode(t.data,'hex'), encode(q.data,'hex') FROM tasks t LEFT JOIN task_queues q USING (range_hash, task_queue_id);")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, nil, fmt.Errorf("read tasks: %w (%s)", err, out)
	}
	owner := map[string]int{}
	for i, q := range queues {
		for _, run := range q.runs {
			owner[run.GetRunID()] = i
		}
	}
	counts, acked = make([]int, len(queues)), make([]int, len(queues))
	for _, row := range strings.Fields(string(out)) {
		columns := strings.Split(row, "|")
		if len(columns) != 3 {
			return nil, nil, fmt.Errorf("unexpected row %q", row)
		}
		id, err := strconv.ParseInt(columns[0], 10, 64)
		if err != nil {
			return nil, nil, err
		}
		var task persistencespb.AllocatedTaskInfo
		if err := decodeHex(columns[1], &task); err != nil {
			return nil, nil, err
		}
		var queue persistencespb.TaskQueueInfo
		if err := decodeHex(columns[2], &queue); err != nil {
			return nil, nil, err
		}
		if i, ok := owner[task.GetData().GetRunId()]; ok {
			counts[i]++
			if id <= queue.GetAckLevel() {
				acked[i]++
			}
		}
	}
	return counts, acked, nil
}

func decodeHex(text string, message proto.Message) error {
	data, err := hex.DecodeString(text)
	if err != nil {
		return err
	}
	return proto.Unmarshal(data, message)
}

// MatchingDrain measures how many rows of completed tasks stay in the backlog while the worker
// keeps polling. History and Matching restart between the write and the first poll. It
// reports how many stay, so that the implementations can be compared, and fails if one of them is above
// the stored ack level, because the next owner would deliver that task again.
func MatchingDrain(matching, history string) Scenario {
	return Scenario{Name: "matching_drain", Run: func(ctx context.Context, env *Env) error {
		var queues []*drainQueue
		for i := range 2 * drainQueues {
			q := &drainQueue{name: "drain-" + uuid.NewString()}
			for range 1 + i%2 {
				run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
					ID: uuid.NewString(), TaskQueue: q.name, WorkflowExecutionTimeout: 5 * time.Minute,
				}, completeWorkflow, q.name)
				if err != nil {
					return err
				}
				q.runs = append(q.runs, run)
			}
			queues = append(queues, q)
		}
		if err := eventually(ctx, 20*time.Second, func() error {
			counts, _, err := drainRows(ctx, queues)
			if err != nil {
				return err
			}
			for i, q := range queues {
				if counts[i] < len(q.runs) {
					return fmt.Errorf("%s has %d of %d rows", q.name, counts[i], len(q.runs))
				}
				q.before = counts[i]
			}
			return nil
		}); err != nil {
			return err
		}
		if err := env.Cluster.SwapHistory(ctx, history); err != nil {
			return err
		}
		if err := env.Cluster.SwapMatching(ctx, matching); err != nil {
			return err
		}
		// Replayed transfer tasks arrive as soon as History has its shards again.
		time.Sleep(5 * time.Second)
		counts, acked, err := drainRows(ctx, queues)
		if err != nil {
			return err
		}
		for i, q := range queues {
			q.after = counts[i]
			w := worker.New(env.Client, q.name, worker.Options{})
			w.RegisterWorkflow(completeWorkflow)
			if err := w.Start(); err != nil {
				return err
			}
			defer w.Stop()
		}
		for _, q := range queues {
			for _, run := range q.runs {
				if err := wantResult(ctx, run, "completed:"+q.name); err != nil {
					return err
				}
			}
		}
		for deadline := time.Now().Add(drainWait); time.Now().Before(deadline); time.Sleep(5 * time.Second) {
			if counts, acked, err = drainRows(ctx, queues); err != nil {
				return err
			}
		}
		groups := map[string]int{}
		for i, q := range queues {
			q.left, q.acked = counts[i], acked[i]
			groups[fmt.Sprintf("tasks=%d before=%d after_restart=%d left=%d left_below_ack=%d", len(q.runs), q.before, q.after, q.left, q.acked)]++
		}
		for group, n := range groups {
			fmt.Printf("drain matching=%s history=%s %s queues=%d\n", matching, history, group, n)
		}
		for _, q := range queues {
			if q.left != q.acked {
				return fmt.Errorf("%s has %d rows above its ack level", q.name, q.left-q.acked)
			}
		}
		return nil
	}}
}

