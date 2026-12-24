package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

const (
	drainQueues = 15
	drainWait   = 75 * time.Second
)

type drainQueue struct {
	name string
	runs []client.WorkflowRun
	// Rows before the restart, after it, and at the end.
	before, after, left int
}

// drainRows counts the stored workflow tasks of each queue.
func drainRows(ctx context.Context, queues []*drainQueue) ([]int, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
		"-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"),
		"-d", os.Getenv("DBNAME"))
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader("SELECT encode(data,'hex') FROM tasks UNION ALL SELECT encode(data,'hex') FROM tasks_v2;")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("read tasks: %w (%s)", err, out)
	}
	owner := map[string]int{}
	for i, q := range queues {
		for _, run := range q.runs {
			owner[run.GetRunID()] = i
		}
	}
	counts := make([]int, len(queues))
	for _, row := range strings.Fields(string(out)) {
		data, err := hex.DecodeString(row)
		if err != nil {
			return nil, err
		}
		var task persistencespb.AllocatedTaskInfo
		if err := proto.Unmarshal(data, &task); err != nil {
			return nil, err
		}
		if i, ok := owner[task.GetData().GetRunId()]; ok {
			counts[i]++
		}
	}
	return counts, nil
}

// MatchingDrain measures how many rows of completed tasks stay in the backlog while the worker
// keeps polling. History and Matching restart between the write and the first poll. It only
// reports the numbers, so that they can be compared between the implementations.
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
			counts, err := drainRows(ctx, queues)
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
		counts, err := drainRows(ctx, queues)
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
			if counts, err = drainRows(ctx, queues); err != nil {
				return err
			}
		}
		groups := map[string]int{}
		for i, q := range queues {
			q.left = counts[i]
			groups[fmt.Sprintf("tasks=%d before=%d after_restart=%d left=%d", len(q.runs), q.before, q.after, q.left)]++
		}
		for group, n := range groups {
			fmt.Printf("drain matching=%s history=%s %s queues=%d\n", matching, history, group, n)
		}
		return nil
	}}
}

