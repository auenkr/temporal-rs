package scenarios

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

const (
	backlogQueues = 24
	// A poll that waits at the wrong partition ends after about a minute. So all workflows can only
	// be this fast if Matching finds the tasks of the other partitions by itself.
	backlogLimit = 45 * time.Second
)

// restartWithBacklog restarts Matching while many queues have one task each, on any of their
// partitions. A single queue would hide it if Matching did not load the other partitions, because
// the worker polls again after each task and so gets to all of them.
func restartWithBacklog(ctx context.Context, e *Env) error {
	runs := map[string]client.WorkflowRun{}
	for range backlogQueues {
		name := "backlog-" + uuid.NewString()
		run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: uuid.NewString(), TaskQueue: name, WorkflowExecutionTimeout: 5 * time.Minute,
		}, completeWorkflow, name)
		if err != nil {
			return err
		}
		runs[name] = run
	}
	// Otherwise History would send the task after the restart, which loads its partition.
	for name := range runs {
		if err := eventually(ctx, 30*time.Second, func() error { return e.wantBacklog(ctx, name, 1) }); err != nil {
			return err
		}
	}
	if err := e.Cluster.StopService("matching"); err != nil {
		return err
	}
	if err := e.Cluster.StartService(ctx, "matching"); err != nil {
		return err
	}

	var workers []worker.Worker
	defer func() {
		var stopped sync.WaitGroup
		for _, w := range workers {
			stopped.Go(w.Stop)
		}
		stopped.Wait()
	}()
	started := time.Now()
	for name := range runs {
		w := worker.New(e.Client, name, worker.Options{})
		w.RegisterWorkflow(completeWorkflow)
		if err := w.Start(); err != nil {
			return err
		}
		workers = append(workers, w)
	}
	limited, cancel := context.WithTimeout(ctx, backlogLimit)
	defer cancel()
	completed := 0
	for name, run := range runs {
		if err := wantResult(limited, run, "completed:"+name); err != nil {
			return fmt.Errorf("%d of %d queues are done after %s, not %s: %w",
				completed, len(runs), time.Since(started), name, err)
		}
		completed++
	}
	return nil
}

func (e *Env) wantBacklog(ctx context.Context, name string, want int64) error {
	response, err := e.Client.WorkflowService().DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{
		Namespace:     e.Namespace,
		TaskQueue:     &taskqueuepb.TaskQueue{Name: name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		ReportStats:   true,
	})
	if err != nil {
		return err
	}
	return equal("backlog of "+name, response.GetStats().GetApproximateBacklogCount(), want)
}
