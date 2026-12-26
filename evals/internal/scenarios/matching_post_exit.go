package scenarios

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// MatchingPostExit isolates History dispatch from polls already in flight at SIGTERM.
func MatchingPostExit(ctx context.Context, e *Env) error {
	dir := os.Getenv("MATCHING_TRACE_DIR")
	if dir == "" {
		return fmt.Errorf("post-exit control requires Matching tracing")
	}
	ns, err := e.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: e.Namespace})
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	matching := matchingservice.NewMatchingServiceClient(conn)
	// A separate, unpolled queue isolates transport retries from History membership resolution.
	direct := &matchingservice.AddWorkflowTaskRequest{
		NamespaceId:      ns.GetNamespaceInfo().GetId(),
		Execution:        &commonpb.WorkflowExecution{WorkflowId: uuid.NewString(), RunId: uuid.NewString()},
		TaskQueue:        &taskqueuepb.TaskQueue{Name: "direct-" + uuid.NewString(), Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		ScheduledEventId: 2,
	}
	if err := e.Cluster.StopService("matching"); err != nil {
		return err
	}
	marker := filepath.Join(dir, "offline")
	if err := os.WriteFile(marker, nil, 0600); err != nil {
		return err
	}
	queue := "post-exit-" + uuid.NewString()
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: queue, TaskQueue: queue, WorkflowExecutionTimeout: 2 * time.Minute,
	}, completeWorkflow, "retry")
	if err != nil {
		return err
	}
	// Hold the same outage after StartWorkflowExecution acknowledges each run.
	start := time.Now()
	for _, offset := range []time.Duration{0, time.Second, 3 * time.Second, 5 * time.Second} {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(start.Add(offset))):
		}
		attempt, cancel := context.WithTimeout(ctx, time.Second)
		_, err := matching.AddWorkflowTask(attempt, direct)
		cancel()
		if status.Code(err) != codes.Unavailable {
			return fmt.Errorf("direct dispatch at %v expected Unavailable, got %v", offset, err)
		}
	}
	if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 1); err != nil {
		return err
	}
	if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, 0); err != nil {
		return err
	}
	if err := os.Remove(marker); err != nil {
		return err
	}
	if err := e.Cluster.StartService(ctx, "matching"); err != nil {
		return err
	}
	retry, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if _, err := matching.AddWorkflowTask(retry, direct, grpc.WaitForReady(true)); err != nil {
		return fmt.Errorf("retry direct dispatch: %w", err)
	}
	if err := eventually(ctx, 20*time.Second, func() error { return e.wantBacklog(ctx, direct.TaskQueue.Name, 1) }); err != nil {
		return err
	}
	if err := eventually(ctx, 45*time.Second, func() error { return e.wantBacklog(ctx, queue, 1) }); err != nil {
		return err
	}
	w := worker.New(e.Client, queue, worker.Options{})
	w.RegisterWorkflow(completeWorkflow)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	if err := wantResult(ctx, run, "completed:retry"); err != nil {
		return err
	}
	for kind, count := range map[enumspb.EventType]int{
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED:      1,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED:        1,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:      1,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED:         0,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT:      0,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED: 1,
	} {
		if err := e.wantEvents(ctx, run, kind, count); err != nil {
			return err
		}
	}
	return nil
}
