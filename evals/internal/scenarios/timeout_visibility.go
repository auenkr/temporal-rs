package scenarios

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
)

// Deliberately leave the first delivery unanswered on a private queue.
var TimeoutVisibility = Scenario{Name: "workflow_timeout_visibility", Run: timeoutVisibility}
var TimeoutRestart = Scenario{Name: "workflow_timeout_restart", Once: true, Run: func(ctx context.Context, e *Env) error {
	return exerciseTimeout(ctx, e, true)
}}

func timeoutVisibility(ctx context.Context, e *Env) error {
	return exerciseTimeout(ctx, e, false)
}

// Keep reads available while preventing the initial visibility insert from committing.
func holdVisibility(ctx context.Context) (func() error, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1",
		"-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"),
		"-d", os.Getenv("VISIBILITY_DBNAME"))
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	reader := bufio.NewScanner(out)
	fmt.Fprintln(in, "BEGIN; LOCK TABLE executions_visibility IN SHARE MODE; SELECT 'locked';")
	if !reader.Scan() || reader.Text() != "locked" {
		in.Close()
		cmd.Wait()
		return nil, fmt.Errorf("failed to hold visibility writes")
	}
	return func() error {
		// A killed client's SQL statement can still be waiting on our lock.
		// Disconnect only sessions blocked by this transaction in this eval database.
		fmt.Fprintln(in, "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE datname=current_database() AND pg_backend_pid()=ANY(pg_blocking_pids(pid)); ROLLBACK;")
		in.Close()
		for reader.Scan() {
			if reader.Text() != "t" {
				cmd.Wait()
				return fmt.Errorf("visibility writer survived crash")
			}
		}
		return cmd.Wait()
	}, nil
}

func exerciseTimeout(ctx context.Context, e *Env, restart bool) error {
	timeout := 3 * time.Second
	var unlock func() error
	if restart {
		timeout = 30 * time.Second
		var err error
		unlock, err = holdVisibility(ctx)
		if err != nil {
			return err
		}
		defer func() {
			if unlock != nil {
				unlock()
			}
		}()
	}
	id := uuid.NewString()
	queue := "timeout-" + id
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       id,
		TaskQueue:                queue,
		WorkflowTaskTimeout:      timeout,
		WorkflowExecutionTimeout: 2 * time.Minute,
	}, "timeout-visibility")
	if err != nil {
		return err
	}
	visible := func(status enumspb.WorkflowExecutionStatus) error {
		return eventually(ctx, 20*time.Second, func() error {
			page, err := e.Client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
				Namespace: e.Namespace,
				Query:     "WorkflowId = '" + id + "'",
			})
			if err != nil {
				return err
			}
			if len(page.Executions) != 1 {
				return fmt.Errorf("expected one visibility record, got %d", len(page.Executions))
			}
			row := page.Executions[0]
			if row.Execution.GetRunId() != run.GetRunID() || row.Status != status || row.TaskQueue != queue {
				return fmt.Errorf("unexpected visibility record %v, want status %v", row, status)
			}
			if status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED && (row.CloseTime == nil || row.HistoryLength != 8) {
				return fmt.Errorf("missing close time or wrong history length: %v", row)
			}
			return nil
		})
	}
	if !restart {
		if err := visible(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING); err != nil {
			return fmt.Errorf("start visibility: %w", err)
		}
	}
	service := e.Client.WorkflowService()
	poll := func() (*workflowservice.PollWorkflowTaskQueueResponse, error) {
		return service.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: e.Namespace,
			TaskQueue: &taskqueuepb.TaskQueue{Name: queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
			Identity:  "queue-eval",
		})
	}
	first, err := poll()
	if err != nil {
		return err
	}
	if len(first.TaskToken) == 0 || first.Attempt != 1 {
		return fmt.Errorf("expected first delivery, got attempt %d", first.Attempt)
	}
	if restart {
		if err := e.Cluster.CrashHistory(ctx); err != nil {
			return err
		}
		err := unlock()
		unlock = nil
		if err != nil {
			return err
		}
		ns, err := service.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: e.Namespace})
		if err != nil {
			return err
		}
		namespace := ns.GetNamespaceInfo().GetId()
		before, err := inspectRun(ctx, namespace, run)
		if err != nil {
			return err
		}
		page, err := e.Client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Namespace: e.Namespace, Query: "WorkflowId = '" + id + "'"})
		if err != nil {
			return err
		}
		if len(page.Executions) != 0 {
			return fmt.Errorf("visibility write committed before restart")
		}
		if err := e.Cluster.StartService(ctx, "history"); err != nil {
			return err
		}
		if err := visible(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING); err != nil {
			return fmt.Errorf("recover pending visibility: %w", err)
		}
		after, err := inspectRun(ctx, namespace, run)
		if err != nil {
			return err
		}
		if after.shard != before.shard || after.epoch <= before.epoch {
			return fmt.Errorf("invalid shard handoff %+v -> %+v", before, after)
		}
		if err := verifyDuplicateStart(ctx, e.Namespace, namespace, queue, first); err != nil {
			return err
		}
	}
	second, err := poll()
	if err != nil {
		return err
	}
	if second.WorkflowExecution.GetRunId() != run.GetRunID() || second.Attempt != 2 || bytes.Equal(first.TaskToken, second.TaskToken) {
		return fmt.Errorf("expected redelivery for %s, got %v attempt %d", run.GetRunID(), second.WorkflowExecution, second.Attempt)
	}
	_, err = service.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: e.Namespace,
		Identity:  "queue-eval",
		TaskToken: first.TaskToken,
	})
	var stale *serviceerror.NotFound
	if !errors.As(err, &stale) {
		return fmt.Errorf("expected expired token rejection, got %v", err)
	}
	_, err = service.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: e.Namespace,
		Identity:  "queue-eval",
		TaskToken: second.TaskToken,
		Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{Result: &commonpb.Payloads{}},
			},
		}},
	})
	if err != nil {
		return fmt.Errorf("complete redelivery: %w", err)
	}
	if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT, 1); err != nil {
		return err
	}
	return visible(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED)
}
