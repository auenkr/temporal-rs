package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Arm a single generated update ID in the disposable History builds. Do
// not poll while held because the gate is inside the workflow lease.
func failBeforeAdmission(ctx context.Context, first, second wf.WorkflowServiceClient, req *wf.ExecuteMultiOperationRequest, impl string, loss *admissionLoss) error {
	start := req.Operations[0].GetStartWorkflow()
	id := req.Operations[1].GetUpdateWorkflow().Request.Meta.UpdateId
	log := filepath.Join(os.Getenv("RUNNER_TEMP"), "update-waits.log")
	if err := os.WriteFile(log+".arm", []byte(id), 0600); err != nil {
		return err
	}
	defer os.Remove(log + ".arm")
	defer os.Remove(log + ".held")
	call, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		resp, err := first.ExecuteMultiOperation(call, proto.CloneOf(req))
		if resp != nil {
			err = fmt.Errorf("unexpected result before admission: %v", resp)
		}
		done <- err
	}()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-done:
			return fmt.Errorf("RPC ended before gate: %v", err)
		case <-call.Done():
			return call.Err()
		case <-tick.C:
		}
		held, err := os.ReadFile(log + ".held")
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		if string(held) == id {
			break
		}
	}
	if err := loss.crash(impl); err != nil {
		return err
	}
	if err := os.Remove(log + ".arm"); err != nil {
		return err
	}
	err := <-done
	if status.Code(err) != codes.Unavailable && status.Code(err) != codes.DeadlineExceeded {
		return fmt.Errorf("unexpected pre-admission response: %v", err)
	}
	fmt.Printf("Pre-admission interruption frontend=%s code=%s\n", impl, status.Code(err))
	if err := loss.restart(impl); err != nil {
		return err
	}
	for _, api := range []wf.WorkflowServiceClient{first, second} {
		resp, err := api.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{
			Namespace: req.Namespace, Execution: req.Operations[1].GetUpdateWorkflow().WorkflowExecution,
		})
		if status.Code(err) != codes.NotFound || resp != nil {
			return fmt.Errorf("workflow exists before retry: %v %v", resp, err)
		}
	}
	db, err := workflowEvalDB(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	var runs, current int
	err = db.QueryRow(ctx, `SELECT (SELECT count(*) FROM executions WHERE workflow_id=$1),
		(SELECT count(*) FROM current_executions WHERE workflow_id=$1)`, start.WorkflowId).Scan(&runs, &current)
	if err != nil || runs != 0 || current != 0 {
		return fmt.Errorf("pre-admission runs=%d current=%d: %v", runs, current, err)
	}
	data, err := os.ReadFile(log)
	if (err != nil && !os.IsNotExist(err)) || strings.Contains(string(data), id+" ") {
		return fmt.Errorf("unexpected wait before retry: %q %v", data, err)
	}
	return nil
}

func verifyRecoveredWaits(id, impl string) error {
	data, err := os.ReadFile(filepath.Join(os.Getenv("RUNNER_TEMP"), "update-waits.log"))
	if err != nil {
		return err
	}
	trace := string(data)
	entries := strings.Count(trace, id+" enter\n")
	canceled := strings.Count(trace, id+" cancel\n")
	returns := strings.Count(trace, id+" return\n")
	if canceled != 1 || entries != canceled+returns {
		return fmt.Errorf("unbalanced recovery waits for %s: %q", id, trace)
	}
	if os.Getenv("EVALS_PAIRED_RETRY") == "true" {
		if entries != 2 || returns != 1 {
			return fmt.Errorf("unexpected paired retry waits: %q", trace)
		}
		fmt.Printf("Paired retry frontend=%s concurrent=2 canceled=1 completed=1 pending=0\n", impl)
	}
	fmt.Printf("Pre-admission retry frontend=%s initial_rows=0 completed=1 pending=0 entries=%d canceled=%d returns=%d\n", impl, entries, canceled, returns)
	return nil
}
