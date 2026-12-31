package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	updatepb "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The Actions overlay observes the History outcome wait independently of
// client cancellation. No completion is possible until the release signal.
func observeUpdateWait(ctx context.Context, id string, expected int, canceled bool) error {
	return observeUpdateWaitAfterLoss(ctx, id, expected, canceled, 0)
}

func observeUpdateWaitAfterLoss(ctx context.Context, id string, expected int, canceled bool, reaped int) error {
	exits := expected - 1
	if canceled {
		exits++
	}
	return observePendingWaits(ctx, id, expected, exits, reaped)
}

func observePendingWaits(ctx context.Context, id string, expected, wantExits, reaped int) error {
	deadline, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	path := filepath.Join(os.Getenv("RUNNER_TEMP"), "update-waits.log")
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		data, err := os.ReadFile(path)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		trace := string(data)
		entries := strings.Count(trace, id+" enter\n") - reaped
		exits := strings.Count(trace, id+" cancel\n")
		returns := strings.Count(trace, id+" return\n")
		if returns != 0 || entries > expected || exits > wantExits {
			return fmt.Errorf("unexpected waiter transition: %q", trace)
		}
		if entries == expected && exits == wantExits {
			return nil
		}
		select {
		case <-deadline.Done():
			return fmt.Errorf("waiter %s expected=%d canceled=%d trace=%q: %w", id, expected, wantExits, trace, deadline.Err())
		case <-tick.C:
		}
	}
}

func ordinaryUpdateWaits(ctx context.Context, c client.Client, first, second wf.WorkflowServiceClient, start *wf.StartWorkflowExecutionRequest, req *wf.UpdateWorkflowExecutionRequest, impl string, startWorker func() error) error {
	started, err := first.StartWorkflowExecution(ctx, start)
	if err != nil {
		return err
	}
	req.WorkflowExecution.RunId = started.RunId
	id := req.Request.Meta.UpdateId
	const accepted = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED
	const completed = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
	poll := &wf.PollWorkflowExecutionUpdateRequest{Namespace: req.Namespace, UpdateRef: &updatepb.UpdateRef{WorkflowExecution: req.WorkflowExecution, UpdateId: id}}
	for i, stage := range []enumspb.UpdateWorkflowExecutionLifecycleStage{enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED, accepted} {
		req.WaitPolicy.LifecycleStage = completed
		call, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func(input *wf.UpdateWorkflowExecutionRequest) {
			_, err := first.UpdateWorkflowExecution(call, input)
			done <- err
		}(proto.CloneOf(req))
		if err := observeUpdateWait(ctx, id, i+1, false); err != nil {
			cancel()
			return err
		}
		before, err := second.PollWorkflowExecutionUpdate(ctx, poll)
		if err != nil || before.GetStage() != stage || before.GetOutcome() != nil {
			cancel()
			return fmt.Errorf("stage before cancellation: %v %v", before, err)
		}
		cancel()
		if err := <-done; status.Code(err) != codes.Canceled {
			return fmt.Errorf("expected Canceled: %v", err)
		}
		if err := observeUpdateWait(ctx, id, i+1, true); err != nil {
			return err
		}
		after, err := second.PollWorkflowExecutionUpdate(ctx, poll)
		if err != nil || !proto.Equal(before, after) {
			return fmt.Errorf("stage after cancellation: %v %v", after, err)
		}
		if i == 0 {
			if err := startWorker(); err != nil {
				return err
			}
			req.WaitPolicy.LifecycleStage = accepted
			resp, err := second.UpdateWorkflowExecution(ctx, req)
			if err != nil || resp.GetStage() != accepted {
				return fmt.Errorf("attach to admitted update: %v %v", resp, err)
			}
		}
	}
	for i, api := range []wf.WorkflowServiceClient{second, first} {
		if i == 1 {
			req.Request.Meta.UpdateId = uuid.NewString()
			req.WaitPolicy.LifecycleStage = accepted
			resp, err := api.UpdateWorkflowExecution(ctx, req)
			if err != nil || resp.GetStage() != accepted {
				return fmt.Errorf("new update: %v %v", resp, err)
			}
		}
		if err := c.SignalWorkflow(ctx, start.WorkflowId, started.RunId, "release", true); err != nil {
			return err
		}
		req.WaitPolicy.LifecycleStage = completed
		resp, err := api.UpdateWorkflowExecution(ctx, req)
		var value int
		if err != nil || resp.GetStage() != completed || resp.GetUpdateRef().GetUpdateId() != req.Request.Meta.UpdateId ||
			converter.GetDefaultDataConverter().FromPayloads(resp.GetOutcome().GetSuccess(), &value) != nil || value != i+1 {
			return fmt.Errorf("completion %d: %v %v", i, resp, err)
		}
	}
	if err := c.SignalWorkflow(ctx, start.WorkflowId, started.RunId, "finish", true); err != nil {
		return err
	}
	var count int
	if err := c.GetWorkflow(ctx, start.WorkflowId, started.RunId).Get(ctx, &count); err != nil || count != 2 {
		return fmt.Errorf("handler count=%d: %v", count, err)
	}
	fmt.Printf("Ordinary update waits frontend=%s canceled=2 pending=0 outcomes=1,2\n", impl)
	return nil
}
