package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
)

func openSessionWorkflow(ctx workflow.Context) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 3 * time.Minute, ScheduleToCloseTimeout: 4 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	session, err := workflow.CreateSession(ctx, &workflow.SessionOptions{
		CreationTimeout: time.Minute, ExecutionTimeout: 5 * time.Minute, HeartbeatTimeout: 90 * time.Second,
	})
	if err != nil {
		return "", err
	}
	defer workflow.CompleteSession(session)
	id := workflow.GetSessionInfo(session).SessionID
	for index := range 3 {
		if err := workflow.ExecuteActivity(session, "OpenDelivery", index).Get(session, nil); err != nil {
			return "", err
		}
		if info := workflow.GetSessionInfo(session); info.SessionID != id || info.SessionState != workflow.SessionStateOpen {
			return "", fmt.Errorf("lost session at delivery %d", index)
		}
	}
	return id, nil
}

func openSessionPair(ctx context.Context, ns, addr string, first, second wf.WorkflowServiceClient, replace func() error) error {
	if err := sdkOpenSession(ctx, ns, addr, first, second, replace); err != nil {
		return fmt.Errorf("open SDK session: %w", err)
	}
	return populatedSessionDrain(ctx, ns, second, first)
}

func sdkOpenSession(ctx context.Context, ns, addr string, first, second wf.WorkflowServiceClient, replace func() error) error {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	sdk, err := client.DialContext(ctx, client.Options{HostPort: addr, Namespace: ns, Identity: uuid.NewString()})
	if err != nil {
		return err
	}
	defer sdk.Close()
	name := "open-" + uuid.NewString()
	w := worker.New(sdk, name, worker.Options{EnableSessionWorker: true, WorkerStopTimeout: 20 * time.Second, DisableRegistrationAliasing: true})
	w.RegisterWorkflowWithOptions(openSessionWorkflow, workflow.RegisterOptions{Name: "OpenSession"})
	held, resume := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	var queues []string
	w.RegisterActivityWithOptions(func(call context.Context, index int) error {
		info := activity.GetInfo(call)
		mu.Lock()
		n := len(queues)
		queues = append(queues, info.TaskQueue)
		mu.Unlock()
		if n != index || info.Attempt != 1 {
			return fmt.Errorf("unexpected activity %d index=%d attempt=%d", n, index, info.Attempt)
		}
		if index == 1 {
			close(held)
			select {
			case <-resume:
			case <-call.Done():
				return call.Err()
			}
		}
		return nil
	}, activity.RegisterOptions{Name: "OpenDelivery"})
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	run, err := sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: name, WorkflowExecutionTimeout: 6 * time.Minute}, "OpenSession")
	if err != nil {
		return err
	}
	ex := &common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	select {
	case <-held:
	case <-ctx.Done():
		return ctx.Err()
	}
	fmt.Printf("Open SDK session holding run=%s\n", ex.RunId)
	if err := replace(); err != nil {
		close(resume)
		return err
	}
	close(resume)
	var id string
	if err := run.Get(ctx, &id); err != nil || id == "" {
		return fmt.Errorf("session result %q: %v", id, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(queues) != 3 || queues[0] == "" || queues[0] == name || queues[0] != queues[1] || queues[0] != queues[2] {
		return fmt.Errorf("lost affinity %v", queues)
	}
	h, err := fullLocalHistory(ctx, first, ns, ex)
	if err != nil {
		return err
	}
	other, err := fullLocalHistory(ctx, second, ns, ex)
	if err != nil || !proto.Equal(h, other) {
		return fmt.Errorf("open session history mismatch: %v", err)
	}
	var scheduled, completed int
	var pending int64
	for _, e := range h.Events {
		if a := e.GetActivityTaskScheduledEventAttributes(); a.GetActivityType().GetName() == "OpenDelivery" {
			if pending != 0 || a.GetTaskQueue().GetName() != queues[0] {
				return fmt.Errorf("unexpected session schedule %v", e)
			}
			pending = e.EventId
			scheduled++
		}
		if a := e.GetActivityTaskCompletedEventAttributes(); pending != 0 && a.GetScheduledEventId() == pending {
			completed++
			pending = 0
		}
	}
	if scheduled != 3 || completed != 3 {
		return fmt.Errorf("session schedules=%d completions=%d", scheduled, completed)
	}
	fmt.Printf("Open SDK session verified run=%s session=%s deliveries=3\n", ex.RunId, id)
	return nil
}
