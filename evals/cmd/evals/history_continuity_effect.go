package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	history "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
)

func reverseEffect(ctx context.Context, dir, operation string) (string, error) {
	info := activity.GetInfo(ctx)
	line := fmt.Sprintf("%s attempt=%d", operation, info.Attempt)
	if err := recordWorkerEffect(dir, info.WorkflowExecution.RunID+"-"+operation, line); err != nil {
		return "", err
	}
	if operation == "retry" && info.Attempt == 1 {
		return "", fmt.Errorf("intentional failure after durable effect")
	}
	return line, nil
}

func reverseWorkflow(dir string) func(workflow.Context) (string, error) {
	return func(ctx workflow.Context) (string, error) {
		for i := 1; i <= 7; i++ {
			workflow.GetSignalChannel(ctx, fmt.Sprintf("bounded-%d", i)).Receive(ctx, nil)
		}
		ctx = workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{
			ScheduleToCloseTimeout: 15 * time.Second,
			RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 100 * time.Millisecond, MaximumAttempts: 2},
		})
		var result string
		for _, operation := range []string{"control", "retry"} {
			if err := workflow.ExecuteLocalActivity(ctx, reverseEffect, dir, operation).Get(ctx, &result); err != nil {
				return "", err
			}
		}
		return result, nil
	}
}

func (f *continuityFixture) workerEffects(ctx context.Context, old, owner *restoreCluster) error {
	run := f.runs[0]
	initial, err := fullLocalHistory(ctx, owner.workflow, f.name, run)
	if err != nil || len(initial.GetEvents()) != 9 {
		return fmt.Errorf("expected recovered signal history: %v", err)
	}
	start := initial.Events[0].GetWorkflowExecutionStartedEventAttributes()
	queue := start.GetTaskQueue().GetName()
	if queue == "" || start.GetWorkflowType().GetName() != "SmokeWorkflow" {
		return fmt.Errorf("unexpected worker control")
	}
	dir, err := os.MkdirTemp("", "reverse-effects-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	call, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	c, err := client.DialContext(call, client.Options{HostPort: owner.address, Namespace: f.name})
	if err != nil {
		return err
	}
	defer c.Close()
	options := workflow.RegisterOptions{Name: "SmokeWorkflow"}
	w := worker.New(c, queue, worker.Options{Identity: "reverse-effects", LocalActivityWorkerOnly: true})
	w.RegisterWorkflowWithOptions(reverseWorkflow(dir), options)
	if err := w.Start(); err != nil {
		return err
	}
	var result string
	err = c.GetWorkflow(call, run.WorkflowId, run.RunId).Get(call, &result)
	w.Stop()
	if err != nil || result != "retry attempt=2" {
		return fmt.Errorf("recovered worker result=%q: %v", result, err)
	}
	final, err := fullLocalHistory(ctx, owner.workflow, f.name, run)
	if err != nil || len(final.GetEvents()) <= 9 || !proto.Equal(initial, &history.History{Events: final.Events[:9]}) {
		return fmt.Errorf("recovered history changed: %v", err)
	}
	var markers, completions int
	for _, e := range final.Events[9:] {
		if e.GetMarkerRecordedEventAttributes().GetMarkerName() == "LocalActivity" {
			markers++
		}
		if e.GetWorkflowExecutionCompletedEventAttributes() != nil {
			completions++
		}
	}
	if markers != 2 || completions != 1 {
		return fmt.Errorf("worker markers=%d completions=%d", markers, completions)
	}
	if err := awaitRestore(ctx, "worker completion replicated", func(call context.Context) error {
		got, err := fullLocalHistory(call, old.workflow, f.name, run)
		if err != nil || !proto.Equal(got, final) {
			return fmt.Errorf("former owner events=%d expected=%d: %v", len(got.GetEvents()), len(final.Events), err)
		}
		return nil
	}); err != nil {
		return err
	}
	replay := worker.NewWorkflowReplayer()
	replay.RegisterWorkflowWithOptions(reverseWorkflow(dir), options)
	if err := replay.ReplayWorkflowHistory(nil, final); err != nil {
		return err
	}
	for name, want := range map[string]string{
		"calls":                "control attempt=1\nretry attempt=1\nretry attempt=2\n",
		run.RunId + "-control": "control attempt=1\n",
		run.RunId + "-retry":   "retry attempt=1\n",
	} {
		got, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || string(got) != want {
			return fmt.Errorf("unexpected effect %s=%q: %v", name, got, err)
		}
	}
	fmt.Println("reverse worker effects verified control=1 retry=2 keyed=1+1 markers=2 completions=1")
	return nil
}
