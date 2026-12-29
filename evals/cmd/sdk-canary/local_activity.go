package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type localChoice struct {
	Value   int
	Even    bool
	Attempt int32
}

func recordCall(ctx context.Context, name string) error {
	info := activity.GetInfo(ctx)
	path := filepath.Join(os.Args[2], info.WorkflowExecution.ID+".calls")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = fmt.Fprintf(f, "%s %s %d %d\n", info.WorkflowExecution.RunID, name, info.Attempt, os.Getpid())
	return err
}

func DecideLocal(ctx context.Context, value int) (localChoice, error) {
	if err := recordCall(ctx, "local"); err != nil {
		return localChoice{}, err
	}
	attempt := activity.GetInfo(ctx).Attempt
	if os.Getenv("CANARY_LOCAL_LOSS") == "true" && os.Getenv("CANARY_APP_ATTEMPT") == "1" {
		// The closed callback ledger is the barrier. Never return a result to
		// this worker, even if the driver fails before sending SIGKILL.
		select {}
	}
	if value == 42 && attempt == 1 {
		return localChoice{}, errors.New("retry local decision once")
	}
	return localChoice{value, value%2 == 0, attempt}, nil
}

func EchoEven(ctx context.Context, choice localChoice) (localChoice, error) {
	return choice, recordCall(ctx, "EchoEven")
}

func EchoOdd(ctx context.Context, choice localChoice) (localChoice, error) {
	return choice, recordCall(ctx, "EchoOdd")
}

func LocalDecision(ctx workflow.Context, value int) (localChoice, error) {
	var choice localChoice
	local := workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{
		ScheduleToCloseTimeout: 15 * time.Second,
		RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 100 * time.Millisecond, MaximumAttempts: 2},
	})
	if err := workflow.ExecuteLocalActivity(local, DecideLocal, value).Get(ctx, &choice); err != nil {
		return localChoice{}, err
	}
	var resume bool
	workflow.GetSignalChannel(ctx, "resume").Receive(ctx, &resume)
	action := EchoOdd
	if choice.Even {
		action = EchoEven
	}
	remote := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 15 * time.Second, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}})
	var result localChoice
	err := workflow.ExecuteActivity(remote, action, choice).Get(ctx, &result)
	return result, err
}

func localWorker(c client.Client) error {
	w := worker.New(c, "sdk-local", worker.Options{Identity: appIdentity(os.Getpid())})
	w.RegisterWorkflow(LocalDecision)
	w.RegisterActivity(DecideLocal)
	w.RegisterActivity(EchoEven)
	w.RegisterActivity(EchoOdd)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	_, err := io.Copy(io.Discard, os.Stdin)
	return err
}

func localCanary(ctx context.Context, c client.Client, dir string) error {
	if err := os.Mkdir(filepath.Join(dir, "application"), 0700); err != nil {
		return err
	}
	if os.Getenv("CANARY_LOCAL_HISTORY") == "true" {
		return localRound(ctx, c, dir, localChoice{42, true, 2})
	}
	for _, want := range []localChoice{{41, false, 1}, {42, true, 2}} {
		if err := localRound(ctx, c, dir, want); err != nil {
			return err
		}
	}
	return nil
}

func killBeforeMarker(ctx context.Context, c client.Client, dir, id, rid string, app *appProcess) error {
	pid := app.cmd.Process.Pid
	if err := poll(ctx, func() error {
		b, err := os.ReadFile(filepath.Join(dir, id+".calls"))
		if err != nil {
			return err
		}
		if string(b) != fmt.Sprintf("%s local 1 %d\n", rid, pid) {
			return fmt.Errorf("unexpected local barrier %q", b)
		}
		return nil
	}); err != nil {
		return err
	}
	for _, phase := range []string{"blocked", "reaped"} {
		path := filepath.Join(dir, id+"-"+phase)
		if err := os.Mkdir(path, 0700); err != nil {
			return err
		}
		h, err := collect(ctx, c, path, id, rid)
		if err != nil {
			return err
		}
		if len(h.Events) != 3 || h.Events[0].EventType != enum.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED ||
			h.Events[1].EventType != enum.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED ||
			h.Events[2].GetWorkflowTaskStartedEventAttributes().GetIdentity() != appIdentity(pid) || h.Events[2].EventId != 3 {
			return fmt.Errorf("%s expected only start, schedule and first task pickup: %v", phase, h)
		}
		if phase == "blocked" {
			if err := app.cmd.Process.Kill(); err != nil {
				return err
			}
			err = app.cmd.Wait()
			if _, ok := err.(*exec.ExitError); !ok || app.cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				return fmt.Errorf("unexpected worker exit: %v", err)
			}
		}
	}
	fmt.Printf("%s run=%s pid=%d SIGKILL before marker\n", id, rid, pid)
	return write(dir, id+".death", []any{rid, pid, "SIGKILL"})
}

func verifyLocalPrefix(path string, h *history.History) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var open history.History
	if err := protojson.Unmarshal(raw, &open); err != nil {
		return err
	}
	n := len(open.Events)
	if n == 0 || n >= len(h.Events) || open.Events[n-1].GetMarkerRecordedEventAttributes().GetMarkerName() != "LocalActivity" ||
		!proto.Equal(&open, &history.History{Events: h.Events[:n]}) {
		return fmt.Errorf("changed local marker prefix %s", path)
	}
	return nil
}

func localRound(ctx context.Context, c client.Client, dir string, want localChoice) error {
	id := fmt.Sprintf("local-%d", want.Value)
	first, err := startApp(ctx, id, 1)
	if err != nil {
		return err
	}
	defer first.stop()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "sdk-local", WorkflowExecutionTimeout: 90 * time.Second}, LocalDecision, want.Value)
	if err != nil {
		return err
	}
	rid := run.GetRunID()
	waitMarker := func() error {
		it := c.GetWorkflowHistory(ctx, id, rid, false, enum.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for it.HasNext() {
			e, err := it.Next()
			if err != nil {
				return err
			}
			if e.GetMarkerRecordedEventAttributes().GetMarkerName() == "LocalActivity" {
				return nil
			}
		}
		return errors.New("waiting for local marker")
	}
	loss := os.Getenv("CANARY_LOCAL_LOSS") == "true"
	if loss {
		if err := killBeforeMarker(ctx, c, dir, id, rid, first); err != nil {
			return err
		}
	} else {
		if err := poll(ctx, waitMarker); err != nil {
			return err
		}
		first.stop()
		if !first.cmd.ProcessState.Success() {
			return fmt.Errorf("first worker failed: %v", first.cmd.ProcessState)
		}
		if os.Getenv("CANARY_LOCAL_HISTORY") == "true" {
			if err := handoff(ctx, c, dir, id, rid, ""); err != nil {
				return err
			}
		}
	}
	second, err := startApp(ctx, id, 2)
	if err != nil {
		return err
	}
	defer second.stop()
	if first.cmd.Process.Pid == second.cmd.Process.Pid {
		return errors.New("worker PID reused")
	}
	if loss {
		if err := poll(ctx, waitMarker); err != nil {
			return err
		}
	}
	if err := c.SignalWorkflow(ctx, id, rid, "resume", true); err != nil {
		return err
	}
	var result localChoice
	if err := run.Get(ctx, &result); err != nil || result != want {
		return fmt.Errorf("%s result %+v expected %+v: %v", id, result, want, err)
	}
	second.stop()
	if !second.cmd.ProcessState.Success() {
		return fmt.Errorf("replacement worker failed: %v", second.cmd.ProcessState)
	}
	h, err := collect(ctx, c, dir, id, rid)
	if err != nil {
		return err
	}
	action := "EchoOdd"
	if want.Even {
		action = "EchoEven"
	}
	var trace string
	dc := converter.GetDefaultDataConverter()
	for _, e := range h.Events {
		switch e.EventType {
		case enum.EVENT_TYPE_MARKER_RECORDED:
			m := e.GetMarkerRecordedEventAttributes()
			var choice localChoice
			if m.MarkerName != "LocalActivity" || dc.FromPayloads(m.Details["result"], &choice) != nil || choice != want || m.Failure != nil {
				return fmt.Errorf("invalid local marker %v", m)
			}
			trace += "marker "
		case enum.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED:
			trace += "resume "
		case enum.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
			a := e.GetActivityTaskScheduledEventAttributes()
			var input localChoice
			if a.ActivityType.Name != action || dc.FromPayloads(a.Input, &input) != nil || input != want {
				return fmt.Errorf("wrong remote action %v", a)
			}
			trace += "remote "
		case enum.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
			trace += "echo "
		case enum.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED:
			trace += "closed"
		case enum.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT:
			a := e.GetWorkflowTaskTimedOutEventAttributes()
			if !loss || a.StartedEventId != 3 || a.ScheduledEventId != 2 || a.TimeoutType != enum.TIMEOUT_TYPE_START_TO_CLOSE {
				return fmt.Errorf("unexpected task timeout %v", e)
			}
			trace += "timeout "
		case enum.EVENT_TYPE_WORKFLOW_TASK_FAILED, enum.EVENT_TYPE_TIMER_STARTED:
			return fmt.Errorf("unexpected event %v", e)
		}
	}
	wantTrace := "marker resume remote echo closed"
	if loss {
		wantTrace = "timeout " + wantTrace
	}
	if trace != wantTrace {
		return fmt.Errorf("unexpected trace %q", trace)
	}
	if os.Getenv("CANARY_LOCAL_HISTORY") == "true" {
		if err := poll(ctx, func() error {
			page, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: os.Args[1], Query: "WorkflowId = '" + id + "'"})
			if err != nil {
				return err
			}
			if len(page.Executions) != 1 || page.Executions[0].Execution.GetRunId() != rid || page.Executions[0].Status != enum.WORKFLOW_EXECUTION_STATUS_COMPLETED {
				return errors.New("waiting for closed local visibility")
			}
			return nil
		}); err != nil {
			return err
		}
		for _, phase := range []string{"before", "after"} {
			path := filepath.Join(dir, "live", id+"-"+phase+"-open", rid+".json")
			if err := verifyLocalPrefix(path, h); err != nil {
				return err
			}
		}
	}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflow(LocalDecision)
	if err := replayer.ReplayWorkflowHistory(nil, h); err != nil {
		return err
	}
	var expected string
	localPID := first.cmd.Process.Pid
	if loss {
		expected = fmt.Sprintf("%s local 1 %d\n", rid, localPID)
		localPID = second.cmd.Process.Pid
	}
	for i := int32(1); i <= want.Attempt; i++ {
		expected += fmt.Sprintf("%s local %d %d\n", rid, i, localPID)
	}
	expected += fmt.Sprintf("%s %s 1 %d\n", rid, action, second.cmd.Process.Pid)
	actual, err := os.ReadFile(filepath.Join(dir, id+".calls"))
	if err != nil || string(actual) != expected {
		return fmt.Errorf("callback ledger %q expected %q: %v", actual, expected, err)
	}
	fmt.Printf("%s %s %+v %s %s replay passed\n", id, rid, result, action, trace)
	return write(dir, id+".result", []any{result, action, trace})
}
