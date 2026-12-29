package main

import (
	"context"
	"fmt"
	"os"
	"reflect"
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
)

type echoPacket struct {
	Number int64
	Score  float64
	Label  *string
	Absent *string
	Words  []string
	Tags   map[string]string
}

type signalSender struct {
	c      client.Client
	resume chan struct{}
}

func (s *signalSender) NotifyParent(ctx context.Context, packet echoPacket) (echoPacket, error) {
	info := activity.GetInfo(ctx)
	if info.Attempt != 1 {
		return echoPacket{}, fmt.Errorf("unexpected attempt %d", info.Attempt)
	}
	if err := s.c.SignalWorkflow(ctx, info.WorkflowExecution.ID, info.WorkflowExecution.RunID, "from-activity", packet); err != nil {
		return echoPacket{}, err
	}
	if s.resume != nil {
		select {
		case <-ctx.Done():
			return echoPacket{}, ctx.Err()
		case <-s.resume:
		}
	}
	return packet, nil
}

func SignalChild(ctx workflow.Context) (echoPacket, error) {
	if err := workflow.SetQueryHandler(ctx, "phase", func() (string, error) { return "waiting-for-parent", nil }); err != nil {
		return echoPacket{}, err
	}
	var packet echoPacket
	workflow.GetSignalChannel(ctx, "to-child").Receive(ctx, &packet)
	parent := workflow.GetInfo(ctx).ParentWorkflowExecution
	err := workflow.SignalExternalWorkflow(ctx, parent.ID, parent.RunID, "from-child", packet).Get(ctx, nil)
	return packet, err
}

func SignalParent(ctx workflow.Context, packet echoPacket) (echoPacket, error) {
	return signalParent(ctx, packet, false)
}

func SignalHandoffParent(ctx workflow.Context, packet echoPacket) (echoPacket, error) {
	return signalParent(ctx, packet, true)
}

func signalParent(ctx workflow.Context, packet echoPacket, handoff bool) (echoPacket, error) {
	state := "ready"
	if err := workflow.SetQueryHandler(ctx, "phase", func() (string, error) { return state, nil }); err != nil {
		return echoPacket{}, err
	}
	var gate bool
	workflow.GetSignalChannel(ctx, "begin").Receive(ctx, &gate)
	timeout := 15 * time.Second
	if handoff {
		timeout = 90 * time.Second
	}
	act := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: timeout, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}})
	var echo, incoming, returned, result echoPacket
	future := workflow.ExecuteActivity(act, "NotifyParent", packet)
	if !handoff {
		if err := future.Get(ctx, &echo); err != nil {
			return echoPacket{}, err
		}
	}
	workflow.GetSignalChannel(ctx, "from-activity").Receive(ctx, &incoming)
	if !reflect.DeepEqual(packet, incoming) {
		return echoPacket{}, fmt.Errorf("activity echo mismatch")
	}
	child := workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: "signal-child"}), SignalChild)
	if handoff {
		if err := child.GetChildWorkflowExecution().Get(ctx, nil); err != nil {
			return echoPacket{}, err
		}
		state = "child-started"
		if err := future.Get(ctx, &echo); err != nil {
			return echoPacket{}, err
		}
	}
	if !reflect.DeepEqual(packet, echo) {
		return echoPacket{}, fmt.Errorf("activity result mismatch")
	}
	if err := child.SignalChildWorkflow(ctx, "to-child", incoming).Get(ctx, nil); err != nil {
		return echoPacket{}, err
	}
	workflow.GetSignalChannel(ctx, "from-child").Receive(ctx, &returned)
	if err := child.Get(ctx, &result); err != nil {
		return echoPacket{}, err
	}
	if !reflect.DeepEqual(packet, returned) || !reflect.DeepEqual(packet, result) {
		return echoPacket{}, fmt.Errorf("child echo mismatch")
	}
	state = "round-trip-complete"
	workflow.GetSignalChannel(ctx, "finish").Receive(ctx, &gate)
	return returned, nil
}

func checkSignalEvents(h *history.History, child bool, peer, peerRun string, packet echoPacket) error {
	in, out := []string{"begin", "from-activity", "from-child", "finish"}, "to-child"
	// The child handle targets the current child by ID with ChildWorkflowOnly.
	// The external reply explicitly targets the original parent run.
	targetRun := ""
	if child {
		in, out = []string{"to-child"}, "from-child"
		targetRun = peerRun
	}
	check := converter.GetDefaultDataConverter()
	var initiated int64
	var ack, completed, childDone, activityDone int
	for i, e := range h.Events {
		if e.EventId != int64(i+1) {
			return fmt.Errorf("nonconsecutive event %d", e.EventId)
		}
		switch e.EventType {
		case enum.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED:
			a := e.GetWorkflowExecutionSignaledEventAttributes()
			if len(in) == 0 || a.SignalName != in[0] {
				return fmt.Errorf("unexpected signal %s remaining %v", a.SignalName, in)
			}
			in = in[1:]
			if a.SignalName != "begin" && a.SignalName != "finish" {
				var got echoPacket
				if check.FromPayloads(a.Input, &got) != nil || !reflect.DeepEqual(packet, got) {
					return fmt.Errorf("payload mismatch %s", a.SignalName)
				}
			}
			if a.SignalName == "to-child" || a.SignalName == "from-child" {
				if a.ExternalWorkflowExecution.GetWorkflowId() != peer || a.ExternalWorkflowExecution.GetRunId() != peerRun {
					return fmt.Errorf("wrong sender %v", a.ExternalWorkflowExecution)
				}
			}
		case enum.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED:
			a := e.GetSignalExternalWorkflowExecutionInitiatedEventAttributes()
			var got echoPacket
			if initiated != 0 || a.SignalName != out || a.ChildWorkflowOnly != !child || a.WorkflowExecution.GetWorkflowId() != peer ||
				a.WorkflowExecution.GetRunId() != targetRun || check.FromPayloads(a.Input, &got) != nil || !reflect.DeepEqual(packet, got) {
				return fmt.Errorf("wrong outgoing %s %v", out, a)
			}
			initiated = e.EventId
		case enum.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED:
			a := e.GetExternalWorkflowExecutionSignaledEventAttributes()
			if initiated == 0 || a.InitiatedEventId != initiated || a.WorkflowExecution.GetWorkflowId() != peer || a.WorkflowExecution.GetRunId() != targetRun {
				return fmt.Errorf("wrong acknowledgment %v", a)
			}
			ack++
		case enum.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
			activityDone++
		case enum.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED:
			if e.GetChildWorkflowExecutionCompletedEventAttributes().WorkflowExecution.GetRunId() != peerRun {
				return fmt.Errorf("wrong child completion")
			}
			childDone++
		case enum.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED:
			completed++
		case enum.EVENT_TYPE_WORKFLOW_TASK_FAILED, enum.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT, enum.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED:
			return fmt.Errorf("unexpected failure %v", e)
		}
	}
	want := 1
	if child {
		want = 0
	}
	if len(in) != 0 || ack != 1 || completed != 1 || activityDone != want || childDone != want {
		return fmt.Errorf("missing or extra signal chain events child=%t remaining=%v acknowledgments=%d completions=%d/%d/%d", child, in, ack, completed, activityDone, childDone)
	}
	return nil
}

func signalChain(ctx context.Context, c client.Client, ns, dir string) error {
	const id = "signal-parent"
	label := "café"
	packet := echoPacket{9007199254740993, -2.75, &label, nil, []string{"one", "", "三"}, map[string]string{"region": "east", "empty": ""}}
	w := worker.New(c, "sdk-signals", worker.Options{})
	parentFn := SignalParent
	sender := &signalSender{c: c}
	if os.Getenv("CANARY_SIGNAL_HISTORY") == "true" {
		parentFn = SignalHandoffParent
		sender.resume = make(chan struct{})
	}
	w.RegisterWorkflow(parentFn)
	w.RegisterWorkflow(SignalChild)
	w.RegisterActivity(sender)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "sdk-signals", WorkflowExecutionTimeout: 100 * time.Second}, parentFn, packet)
	if err != nil {
		return err
	}
	rid := r.GetRunID()
	var phases []string
	for i, phase := range []string{"ready", "round-trip-complete"} {
		if err := poll(ctx, func() error {
			v, err := c.QueryWorkflow(ctx, id, rid, "phase")
			if err != nil {
				return err
			}
			var got string
			if err := v.Get(&got); err != nil || got != phase {
				return fmt.Errorf("query %q want %q: %v", got, phase, err)
			}
			phases = append(phases, got)
			return nil
		}); err != nil {
			return err
		}
		if err := c.SignalWorkflow(ctx, id, rid, []string{"begin", "finish"}[i], true); err != nil {
			return err
		}
		if i == 0 && sender.resume != nil {
			if err := signalCheckpoint(ctx, c, ns, dir, rid); err != nil {
				return err
			}
			close(sender.resume)
		}
	}
	var result echoPacket
	if err := r.Get(ctx, &result); err != nil || !reflect.DeepEqual(packet, result) {
		return fmt.Errorf("signal result %+v: %v", result, err)
	}
	parent, err := collect(ctx, c, dir, id, rid)
	if err != nil {
		return err
	}
	var cid string
	for _, e := range parent.Events {
		if a := e.GetChildWorkflowExecutionStartedEventAttributes(); a != nil {
			if cid != "" || a.WorkflowExecution.GetWorkflowId() != "signal-child" {
				return fmt.Errorf("unexpected child %v", a)
			}
			cid = a.WorkflowExecution.GetRunId()
		}
	}
	child, err := collect(ctx, c, dir, "signal-child", cid)
	if err != nil {
		return err
	}
	if err := checkSignalEvents(parent, false, "signal-child", cid, packet); err != nil {
		return err
	}
	if err := checkSignalEvents(child, true, id, rid, packet); err != nil {
		return err
	}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflow(parentFn)
	replayer.RegisterWorkflow(SignalChild)
	for _, h := range []*history.History{parent, child} {
		if err := replayer.ReplayWorkflowHistory(nil, h); err != nil {
			return err
		}
	}
	if err := poll(ctx, func() error {
		page, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: ns})
		if err != nil {
			return err
		}
		if len(page.Executions) != 2 || len(page.NextPageToken) != 0 {
			return fmt.Errorf("waiting for both runs")
		}
		want := map[string]string{rid: id, cid: "signal-child"}
		for _, v := range page.Executions {
			if v.Status != enum.WORKFLOW_EXECUTION_STATUS_COMPLETED || want[v.Execution.RunId] != v.Execution.WorkflowId {
				return fmt.Errorf("unexpected visibility %v", v)
			}
			delete(want, v.Execution.RunId)
		}
		return nil
	}); err != nil {
		return err
	}
	fmt.Printf("signal chain parent=%s child=%s phases=%v events=%d/%d replay passed\n", rid, cid, phases, len(parent.Events), len(child.Events))
	if err := write(dir, "chain.json", []string{rid, cid}); err != nil {
		return err
	}
	return write(dir, "echo.json", []any{phases, result})
}
