package main

import (
	"context"
	"fmt"
	"os"

	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

// Exercise each close both behind a source gate and in the healthy tail.
func terminalProbe(i int) string {
	if os.Getenv("RAW_CANCEL_PARALLEL") == "true" {
		switch i {
		case 7, 69:
			return "parallel"
		case 8, 70:
			return "inflight"
		case 9, 71:
			return "backoff"
		case 10, 72:
			return "buffered"
		case 11, 73:
			return "commands"
		case 12, 74:
			return "no-beat"
		case 13, 75:
			return "timeout"
		case 14, 76:
			return "exhausted"
		case 15, 77:
			return "cutoff"
		case 16, 78:
			return "expired"
		case 17, 79:
			return "parallel-timeouts"
		case 18, 80:
			return "buffered-timeouts"
		case 19, 81:
			return "completed-timeouts"
		case 20, 82:
			return "failed-timeouts"
		case 21, 83:
			return "drained-completed"
		case 22, 84:
			return "drained-failed"
		case 23, 85:
			return "timer-free-completed"
		case 24, 86:
			return "timer-free-failed"
		case 25, 26, 32, 33:
			if lowBlockCount() == 64 {
				if i == 25 || i == 33 {
					return "continue"
				}
				return "continued"
			}
		}
	}
	if os.Getenv("RAW_CANCEL_WORK") == "true" {
		switch i {
		case 5, 67:
			return "cycles"
		case 6, 68:
			return "pending"
		}
	}
	if os.Getenv("RAW_TERMINAL_SHAPES") == "true" {
		switch i {
		case 2, 64:
			return "failed"
		case 3, 65:
			return "canceled"
		case 4, 66:
			return "requested"
		}
	}
	return ""
}

func closeTerminalProbe(ctx context.Context, source *restoreCluster, req *wf.StartWorkflowExecutionRequest, run *common.WorkflowExecution, kind string) (*history.History, error) {
	if cancelWorkKind(kind) {
		return cancelWorkProbe(ctx, source, req, run, kind)
	}
	count := 5
	if kind == "requested" {
		count++
		if _, err := source.workflow.RequestCancelWorkflowExecution(ctx, &wf.RequestCancelWorkflowExecutionRequest{
			Namespace: req.Namespace, WorkflowExecution: run, Identity: req.Identity, RequestId: run.RunId,
		}); err != nil {
			return nil, fmt.Errorf("request probe cancellation: %w", err)
		}
	}
	// smokeStartRequest creates a private UUID queue for this one execution.
	task, err := source.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{
		Namespace: req.Namespace, Identity: req.Identity, TaskQueue: req.TaskQueue,
	})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || len(task.GetTaskToken()) == 0 {
		return nil, fmt.Errorf("poll %s probe: %v", kind, err)
	}
	cmd := &command.Command{CommandType: api.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION, Attributes: &command.Command_CancelWorkflowExecutionCommandAttributes{
		CancelWorkflowExecutionCommandAttributes: &command.CancelWorkflowExecutionCommandAttributes{},
	}}
	if kind == "failed" {
		cmd = &command.Command{CommandType: api.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION, Attributes: &command.Command_FailWorkflowExecutionCommandAttributes{
			FailWorkflowExecutionCommandAttributes: &command.FailWorkflowExecutionCommandAttributes{Failure: &failure.Failure{
				Message: run.RunId, FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Probe"}},
			}},
		}}
	}
	if _, err := source.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: req.Namespace, Identity: req.Identity, TaskToken: task.TaskToken, Commands: []*command.Command{cmd},
	}); err != nil {
		return nil, fmt.Errorf("close %s probe: %w", kind, err)
	}
	want, err := fullLocalHistory(ctx, source.workflow, req.Namespace, run)
	if err != nil || len(want.GetEvents()) != count {
		return nil, fmt.Errorf("unexpected %s probe length %d: %v", kind, len(want.GetEvents()), err)
	}
	last := want.Events[count-1]
	link := last.GetWorkflowExecutionCanceledEventAttributes().GetWorkflowTaskCompletedEventId()
	if kind == "failed" {
		link = last.GetWorkflowExecutionFailedEventAttributes().GetWorkflowTaskCompletedEventId()
	}
	if link != int64(count-1) || (kind == "requested" && want.Events[2].GetWorkflowExecutionCancelRequestedEventAttributes() == nil) {
		return nil, fmt.Errorf("wrong %s close or task link", kind)
	}
	return want, nil
}

func (b *rawBootstrap) lookupProbe() *common.WorkflowExecution {
	if b.next != nil {
		return b.run
	}
	return &common.WorkflowExecution{WorkflowId: b.run.WorkflowId}
}

func (r *rawProcess) replayTerminalProbes(ctx context.Context) error {
	ctx = metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := hs.NewHistoryServiceClient(conn)
	for i, probe := range r.probes {
		kind := terminalProbe(i)
		if kind == "" {
			continue
		}
		event, ok := r.probeIDs.Load(probe.run.RunId)
		req := new(hs.ReplicateWorkflowStateRequest)
		if !ok || proto.Unmarshal(event.(*rawReport).Page, req) != nil || req.GetWorkflowState().GetExecutionState().GetRunId() != probe.run.RunId {
			return fmt.Errorf("missing %s LOW snapshot %d", kind, i)
		}
		before, err := probe.storage(ctx)
		if err != nil || before == "" {
			return fmt.Errorf("missing %s storage: %v", kind, err)
		}
		if _, err := client.ReplicateWorkflowState(ctx, req); err != nil {
			return fmt.Errorf("duplicate %s: %w", kind, err)
		}
		after, err := probe.storage(ctx)
		if err != nil || before != after {
			return fmt.Errorf("duplicate %s changed storage: %v", kind, err)
		}
		rows, err := probe.rows(ctx)
		ownership := "1|1|1"
		if probe.next != nil {
			ownership = "1|0|1"
		}
		if err != nil || rows != ownership {
			return fmt.Errorf("unexpected %s ownership %s: %v", kind, rows, err)
		}
		got, err := fullLocalHistory(ctx, probe.receiver.workflow, probe.name, probe.lookupProbe())
		if err != nil || !proto.Equal(got, probe.want) {
			return fmt.Errorf("wrong %s current history: %v", kind, err)
		}
		if cancelWorkKind(kind) || kind == "continue" || kind == "continued" {
			if err := checkCancelWork(ctx, client, probe, req.WorkflowState, kind); err != nil {
				return err
			}
		}
		if i == 33 && kind == "continue" {
			if err := r.checkEarlyOwner(ctx, probe.next, false); err != nil {
				return err
			}
		}
		fmt.Printf("terminal LOW probe=%d kind=%s events=%d duplicate unchanged current=%t\n", i, kind, len(got.Events), probe.next == nil)
	}
	return nil
}
