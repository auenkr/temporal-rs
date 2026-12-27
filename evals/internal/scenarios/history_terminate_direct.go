package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

type terminationProbe struct {
	pausedWorkflow
	inFlight bool
	details  *commonpb.Payloads
	terminal *historypb.HistoryEvent
}

func HistoryTerminateDirect() Scenario {
	return Scenario{Name: "history_terminate_direct", Once: true, Run: runDirectTermination}
}

func runDirectTermination(ctx context.Context, env *Env) error {
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	var probes []*terminationProbe
	for _, inFlight := range []bool{false, true} {
		workflow := resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "terminate-" + uuid.NewString()}
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: workflow.id, TaskQueue: workflow.queue, WorkflowTaskTimeout: time.Minute,
		}, "direct-termination")
		if err != nil {
			return err
		}
		details, err := converter.GetDefaultDataConverter().ToPayloads("termination-details", inFlight)
		if err != nil {
			return err
		}
		probe := &terminationProbe{pausedWorkflow: pausedWorkflow{resetWorkflow: workflow, runID: run.GetRunID()}, inFlight: inFlight, details: details}
		if inFlight {
			if _, err := probe.poll(ctx, probe.runID); err != nil {
				return err
			}
		}
		if err := probe.verifyTermination(ctx, false); err != nil {
			return fmt.Errorf("initial inFlight=%t: %w", inFlight, err)
		}
		probes = append(probes, probe)
	}
	if err := probes[0].swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	for _, probe := range probes {
		if err := probe.verifyTermination(ctx, true); err != nil {
			return fmt.Errorf("Go takeover inFlight=%t: %w", probe.inFlight, err)
		}
	}
	return nil
}

func (probe *terminationProbe) verifyTermination(ctx context.Context, takeover bool) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := history.NewHistoryServiceClient(conn)
	execution := probe.execution(probe.runID)
	call := func(stage string, request *history.TerminateWorkflowExecutionRequest, want error) error {
		response, err := service.TerminateWorkflowExecution(ctx, request)
		if want == nil {
			if err != nil || !proto.Equal(response, &history.TerminateWorkflowExecutionResponse{}) {
				return fmt.Errorf("%s: unexpected response %v, %v", stage, response, err)
			}
		} else if err == nil || !proto.Equal(status.Convert(err).Proto(), serviceerror.ToStatus(want).Proto()) {
			return fmt.Errorf("%s: got %v, want %v", stage, err, want)
		}
		fmt.Printf("terminate probe inFlight=%t takeover=%t stage=%s code=%s\n", probe.inFlight, takeover, stage, status.Code(err))
		return nil
	}
	inner := &ws.TerminateWorkflowExecutionRequest{
		Namespace: probe.env.Namespace, WorkflowExecution: execution, Identity: "direct-eval", Reason: "operator stop", Details: probe.details,
	}
	request := &history.TerminateWorkflowExecutionRequest{NamespaceId: probe.namespaceID, TerminateRequest: inner}
	if !takeover {
		inner.FirstExecutionRunId = uuid.NewString()
		if err := call("wrong-chain", request, consts.ErrWorkflowExecutionNotFound); err != nil {
			return err
		}
		inner.FirstExecutionRunId = ""
		request.ChildWorkflowOnly = true
		request.ExternalWorkflowExecution = &commonpb.WorkflowExecution{WorkflowId: "other-parent", RunId: uuid.NewString()}
		if err := call("wrong-parent", request, consts.ErrWorkflowParent); err != nil {
			return err
		}
		request.ChildWorkflowOnly = false
		request.ExternalWorkflowExecution = nil
		if probe.inFlight {
			inner.WorkflowExecution = probe.execution("")
			inner.FirstExecutionRunId = probe.runID
		}
		if err := call("terminate", request, nil); err != nil {
			return err
		}
	}
	inner.WorkflowExecution = execution
	inner.FirstExecutionRunId = ""
	inner.Reason, inner.Identity, inner.Details = "replacement", "duplicate", nil
	if err := call("duplicate", request, consts.ErrWorkflowCompleted); err != nil {
		return err
	}
	response, err := service.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: probe.namespaceID, Execution: execution})
	if err != nil {
		return err
	}
	state := response.GetDatabaseMutableState()
	events, err := probe.history(ctx, probe.runID)
	if err != nil {
		return err
	}
	count := 3
	if probe.inFlight {
		count = 5
	}
	if len(events) != count || state.GetNextEventId() != int64(count+1) || state.GetExecutionState().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED {
		return fmt.Errorf("events=%d next=%d status=%v", len(events), state.GetNextEventId(), state.GetExecutionState().GetStatus())
	}
	if probe.inFlight {
		failed := events[3].GetWorkflowTaskFailedEventAttributes()
		if failed.GetCause() != enumspb.WORKFLOW_TASK_FAILED_CAUSE_FORCE_CLOSE_COMMAND || failed.GetScheduledEventId() != 2 || failed.GetStartedEventId() != 3 {
			return fmt.Errorf("unexpected force close: %v", events[3])
		}
	}
	last := events[count-1]
	want := &historypb.WorkflowExecutionTerminatedEventAttributes{Reason: "operator stop", Identity: "direct-eval", Details: probe.details}
	if last.GetEventId() != int64(count) || !proto.Equal(last.GetWorkflowExecutionTerminatedEventAttributes(), want) || last.GetEventTime() == nil || !proto.Equal(state.GetExecutionInfo().GetCloseTime(), last.GetEventTime()) {
		return fmt.Errorf("termination event=%v close time=%v", last, state.GetExecutionInfo().GetCloseTime())
	}
	if takeover && !proto.Equal(probe.terminal, last) {
		return fmt.Errorf("termination changed across takeover: %v -> %v", probe.terminal, last)
	}
	probe.terminal = last
	fmt.Printf("terminate probe inFlight=%t takeover=%t events=%d status=terminated\n", probe.inFlight, takeover, count)
	return nil
}
