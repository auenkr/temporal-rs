package scenarios

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func HistoryRequestCancelDirect() Scenario {
	return Scenario{Name: "history_request_cancel_direct", Once: true, Run: runRequestCancelDirect}
}

type cancelProbe struct {
	pausedWorkflow
	closed   bool
	request  *history.RequestCancelWorkflowExecutionRequest
	original []*historypb.HistoryEvent
}

func runRequestCancelDirect(ctx context.Context, env *Env) error {
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	var probes []*cancelProbe
	for _, closed := range []bool{false, true} {
		workflow := resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "cancel-" + uuid.NewString()}
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflow.id, TaskQueue: workflow.queue}, "direct-cancel")
		if err != nil {
			return err
		}
		if err := workflow.completeTask(ctx, run.GetRunID(), closed); err != nil {
			return err
		}
		parent := &commonpb.WorkflowExecution{WorkflowId: "sender", RunId: uuid.NewString()}
		request := &history.RequestCancelWorkflowExecutionRequest{
			NamespaceId: workflow.namespaceID, ExternalWorkflowExecution: parent, ExternalInitiatedEventId: 8,
			CancelRequest: &ws.RequestCancelWorkflowExecutionRequest{
				Namespace: env.Namespace, WorkflowExecution: workflow.execution(uuid.NewString()), FirstExecutionRunId: run.GetRunID(),
				Identity: "original", Reason: "stop", RequestId: uuid.NewString(),
				Links: []*commonpb.Link{{Variant: &commonpb.Link_WorkflowEvent_{WorkflowEvent: &commonpb.Link_WorkflowEvent{
					Namespace: env.Namespace, WorkflowId: parent.WorkflowId, RunId: parent.RunId,
				}}}},
			},
		}
		probe := &cancelProbe{pausedWorkflow: pausedWorkflow{resetWorkflow: workflow, runID: run.GetRunID()}, closed: closed, request: request}
		if closed {
			probe.original, err = workflow.history(ctx, run.GetRunID())
			if err != nil {
				return err
			}
		}
		if err := probe.verifyCancel(ctx, false); err != nil {
			return fmt.Errorf("initial closed=%t: %w", closed, err)
		}
		probes = append(probes, probe)
	}
	if err := probes[0].swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	for _, probe := range probes {
		if err := probe.verifyCancel(ctx, true); err != nil {
			return fmt.Errorf("Go takeover closed=%t: %w", probe.closed, err)
		}
	}
	return nil
}

func (probe *cancelProbe) verifyCancel(ctx context.Context, takeover bool) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := history.NewHistoryServiceClient(conn)
	call := func(stage string, request *history.RequestCancelWorkflowExecutionRequest, want error) error {
		response, err := service.RequestCancelWorkflowExecution(ctx, request)
		if want == nil {
			if err != nil || !proto.Equal(response, &history.RequestCancelWorkflowExecutionResponse{}) {
				return fmt.Errorf("%s: unexpected response %v, %v", stage, response, err)
			}
		} else if err == nil || !proto.Equal(status.Convert(err).Proto(), serviceerror.ToStatus(want).Proto()) {
			return fmt.Errorf("%s: got %v, want %v", stage, err, want)
		}
		fmt.Printf("cancel probe takeover=%t stage=%s code=%s\n", takeover, stage, status.Code(err))
		return nil
	}
	guard := proto.Clone(probe.request).(*history.RequestCancelWorkflowExecutionRequest)
	guard.ChildWorkflowOnly = true
	guard.CancelRequest.FirstExecutionRunId = uuid.NewString()
	if probe.closed {
		if err := call("closed", guard, nil); err != nil {
			return err
		}
	} else {
		checkGuards := func(stage string) error {
			guard.CancelRequest.FirstExecutionRunId = uuid.NewString()
			if err := call(stage+"-chain", guard, consts.ErrWorkflowExecutionNotFound); err != nil {
				return err
			}
			guard.CancelRequest.FirstExecutionRunId = probe.runID
			return call(stage+"-parent", guard, consts.ErrWorkflowParent)
		}
		if !takeover {
			if err := checkGuards("before"); err != nil {
				return err
			}
			if err := call("initial", probe.request, nil); err != nil {
				return err
			}
		}
		if err := checkGuards("after"); err != nil {
			return err
		}
		if err := call("exact-retry", probe.request, nil); err != nil {
			return err
		}
		retry := &history.RequestCancelWorkflowExecutionRequest{NamespaceId: probe.namespaceID, CancelRequest: &ws.RequestCancelWorkflowExecutionRequest{
			Namespace: probe.env.Namespace, WorkflowExecution: probe.execution(""), RequestId: uuid.NewString(), Identity: "other", Reason: "replacement",
		}}
		if err := call("changed-retry", retry, nil); err != nil {
			return err
		}
	}
	response, err := service.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: probe.namespaceID, Execution: probe.execution(probe.runID)})
	if err != nil {
		return err
	}
	state := response.GetDatabaseMutableState()
	info := state.GetExecutionInfo()
	events, err := probe.history(ctx, probe.runID)
	if err != nil {
		return err
	}
	if state.GetNextEventId() != int64(len(events)+1) || info.GetCancelRequested() == probe.closed {
		return fmt.Errorf("events=%d next=%d requested=%t", len(events), state.GetNextEventId(), info.GetCancelRequested())
	}
	if probe.closed {
		if len(events) != 5 || events[4].GetWorkflowExecutionCompletedEventAttributes() == nil || info.GetCancelRequestId() != "" {
			return fmt.Errorf("closed execution changed: %v", events)
		}
	} else {
		inner := probe.request.CancelRequest
		want := &historypb.WorkflowExecutionCancelRequestedEventAttributes{Cause: inner.Reason, Identity: inner.Identity, ExternalInitiatedEventId: 8, ExternalWorkflowExecution: probe.request.ExternalWorkflowExecution}
		if len(events) != 6 || events[4].GetEventId() != 5 || !proto.Equal(events[4].GetWorkflowExecutionCancelRequestedEventAttributes(), want) ||
			len(events[4].Links) != 1 || !proto.Equal(events[4].Links[0], inner.Links[0]) || info.GetCancelRequestId() != inner.RequestId ||
			events[5].GetWorkflowTaskScheduledEventAttributes() == nil || info.GetWorkflowTaskScheduledEventId() != 6 {
			return fmt.Errorf("unexpected cancel linkage: request=%q scheduled=%d events=%v", info.GetCancelRequestId(), info.GetWorkflowTaskScheduledEventId(), events)
		}
	}
	if probe.original == nil {
		probe.original = events
	}
	if !proto.Equal(&historypb.History{Events: probe.original}, &historypb.History{Events: events}) {
		return fmt.Errorf("history changed on replay")
	}
	return nil
}
