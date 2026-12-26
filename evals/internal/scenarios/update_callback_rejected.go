package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	workflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func rejectedUpdateCallback(ctx context.Context, env *Env, ns, next string) error {
	const reason = "validator rejected update after reset"
	var reject atomic.Bool
	target := func(ctx workflow.Context) (int, error) {
		err := workflow.SetUpdateHandlerWithOptions(ctx, addUpdate, func(handler workflow.Context) (int, error) {
			workflow.GetSignalChannel(handler, "release").Receive(handler, nil)
			return 1, nil
		}, workflow.UpdateHandlerOptions{Validator: func() error {
			if reject.Load() {
				return errors.New(reason)
			}
			return nil
		}})
		if err != nil {
			return 0, err
		}
		workflow.GetSignalChannel(ctx, finishSignal).Receive(ctx, nil)
		return 0, nil
	}
	var deliveries atomic.Int32
	delivered := make(chan error, 1)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		var failure struct{ Message string }
		err := json.NewDecoder(req.Body).Decode(&failure)
		if err == nil && (failure.Message != reason || req.Header.Get("Nexus-Operation-State") != "failed" || req.Header.Get("Nexus-Link") != "" || req.Header.Get("Nexus-Operation-Start-Time") != "" || req.Header.Get("Nexus-Operation-Close-Time") != "") {
			err = fmt.Errorf("unexpected rejection: %+v headers %v", failure, req.Header)
		}
		if deliveries.Add(1) == 1 {
			delivered <- err
		}
		writer.WriteHeader(http.StatusOK)
	}))
	server.Listener.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:18988")
	if err != nil {
		return err
	}
	server.Listener = listener
	server.Start()
	defer server.Close()
	queue, id, requestID := uuid.NewString(), uuid.NewString(), uuid.NewString()
	startWorker := func() (worker.Worker, error) {
		poller := worker.New(env.Client, queue, worker.Options{})
		poller.RegisterWorkflowWithOptions(target, workflow.RegisterOptions{Name: "rejectedUpdate"})
		return poller, poller.Start()
	}
	first, err := startWorker()
	if err != nil {
		return err
	}
	defer func() {
		if first != nil {
			first.Stop()
		}
	}()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "rejectedUpdate")
	if err != nil {
		return err
	}
	if err := eventually(ctx, 15*time.Second, func() error {
		return env.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 1)
	}); err != nil {
		return err
	}
	service := env.Client.WorkflowService()
	execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	request := &workflowservice.UpdateWorkflowExecutionRequest{
		Namespace: env.Namespace, WorkflowExecution: execution,
		WaitPolicy: &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED},
		Request: &updatepb.Request{
			Meta: &updatepb.Meta{UpdateId: id}, RequestId: requestID, Input: &updatepb.Input{Name: addUpdate},
			CompletionCallbacks: []*commonpb.Callback{{Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: server.URL + "/reject"}}}},
		},
	}
	response, err := service.UpdateWorkflowExecution(ctx, request)
	if err != nil || response.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED {
		return fmt.Errorf("initial acceptance %v: %v", response, err)
	}
	first.Stop()
	first = nil
	reject.Store(true)
	reset, err := env.Client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace: env.Namespace, WorkflowExecution: execution, Reason: reason, RequestId: uuid.NewString(), WorkflowTaskFinishEventId: 4,
	})
	if err != nil {
		return err
	}
	reapplied := env.Client.GetWorkflow(ctx, run.GetID(), reset.RunId)
	if err := inspectUpdateCallback(ctx, ns, reapplied, requestID, false); err != nil {
		return err
	}
	if err := env.Cluster.SwapHistory(ctx, next); err != nil {
		return err
	}
	second, err := startWorker()
	if err != nil {
		return err
	}
	defer second.Stop()
	select {
	case err := <-delivered:
		if err != nil {
			return err
		}
	case <-time.After(25 * time.Second):
		return fmt.Errorf("no rejection callback for reset run %s", reset.RunId)
	}
	if err := eventually(ctx, 10*time.Second, func() error {
		return inspectUpdateCallback(ctx, ns, reapplied, requestID, true)
	}); err != nil {
		return err
	}
	execution.RunId = reset.RunId
	request.Request.Meta.UpdateId = uuid.NewString()
	request.Request.RequestId = uuid.NewString()
	response, err = service.UpdateWorkflowExecution(ctx, request)
	if err != nil || response.GetOutcome().GetFailure().GetMessage() != reason || response.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED {
		return fmt.Errorf("ordinary rejection %v: %v", response, err)
	}
	if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := env.Client.SignalWorkflow(ctx, run.GetID(), reset.RunId, finishSignal, nil); err != nil {
		return err
	}
	if err := wantResult(ctx, reapplied, 0); err != nil {
		return err
	}
	rows, err := callbackRows(ctx, ns, reapplied)
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(rows["Updates#"+id])
	if err != nil {
		return err
	}
	var state workflowpb.UpdateState
	if err := proto.Unmarshal(data, &state); err != nil || state.GetRejectionFailure().GetMessage() != reason || rows["Updates#"+request.Request.Meta.UpdateId] != "" {
		return fmt.Errorf("persisted rejection %v: %v", &state, err)
	}
	for kind, count := range map[enumspb.EventType]int{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED: 1, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED: 0, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED: 0} {
		if err := env.wantEvents(ctx, reapplied, kind, count); err != nil {
			return err
		}
	}
	fmt.Printf("verified reapplied and ordinary rejection on %s run=%s\n", next, reset.RunId)
	return equal("rejection deliveries", deliveries.Load(), int32(1))
}
