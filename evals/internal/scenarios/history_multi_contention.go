package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	details "go.temporal.io/api/errordetails/v1"
	updatepb "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func multiContention(ctx context.Context, env *Env, service history.HistoryServiceClient, ns string, template *history.ExecuteMultiOperationRequest) error {
	callbacks, err := SetupNamespace(ctx, env.Cluster, "multi-callbacks")
	if err != nil {
		return err
	}
	defer callbacks.Close()
	if _, err := chainSQL(ctx, "", observeChain); err != nil {
		return err
	}
	for _, mode := range []string{"replace", "retry", "twice", "multi-no-retry", "multi-no-conversion", "started"} {
		target, namespace := env, ns
		if mode == "replace" || mode == "retry" {
			target = callbacks
		}
		if strings.HasPrefix(mode, "multi-") {
			other, err := setupNamespace(ctx, env.Cluster, mode, false)
			if err != nil {
				return err
			}
			defer other.Close()
			target = other
		}
		if target != env {
			desc, err := target.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: target.Namespace})
			if err != nil {
				return err
			}
			namespace = desc.NamespaceInfo.Id
		}
		req := proto.Clone(template).(*history.ExecuteMultiOperationRequest)
		req.NamespaceId, req.WorkflowId = namespace, uuid.NewString()
		start, update := req.Operations[0].GetStartWorkflow(), req.Operations[1].GetUpdateWorkflow()
		start.NamespaceId, update.NamespaceId = namespace, namespace
		start.StartRequest.Namespace, update.Request.Namespace = target.Namespace, target.Namespace
		start.StartRequest.WorkflowId, update.Request.WorkflowExecution.WorkflowId = req.WorkflowId, req.WorkflowId
		start.StartRequest.WorkflowIdConflictPolicy = enums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
		start.StartRequest.RequestId = uuid.NewString()
		if err := contendMulti(ctx, target, service, req, mode); err != nil {
			return fmt.Errorf("%s: %w", mode, err)
		}
		fmt.Printf("multi contention verified mode=%s namespace=%s\n", mode, target.Namespace)
	}
	return nil
}

func contendMulti(ctx context.Context, env *Env, service history.HistoryServiceClient, req *history.ExecuteMultiOperationRequest, mode string) error {
	options := client.StartWorkflowOptions{ID: req.WorkflowId, TaskQueue: uuid.NewString()}
	old, err := env.Client.ExecuteWorkflow(ctx, options, "updateWorkflow")
	if err != nil {
		return err
	}
	update := req.Operations[1].GetUpdateWorkflow().Request.Request
	var deliveries atomic.Int32
	links := make(chan string, 1)
	if mode == "replace" || mode == "retry" {
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			var value int
			link := request.Header.Get("Nexus-Link")
			if json.NewDecoder(request.Body).Decode(&value) != nil || value != 7 || request.Header.Get("Nexus-Operation-State") != "succeeded" {
				link = "invalid delivery"
			}
			if deliveries.Add(1) == 1 {
				links <- link
			}
			writer.WriteHeader(http.StatusOK)
		}))
		server.Listener.Close()
		server.Listener, err = net.Listen("tcp", "127.0.0.1:18988")
		if err != nil {
			return err
		}
		server.Start()
		defer server.Close()
		update.RequestId = uuid.NewString()
		update.CompletionCallbacks = []*common.Callback{{Variant: &common.Callback_Nexus_{Nexus: &common.Callback_Nexus{Url: server.URL + "/multi"}}}}
	}
	if mode == "started" {
		start := req.Operations[0].GetStartWorkflow().StartRequest
		start.WorkflowIdConflictPolicy = enums.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING
		start.TaskQueue.Name = options.TaskQueue
	}
	if mode == "replace" {
		req.Operations[0].GetStartWorkflow().StartRequest.WorkflowIdConflictPolicy = enums.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING
		bad := proto.Clone(req).(*history.ExecuteMultiOperationRequest)
		bad.Operations[1].GetUpdateWorkflow().Request.Request.Input.Name = ""
		_, err := service.ExecuteMultiOperation(ctx, bad)
		if status.Code(err) != codes.InvalidArgument {
			return fmt.Errorf("invalid replacement: %v", err)
		}
		desc, err := env.Client.DescribeWorkflowExecution(ctx, req.WorkflowId, "")
		if err != nil || desc.GetWorkflowExecutionInfo().GetExecution().GetRunId() != old.GetRunID() || desc.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return fmt.Errorf("failed replacement changed current: %v %v", desc, err)
		}
	}
	type result struct {
		response *history.ExecuteMultiOperationResponse
		err      error
	}
	ready := make(chan result, 1)
	go func() {
		response, err := service.ExecuteMultiOperation(ctx, req)
		ready <- result{response, err}
	}()
	admitted := func(run client.WorkflowRun) error {
		return eventually(ctx, 3*time.Second, func() error {
			poll, err := env.Client.WorkflowService().PollWorkflowExecutionUpdate(ctx, &wf.PollWorkflowExecutionUpdateRequest{
				Namespace: env.Namespace, UpdateRef: &updatepb.UpdateRef{WorkflowExecution: &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: run.GetRunID()}, UpdateId: update.Meta.UpdateId},
			})
			if err != nil || poll.GetStage() != enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED {
				return fmt.Errorf("admission %v: %v", poll, err)
			}
			return nil
		})
	}
	if mode != "replace" {
		current := old
		if mode == "started" {
			if err := eventually(ctx, 3*time.Second, func() error {
				desc, err := env.Client.DescribeWorkflowExecution(ctx, req.WorkflowId, "")
				id := desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()
				if err != nil || id == "" || id == old.GetRunID() {
					return fmt.Errorf("replacement not current: %v", err)
				}
				current = env.Client.GetWorkflow(ctx, req.WorkflowId, id)
				return nil
			}); err != nil {
				return err
			}
		}
		if err := admitted(current); err != nil {
			return err
		}
		if mode == "twice" || mode == "multi-no-conversion" {
			replace := proto.Clone(req).(*history.ExecuteMultiOperationRequest)
			start := replace.Operations[0].GetStartWorkflow().StartRequest
			start.RequestId, start.TaskQueue.Name = uuid.NewString(), options.TaskQueue
			start.WorkflowIdConflictPolicy = enums.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING
			other := replace.Operations[1].GetUpdateWorkflow().Request
			other.Request.Meta.UpdateId = "replacement"
			other.WaitPolicy.LifecycleStage = enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED
			response, err := service.ExecuteMultiOperation(ctx, replace)
			if err != nil || len(response.GetResponses()) != 2 || !response.Responses[0].GetStartWorkflow().GetStarted() {
				return fmt.Errorf("concurrent replacement %v: %v", response, err)
			}
			current = env.Client.GetWorkflow(ctx, req.WorkflowId, response.Responses[0].GetStartWorkflow().RunId)
			if err := admitted(current); err != nil {
				return fmt.Errorf("second %w", err)
			}
		}
		if err := env.Client.TerminateWorkflow(ctx, req.WorkflowId, current.GetRunID(), "close during admission"); err != nil {
			return err
		}
		if err := env.wantEvents(ctx, current, enums.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, 1); err != nil {
			return err
		}
	}
	answer := <-ready
	if mode != "retry" {
		wantRuns, wantSwitches := 2, 1
		if mode == "multi-no-retry" {
			wantRuns, wantSwitches = 1, 0
		}
		rows, err := chainSQL(ctx, req.WorkflowId, `
SELECT (SELECT count(*) FROM executions WHERE workflow_id=:'wid'), count(*),
       count(*) FILTER (WHERE EXISTS (SELECT FROM eval_chain_writes p WHERE p.wid=s.wid AND p.xid=s.xid AND p.source='executions' AND p.operation='UPDATE' AND p.run=s.previous)
                         AND EXISTS (SELECT FROM eval_chain_writes n WHERE n.wid=s.wid AND n.xid=s.xid AND n.source='executions' AND n.operation='INSERT' AND n.run=s.run))
FROM eval_chain_writes s JOIN current_executions c ON c.workflow_id=s.wid AND c.run_id=s.run
WHERE s.wid=:'wid' AND s.source='current_executions';`)
		if err != nil || rows != fmt.Sprintf("%d|%d|%d", wantRuns, wantSwitches, wantSwitches) {
			return fmt.Errorf("runs/switches/atomic=%s: %v", rows, err)
		}
	}
	if err := env.wantEvents(ctx, old, enums.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, 1); err != nil {
		return err
	}
	if err := env.wantEvents(ctx, old, enums.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED, 0); err != nil {
		return err
	}
	if mode != "retry" && mode != "replace" {
		want := codes.NotFound
		if mode == "twice" {
			want = codes.Aborted
		}
		st := status.Convert(answer.err)
		if st.Code() != want || len(st.Details()) != 1 {
			return fmt.Errorf("expected %s: %v %v", want, answer.response, answer.err)
		}
		failure, ok := st.Details()[0].(*details.MultiOperationExecutionFailure)
		startCode := codes.Aborted
		if mode == "started" {
			startCode = codes.OK
		}
		if !ok || len(failure.Statuses) != 2 || failure.Statuses[0].Code != int32(startCode) || failure.Statuses[1].Code != int32(want) || failure.Statuses[1].Message != "workflow update was aborted by closing workflow" {
			return fmt.Errorf("unexpected statuses %v", st.Proto())
		}
		return nil
	}
	if answer.err != nil || len(answer.response.GetResponses()) != 2 || !answer.response.Responses[0].GetStartWorkflow().GetStarted() {
		return fmt.Errorf("replacement %v: %v", answer.response, answer.err)
	}
	id := answer.response.Responses[0].GetStartWorkflow().RunId
	run := env.Client.GetWorkflow(ctx, req.WorkflowId, id)
	replay, err := service.ExecuteMultiOperation(ctx, req)
	if err != nil || len(replay.GetResponses()) != 2 || replay.Responses[0].GetStartWorkflow().GetRunId() != id || replay.Responses[0].GetStartWorkflow().GetStarted() || !proto.Equal(replay.Responses[1].GetUpdateWorkflow().GetResponse().GetOutcome(), answer.response.Responses[1].GetUpdateWorkflow().GetResponse().GetOutcome()) {
		return fmt.Errorf("replay %v: %v", replay, err)
	}
	select {
	case link := <-links:
		if !strings.Contains(link, id) || !strings.Contains(link, update.RequestId) {
			return fmt.Errorf("callback link %s", link)
		}
	case <-time.After(10 * time.Second):
		return fmt.Errorf("no callback for %s", id)
	}
	if err := eventually(ctx, 5*time.Second, func() error { return inspectUpdateCallback(ctx, req.NamespaceId, run, update.RequestId, true) }); err != nil {
		return err
	}
	if err := env.Client.SignalWorkflow(ctx, req.WorkflowId, id, finishSignal, nil); err != nil {
		return err
	}
	if err := wantResult(ctx, run, 7); err != nil {
		return err
	}
	if err := env.wantEvents(ctx, run, enums.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED, 1); err != nil {
		return err
	}
	return equal("deliveries", deliveries.Load(), int32(1))
}
