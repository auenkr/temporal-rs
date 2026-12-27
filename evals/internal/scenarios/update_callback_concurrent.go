package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/api/historyservice/v1"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	workflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func concurrentUpdateCallbacks(ctx context.Context, env *Env, ns, next string) error {
	queue, workflowID := uuid.NewString(), uuid.NewString()
	first, second := uuid.NewString(), uuid.NewString()
	updates := []string{"", first, second, first, second, first}
	var lock sync.Mutex
	received := make(map[string][]int)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		var value int
		id := strings.TrimPrefix(req.URL.Path, "/")
		link := req.Header.Get("Nexus-Link")
		if json.NewDecoder(req.Body).Decode(&value) != nil || req.Header.Get("Nexus-Operation-State") != "succeeded" || !strings.Contains(link, workflowID) || (id != "workflow" && !strings.Contains(link, id)) {
			value = -1
		}
		lock.Lock()
		received[id] = append(received[id], value)
		lock.Unlock()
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
	ids := make([]string, len(updates))
	callbacks := make([]*commonpb.Callback, len(updates))
	for index := range updates {
		ids[index] = uuid.NewString()
		route := ids[index]
		if index == 0 {
			route = "workflow"
		}
		callbacks[index] = &commonpb.Callback{Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: server.URL + "/" + route}}}
	}
	service := env.Client.WorkflowService()
	start, err := service.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: env.Namespace, WorkflowId: workflowID, RequestId: ids[0],
		WorkflowType:        &commonpb.WorkflowType{Name: "blockedUpdateWorkflow"},
		TaskQueue:           &taskqueuepb.TaskQueue{Name: queue},
		CompletionCallbacks: callbacks[:1],
	})
	if err != nil {
		return err
	}
	run := env.Client.GetWorkflow(ctx, workflowID, start.RunId)
	execution := &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: start.RunId}
	args, err := converter.GetDefaultDataConverter().ToPayloads(2)
	if err != nil {
		return err
	}
	register := func(index int, stage enumspb.UpdateWorkflowExecutionLifecycleStage) error {
		conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		result, err := historyservice.NewHistoryServiceClient(conn).UpdateWorkflowExecution(ctx, &historyservice.UpdateWorkflowExecutionRequest{
			NamespaceId: ns,
			Request: &workflowservice.UpdateWorkflowExecutionRequest{
				Namespace: env.Namespace, WorkflowExecution: execution, WaitPolicy: &updatepb.WaitPolicy{LifecycleStage: stage},
				Request: &updatepb.Request{
					Meta: &updatepb.Meta{UpdateId: updates[index]}, RequestId: ids[index],
					Input: &updatepb.Input{Name: addUpdate, Args: args}, CompletionCallbacks: callbacks[index : index+1],
				},
			},
		})
		if err != nil {
			return err
		}
		if result.GetResponse().GetStage() != stage {
			return fmt.Errorf("request %d: got %v, want %v", index, result.GetResponse().GetStage(), stage)
		}
		return nil
	}
	const admitted = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED
	const accepted = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED
	results := make(chan error, 2)
	for _, index := range []int{1, 2} {
		go func() { results <- register(index, admitted) }()
	}
	for range 2 {
		if err := <-results; err != nil {
			return fmt.Errorf("initial admission: %w", err)
		}
	}
	for _, index := range []int{3, 3, 1} {
		if err := register(index, admitted); err != nil {
			return fmt.Errorf("buffered attachment: %w", err)
		}
	}
	poller := worker.New(env.Client, queue, worker.Options{})
	poller.RegisterWorkflow(blockedUpdateWorkflow)
	if err := poller.Start(); err != nil {
		return err
	}
	defer poller.Stop()
	for _, index := range []int{1, 2} {
		if err := register(index, accepted); err != nil {
			return fmt.Errorf("acceptance: %w", err)
		}
	}
	check := func(count int, completed, closed bool) error {
		rows, err := callbackRows(ctx, ns, run)
		if err != nil {
			return err
		}
		raw, err := hex.DecodeString(rows["root"])
		if err != nil {
			return err
		}
		var root workflowpb.WorkflowState
		if err := proto.Unmarshal(raw, &root); err != nil {
			return err
		}
		var size int64
		for index := range count {
			size += int64(proto.Size(callbacks[index]))
			key := "Callbacks#" + ids[index] + "-0"
			if index != 0 {
				key = "Updates$" + updates[index] + "$" + key
			}
			state, err := decodeCallback(rows[key])
			if err != nil || state.GetRequestId() != ids[index] || state.GetCallback().GetNexus().GetUrl() != callbacks[index].GetNexus().GetUrl() {
				return fmt.Errorf("missing or altered callback %s: %v (%v)", key, state, err)
			}
			if closed || (completed && index != 0) {
				if err := verifySuccess(state, 1); err != nil {
					return fmt.Errorf("%s: %w", key, err)
				}
			} else if state.GetStatus() != callbackpb.CALLBACK_STATUS_STANDBY {
				return fmt.Errorf("premature callback %s: %v", key, state)
			}
		}
		meta := root.GetCallbackMetadata()
		if meta.GetTotalCallbacksCount() != int64(count) || meta.GetTotalCallbacksSize() != size {
			return fmt.Errorf("aggregate usage %v, want %d callbacks and %d bytes", meta, count, size)
		}
		return nil
	}
	if err := check(4, false, false); err != nil {
		return err
	}
	if err := env.Cluster.SwapHistory(ctx, next); err != nil {
		return err
	}
	for _, index := range []int{4, 4, 3, 1, 2} {
		if err := register(index, accepted); err != nil {
			return fmt.Errorf("post-takeover attachment %d: %w", index, err)
		}
	}
	if err := register(5, accepted); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "5 callbacks already attached") {
		return fmt.Errorf("expected aggregate callback limit, got %v", err)
	}
	if err := check(5, false, false); err != nil {
		return err
	}
	for range 2 {
		if err := env.Client.SignalWorkflow(ctx, workflowID, start.RunId, "release", nil); err != nil {
			return err
		}
	}
	if err := eventually(ctx, 25*time.Second, func() error { return check(5, true, false) }); err != nil {
		return err
	}
	if err := env.Client.SignalWorkflow(ctx, workflowID, start.RunId, finishSignal, nil); err != nil {
		return err
	}
	if err := wantResult(ctx, run, 4); err != nil {
		return err
	}
	if err := eventually(ctx, 25*time.Second, func() error { return check(5, true, true) }); err != nil {
		return err
	}
	for _, kind := range []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED} {
		if err := env.wantEvents(ctx, run, kind, 2); err != nil {
			return err
		}
	}
	lock.Lock()
	defer lock.Unlock()
	if len(received) != 5 || len(received["workflow"]) != 1 || received["workflow"][0] != 4 {
		return fmt.Errorf("unexpected workflow deliveries %v", received)
	}
	for _, index := range []int{1, 2} {
		original, additional := received[ids[index]], received[ids[index+2]]
		if len(original) != 1 || len(additional) != 1 || (original[0] != 2 && original[0] != 4) || original[0] != additional[0] {
			return fmt.Errorf("unexpected update deliveries %v", received)
		}
	}
	if received[ids[1]][0] == received[ids[2]][0] {
		return fmt.Errorf("distinct updates returned the same outcome: %v", received)
	}
	fmt.Printf("verified concurrent callback registrations on %s History run=%s\n", next, start.RunId)
	return nil
}
