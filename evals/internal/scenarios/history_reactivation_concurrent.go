package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	workflow "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	serverdeployment "go.temporal.io/server/api/deployment/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

var concurrentRevisions = func() []int64 {
	revisions := []int64{77, 77, 77, 77, 77, 77}
	if os.Getenv("REACTIVATION_CALLERS") == "9" {
		revisions = append(revisions, 78, 79, 80)
	}
	return revisions
}()

var concurrentPins = len(concurrentRevisions)

type ConcurrentReactivation struct {
	HistoryOptions
	phase    int
	attempts []string
	eventIDs map[string]int64
}

type reactivationBarrier struct {
	history.UnimplementedHistoryServiceServer
	client    history.HistoryServiceClient
	probe     *ConcurrentReactivation
	namespace string
	arrived   atomic.Int32
	ids       []string
	release   chan struct{}
	results   chan error
}

func (barrier *reactivationBarrier) SignalWorkflowExecution(ctx context.Context, req *history.SignalWorkflowExecutionRequest) (response *history.SignalWorkflowExecutionResponse, err error) {
	probe := barrier.probe
	signal := req.GetSignalRequest()
	count := int(barrier.arrived.Add(1))
	if count > concurrentPins {
		return nil, fmt.Errorf("unexpected reactivation attempt %d", count)
	}
	defer func() { barrier.results <- err }()
	barrier.ids[count-1] = signal.GetRequestId()
	if req.NamespaceId != probe.namespaceID || signal.GetNamespace() != barrier.namespace || signal.GetWorkflowExecution().GetWorkflowId() != probe.receiver.WorkflowId || !slices.Contains(probe.requests, signal.GetRequestId()) || signal.GetSignalName() != "reactivate-version" || signal.GetIdentity() != "history-service" || signal.GetInput() != nil || signal.GetHeader() != nil {
		return nil, fmt.Errorf("unexpected reactivation: %v", req)
	}
	if count == concurrentPins {
		close(barrier.release)
	}
	select {
	case <-barrier.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("only %d callers reached barrier", barrier.arrived.Load())
	}
	response, err = barrier.client.SignalWorkflowExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	event := response.GetLink().GetWorkflowEvent()
	ref := event.GetRequestIdRef()
	if event.GetWorkflowId() != probe.receiver.WorkflowId || event.GetRunId() != probe.receiver.RunId || event.GetNamespace() != barrier.namespace || ref.GetRequestId() != signal.GetRequestId() || ref.GetEventType() != enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
		return nil, fmt.Errorf("wrong request reference: %v", response)
	}
	return response, nil
}

func (probe *ConcurrentReactivation) Write(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("HISTORY_PEERS") == "" {
		return fmt.Errorf("concurrent reactivation requires disposable Actions databases")
	}
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	probe.namespaceID = ns.GetNamespaceInfo().GetId()
	probe.receiver, err = startOptionsRun(ctx, env, "temporal-sys-worker-deployment-version:fleet:member", "concurrent-receiver")
	if err != nil {
		return err
	}
	probe.override = &workflow.VersioningOverride{Override: &workflow.VersioningOverride_Pinned{
		Pinned: &workflow.VersioningOverride_PinnedOverride{
			Behavior: workflow.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED,
			Version:  &deployment.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: "member"},
		},
	}}
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := matching.NewMatchingServiceClient(conn)
	for _, revision := range concurrentRevisions {
		id := uuid.NewSHA1(uuid.Nil, fmt.Appendf(nil, "reactivation-signal:%d", revision)).String()
		probe.attempts = append(probe.attempts, id)
		if slices.Contains(probe.requests, id) {
			continue
		}
		probe.requests = append(probe.requests, id)
		_, err = client.SyncDeploymentUserData(ctx, &matching.SyncDeploymentUserDataRequest{
			NamespaceId: probe.namespaceID, TaskQueue: fmt.Sprintf("concurrent-pins-%d", revision), DeploymentName: "fleet",
			TaskQueueTypes: []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW},
			UpsertVersionsData: map[string]*serverdeployment.WorkerDeploymentVersionData{
				"member": {Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED, RevisionNumber: revision},
			},
		})
		if err != nil {
			return err
		}
	}
	slices.Sort(probe.requests)
	slices.Sort(probe.attempts)
	return probe.Wave(ctx, env)
}

func (probe *ConcurrentReactivation) Wave(ctx context.Context, env *Env) error {
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	dir := os.Getenv("HISTORY_PEERS")
	trace, err := os.Create(filepath.Join(dir, fmt.Sprintf("wave-%d.jsonl", probe.phase)))
	if err != nil {
		return err
	}
	defer trace.Close()
	conn, err := historyConn(context.WithValue(ctx, historyWindow{}, json.NewEncoder(trace)))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := history.NewHistoryServiceClient(conn)
	if probe.phase > 0 {
		if err := probe.persisted(ctx, env, client); err != nil {
			return fmt.Errorf("before wave %d: %w", probe.phase, err)
		}
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer listener.Close()
	if err := os.WriteFile(filepath.Join(dir, "address"), []byte(listener.Addr().String()), 0600); err != nil {
		return err
	}
	barrier := &reactivationBarrier{ids: make([]string, concurrentPins), client: client, probe: probe, namespace: env.Namespace, release: make(chan struct{}), results: make(chan error, concurrentPins)}
	server := grpc.NewServer()
	history.RegisterHistoryServiceServer(server, barrier)
	go server.Serve(listener)
	defer server.Stop()
	first := len(probe.senders)
	for index, revision := range concurrentRevisions {
		sender, err := startOptionsRun(ctx, env, fmt.Sprintf("pin-%d-%d", probe.phase, index), fmt.Sprintf("concurrent-pins-%d", revision))
		if err != nil {
			return err
		}
		probe.senders = append(probe.senders, sender)
	}
	start := make(chan struct{})
	updates := make(chan error, concurrentPins)
	for _, sender := range probe.senders[first:] {
		go func() {
			<-start
			response, err := client.UpdateWorkflowExecutionOptions(ctx, &history.UpdateWorkflowExecutionOptionsRequest{
				NamespaceId: probe.namespaceID, UpdateRequest: &wf.UpdateWorkflowExecutionOptionsRequest{
					Namespace: env.Namespace, WorkflowExecution: sender, Identity: "concurrent-pins",
					UpdateMask:               &fieldmaskpb.FieldMask{Paths: []string{"versioning_override"}},
					WorkflowExecutionOptions: &workflow.WorkflowExecutionOptions{VersioningOverride: probe.override},
				},
			})
			if err == nil && (response.GetUpdateTime() == nil || !proto.Equal(response.GetWorkflowExecutionOptions().GetVersioningOverride(), probe.override)) {
				err = fmt.Errorf("pin %s: %v", sender.WorkflowId, response)
			}
			updates <- err
		}()
	}
	close(start)
	for _, results := range []chan error{updates, barrier.results} {
		for range concurrentPins {
			select {
			case err := <-results:
				if err != nil {
					return err
				}
			case <-ctx.Done():
				return fmt.Errorf("wave %d: %d signals: %w", probe.phase, barrier.arrived.Load(), ctx.Err())
			}
		}
	}
	if err := probe.persisted(ctx, env, client); err != nil {
		return err
	}
	if int(barrier.arrived.Load()) != concurrentPins {
		return fmt.Errorf("unexpected attempt count %d", barrier.arrived.Load())
	}
	slices.Sort(barrier.ids)
	if !slices.Equal(barrier.ids, probe.attempts) {
		return fmt.Errorf("attempts %v, want %v", barrier.ids, probe.attempts)
	}
	fmt.Printf("CONCURRENT wave=%d callers=%d pins=%d signals=%d ids=%v\n", probe.phase, concurrentPins, len(probe.senders), len(probe.eventIDs), probe.requests)
	probe.phase++
	return nil
}

func (probe *ConcurrentReactivation) persisted(ctx context.Context, env *Env, client history.HistoryServiceClient) error {
	for _, sender := range probe.senders {
		state, err := client.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: probe.namespaceID, Execution: sender})
		got := state.GetDatabaseMutableState().GetExecutionInfo().GetVersioningInfo().GetVersioningOverride()
		if err != nil || !proto.Equal(got, probe.override) {
			return fmt.Errorf("pin %s: %v %v", sender.WorkflowId, got, err)
		}
	}
	state, err := client.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: probe.namespaceID, Execution: probe.receiver})
	stored := state.GetDatabaseMutableState()
	ids := stored.GetSignalRequestedIds()
	slices.Sort(ids)
	if err != nil || !slices.Equal(ids, probe.requests) || int(stored.GetExecutionInfo().GetSignalCount()) != len(probe.requests) {
		return fmt.Errorf("stored IDs %v count %d: %v", ids, stored.GetExecutionInfo().GetSignalCount(), err)
	}
	receiver := resetWorkflow{env: env, id: probe.receiver.WorkflowId}
	events, err := receiver.history(ctx, probe.receiver.RunId)
	if err != nil {
		return err
	}
	delivered := make(map[string]int64)
	for _, event := range events {
		signal := event.GetWorkflowExecutionSignaledEventAttributes()
		if signal == nil {
			continue
		}
		id := signal.GetRequestId()
		want := &historypb.WorkflowExecutionSignaledEventAttributes{SignalName: "reactivate-version", Identity: "history-service", RequestId: id}
		if !slices.Contains(probe.requests, id) || delivered[id] != 0 || event.GetEventId() <= 0 || !proto.Equal(signal, want) {
			return fmt.Errorf("unexpected signal event %v", event)
		}
		delivered[id] = event.GetEventId()
	}
	if len(delivered) != len(probe.requests) || (probe.eventIDs != nil && !maps.Equal(probe.eventIDs, delivered)) {
		return fmt.Errorf("delivered %v, expected IDs %v, original events %v", delivered, probe.requests, probe.eventIDs)
	}
	probe.eventIDs = delivered
	return nil
}
