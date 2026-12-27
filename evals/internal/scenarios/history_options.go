package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	workflow "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	serverdeployment "go.temporal.io/server/api/deployment/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

type HistoryOptions struct {
	namespaceID string
	execution   *common.WorkflowExecution
	priorities  []*common.Priority
	override    *workflow.VersioningOverride
	receiver    *common.WorkflowExecution
	senders     []*common.WorkflowExecution
	requests    []string
	changes     *receiverChanges
}

func (probe *HistoryOptions) Write(ctx context.Context, env *Env) error {
	svc := env.Client.WorkflowService()
	ns, err := svc.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	probe.execution, err = startOptionsRun(ctx, env, "options", "no-poller")
	if err != nil {
		return err
	}
	probe.namespaceID = ns.GetNamespaceInfo().GetId()
	probe.receiver, err = startOptionsRun(ctx, env, "temporal-sys-worker-deployment-version:fleet:member", "options-receiver")
	if err != nil {
		return err
	}
	var proxy *signalProxy
	if os.Getenv("OPTIONS_TRANSPORT") == "true" {
		var stop func()
		proxy, stop, err = startSignalProxy(ctx, probe.namespaceID, env, probe.receiver)
		if err != nil {
			return err
		}
		defer stop()
		probe.changes = proxy.changes
	}
	matchingConn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer matchingConn.Close()
	_, err = matching.NewMatchingServiceClient(matchingConn).SyncDeploymentUserData(ctx, &matching.SyncDeploymentUserDataRequest{
		NamespaceId: probe.namespaceID, TaskQueue: "no-poller", DeploymentName: "fleet",
		TaskQueueTypes: []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: map[string]*serverdeployment.WorkerDeploymentVersionData{
			"member": {Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, RevisionNumber: 1},
		},
	})
	if err != nil {
		return fmt.Errorf("seed Go Matching: %w", err)
	}
	trace, err := os.Create(filepath.Join(os.Getenv("HISTORY_PEERS"), "direct.jsonl"))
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
	first := &common.Priority{PriorityKey: 2, FairnessKey: "group", FairnessWeight: 1}
	merged := &common.Priority{PriorityKey: 3, FairnessKey: "group", FairnessWeight: 1}
	probe.priorities = []*common.Priority{first, merged, merged}
	pin := &workflow.VersioningOverride{Override: &workflow.VersioningOverride_Pinned{
		Pinned: &workflow.VersioningOverride_PinnedOverride{Behavior: workflow.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED},
	}}
	missing := proto.Clone(pin).(*workflow.VersioningOverride)
	missing.GetPinned().Version = &deployment.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: "missing"}
	probe.override = proto.Clone(pin).(*workflow.VersioningOverride)
	probe.override.GetPinned().Version = &deployment.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: "member"}
	for _, test := range []struct {
		path    string
		input   *workflow.WorkflowExecutionOptions
		want    *common.Priority
		changed bool
		code    codes.Code
	}{
		{"priority", &workflow.WorkflowExecutionOptions{Priority: first}, first, true, codes.OK},
		{"priority.priority_key", &workflow.WorkflowExecutionOptions{Priority: &common.Priority{PriorityKey: 3}}, merged, true, codes.OK},
		{"priority", &workflow.WorkflowExecutionOptions{Priority: merged}, merged, false, codes.OK},
		{"versioning_override.behavior", &workflow.WorkflowExecutionOptions{}, nil, false, codes.InvalidArgument},
		{"versioning_override", &workflow.WorkflowExecutionOptions{VersioningOverride: pin}, nil, false, codes.FailedPrecondition},
		{"versioning_override", &workflow.WorkflowExecutionOptions{VersioningOverride: missing}, nil, false, codes.FailedPrecondition},
		{"versioning_override", &workflow.WorkflowExecutionOptions{VersioningOverride: probe.override}, merged, true, codes.OK},
		{"versioning_override", &workflow.WorkflowExecutionOptions{VersioningOverride: pin}, merged, false, codes.OK},
	} {
		response, err := client.UpdateWorkflowExecutionOptions(ctx, &history.UpdateWorkflowExecutionOptionsRequest{
			NamespaceId: probe.namespaceID, UpdateRequest: &wf.UpdateWorkflowExecutionOptionsRequest{
				Namespace: env.Namespace, WorkflowExecution: probe.execution, Identity: "options-probe",
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{test.path}}, WorkflowExecutionOptions: test.input,
			},
		})
		if status.Code(err) != test.code || (response.GetUpdateTime() != nil) != test.changed || !proto.Equal(response.GetWorkflowExecutionOptions().GetPriority(), test.want) {
			return fmt.Errorf("options %s: %v %v", test.path, response, err)
		}
		if err == nil && test.path == "versioning_override" && !proto.Equal(response.GetWorkflowExecutionOptions().GetVersioningOverride(), probe.override) {
			return fmt.Errorf("unexpected override: %v", response)
		}
	}
	if err := probe.pinDrained(ctx, env, client, matching.NewMatchingServiceClient(matchingConn), proxy); err != nil {
		return err
	}
	return probe.ReadBack(ctx, env)
}

func startOptionsRun(ctx context.Context, env *Env, id, queue string) (*common.WorkflowExecution, error) {
	started, err := env.Client.WorkflowService().StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
		Namespace: env.Namespace, WorkflowId: id, RequestId: uuid.NewString(),
		WorkflowType: &common.WorkflowType{Name: "waitWorkflow"}, TaskQueue: &tq.TaskQueue{Name: queue},
		WorkflowRunTimeout: durationpb.New(time.Hour), WorkflowTaskTimeout: durationpb.New(10 * time.Second),
	})
	if err != nil {
		return nil, err
	}
	return &common.WorkflowExecution{WorkflowId: id, RunId: started.RunId}, nil
}

func (probe *HistoryOptions) pinDrained(ctx context.Context, env *Env, client history.HistoryServiceClient, matcher matching.MatchingServiceClient, proxy *signalProxy) error {
	pins := []drainedPin{{revision: 17, delivered: true}, {revision: 17}, {revision: 16}, {revision: 18, delivered: true}}
	if proxy != nil {
		pins = proxy.pins
	}
	for index, pin := range pins {
		revision := pin.revision
		queue := fmt.Sprintf("drained-%d", index)
		sender, err := startOptionsRun(ctx, env, queue, queue)
		if err != nil {
			return err
		}
		probe.senders = append(probe.senders, sender)
		_, err = matcher.SyncDeploymentUserData(ctx, &matching.SyncDeploymentUserDataRequest{
			NamespaceId: probe.namespaceID, TaskQueue: queue, DeploymentName: "fleet",
			TaskQueueTypes: []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW},
			UpsertVersionsData: map[string]*serverdeployment.WorkerDeploymentVersionData{
				"member": {Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED, RevisionNumber: revision},
			},
		})
		if err != nil {
			return fmt.Errorf("seed %s: %w", queue, err)
		}
		request := &history.UpdateWorkflowExecutionOptionsRequest{
			NamespaceId: probe.namespaceID, UpdateRequest: &wf.UpdateWorkflowExecutionOptionsRequest{
				Namespace: env.Namespace, WorkflowExecution: sender, Identity: "drained-probe",
				UpdateMask:               &fieldmaskpb.FieldMask{Paths: []string{"versioning_override"}},
				WorkflowExecutionOptions: &workflow.WorkflowExecutionOptions{VersioningOverride: probe.override},
			},
		}
		for attempt := range 2 {
			response, err := client.UpdateWorkflowExecutionOptions(ctx, request)
			if err != nil || (response.GetUpdateTime() != nil) != (attempt == 0) || !proto.Equal(response.GetWorkflowExecutionOptions(), request.UpdateRequest.WorkflowExecutionOptions) {
				return fmt.Errorf("pin %s attempt %d: %v %v", queue, attempt, response, err)
			}
			if proxy != nil {
				if err := proxy.verify(ctx, index); err != nil {
					return err
				}
			}
		}
		if probe.changes != nil {
			if revision == 33 {
				if err := probe.changes.replace(ctx); err != nil {
					return err
				}
			}
			continue
		}
		if pin.delivered {
			id := uuid.NewSHA1(uuid.Nil, []byte(fmt.Sprintf("reactivation-signal:%d", revision)))
			probe.requests = append(probe.requests, id.String())
		}
		if err := eventually(ctx, 10*time.Second, func() error { return probe.checkSignals(ctx, env) }); err != nil {
			return fmt.Errorf("revision %d: %w", revision, err)
		}
	}
	return nil
}

func (probe *HistoryOptions) checkSignals(ctx context.Context, env *Env) error {
	receiver := resetWorkflow{env: env, id: probe.receiver.WorkflowId}
	events, err := receiver.history(ctx, probe.receiver.RunId)
	if err != nil {
		return err
	}
	var ids []string
	for _, event := range events {
		if signal := event.GetWorkflowExecutionSignaledEventAttributes(); signal != nil {
			if signal.SignalName != "reactivate-version" || signal.Identity != "history-service" || signal.Input != nil {
				return fmt.Errorf("unexpected signal: %v", signal)
			}
			ids = append(ids, signal.RequestId)
		}
	}
	if !slices.Equal(ids, probe.requests) {
		return fmt.Errorf("delivered %v, want %v", ids, probe.requests)
	}
	return nil
}

func (probe *HistoryOptions) retrySignals(ctx context.Context, env *Env, client history.HistoryServiceClient) error {
	for _, sender := range probe.senders {
		state, err := client.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: probe.namespaceID, Execution: sender})
		got := state.GetDatabaseMutableState().GetExecutionInfo().GetVersioningInfo().GetVersioningOverride()
		if err != nil || !proto.Equal(got, probe.override) {
			return fmt.Errorf("stored pin %s: %v %v", sender.WorkflowId, got, err)
		}
	}
	if probe.changes != nil {
		return probe.checkReceiverChanges(ctx, env, client)
	}
	state, err := client.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: probe.namespaceID, Execution: probe.receiver})
	ids := state.GetDatabaseMutableState().GetSignalRequestedIds()
	if err != nil || len(ids) != len(probe.requests) {
		return fmt.Errorf("stored signal IDs %v: %v", ids, err)
	}
	for _, id := range probe.requests {
		if !slices.Contains(ids, id) {
			return fmt.Errorf("missing stored signal ID %s", id)
		}
		_, err := client.SignalWorkflowExecution(ctx, &history.SignalWorkflowExecutionRequest{
			NamespaceId: probe.namespaceID, SignalRequest: &wf.SignalWorkflowExecutionRequest{
				Namespace: env.Namespace, WorkflowExecution: &common.WorkflowExecution{WorkflowId: probe.receiver.WorkflowId},
				SignalName: "reactivate-version", Identity: "history-service", RequestId: id,
			},
		})
		if err != nil {
			return fmt.Errorf("retry signal %s: %w", id, err)
		}
	}
	if err := probe.checkSignals(ctx, env); err != nil {
		return err
	}
	fmt.Printf("REACTIVATION pins=%d delivered=%v retries=%d\n", len(probe.senders), probe.requests, len(ids))
	return nil
}

func (probe *HistoryOptions) ReadBack(ctx context.Context, env *Env) error {
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := probe.retrySignals(ctx, env, history.NewHistoryServiceClient(conn)); err != nil {
		return err
	}
	state, err := history.NewHistoryServiceClient(conn).DescribeMutableState(ctx, &history.DescribeMutableStateRequest{
		NamespaceId: probe.namespaceID, Execution: probe.execution,
	})
	info := state.GetDatabaseMutableState().GetExecutionInfo()
	if err != nil || !proto.Equal(info.GetPriority(), probe.priorities[1]) || !proto.Equal(info.GetVersioningInfo().GetVersioningOverride(), probe.override) {
		return fmt.Errorf("stored options: %v %v %v", info.GetPriority(), info.GetVersioningInfo(), err)
	}
	desc, err := env.Client.DescribeWorkflowExecution(ctx, probe.execution.WorkflowId, probe.execution.RunId)
	if err != nil || !proto.Equal(desc.GetWorkflowExecutionInfo().GetPriority(), probe.priorities[1]) {
		return fmt.Errorf("describe priority: %v %v", desc, err)
	}
	page, err := env.Client.WorkflowService().GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: env.Namespace, Execution: probe.execution})
	if err != nil || len(page.GetNextPageToken()) != 0 {
		return fmt.Errorf("expected one history page: %v", err)
	}
	count := 0
	for _, event := range page.GetHistory().GetEvents() {
		if attrs := event.GetWorkflowExecutionOptionsUpdatedEventAttributes(); attrs != nil {
			var want *workflow.VersioningOverride
			if count == 2 {
				want = probe.override
			}
			if count >= len(probe.priorities) || !proto.Equal(attrs.Priority, probe.priorities[count]) || attrs.Identity != "options-probe" || attrs.UnsetVersioningOverride != (want == nil) || !proto.Equal(attrs.VersioningOverride, want) {
				return fmt.Errorf("unexpected options event: %v", attrs)
			}
			count++
		}
	}
	if count != len(probe.priorities) {
		return fmt.Errorf("got %d options events", count)
	}
	fmt.Printf("OPTIONS events=%d priority=%d build=%s\n", count, desc.GetWorkflowExecutionInfo().GetPriority().GetPriorityKey(), info.GetVersioningInfo().GetVersioningOverride().GetPinned().GetVersion().GetBuildId())
	return nil
}
