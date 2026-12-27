package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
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
}

func (probe *HistoryOptions) Write(ctx context.Context, env *Env) error {
	svc := env.Client.WorkflowService()
	ns, err := svc.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	started, err := svc.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
		Namespace: env.Namespace, WorkflowId: "options", RequestId: uuid.NewString(),
		WorkflowType: &common.WorkflowType{Name: "waitWorkflow"}, TaskQueue: &tq.TaskQueue{Name: "no-poller"},
		WorkflowRunTimeout: durationpb.New(time.Hour), WorkflowTaskTimeout: durationpb.New(10 * time.Second),
	})
	if err != nil {
		return err
	}
	probe.execution = &common.WorkflowExecution{WorkflowId: "options", RunId: started.RunId}
	probe.namespaceID = ns.GetNamespaceInfo().GetId()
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
	return probe.ReadBack(ctx, env)
}

func (probe *HistoryOptions) ReadBack(ctx context.Context, env *Env) error {
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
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
