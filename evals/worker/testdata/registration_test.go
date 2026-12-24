// Overlay this file onto the pinned Go deployment client. Only the RPC transport is replaced.
package workerdeployment

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	computepb "go.temporal.io/api/compute/v1"
	enumspb "go.temporal.io/api/enums/v1"
	updatepb "go.temporal.io/api/update/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/testhooks"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"
)

type registrationHistory struct {
	history.HistoryServiceClient
	out *os.File
}

func (h *registrationHistory) write(m proto.Message) error {
	opts := protodelim.MarshalOptions{MarshalOptions: proto.MarshalOptions{Deterministic: true}}
	_, err := opts.MarshalTo(h.out, m)
	return err
}

func (h *registrationHistory) DescribeWorkflowExecution(_ context.Context, req *history.DescribeWorkflowExecutionRequest, _ ...grpc.CallOption) (*history.DescribeWorkflowExecutionResponse, error) {
	return &history.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
	}, h.write(req)
}

func (h *registrationHistory) ExecuteMultiOperation(_ context.Context, req *history.ExecuteMultiOperationRequest, _ ...grpc.CallOption) (*history.ExecuteMultiOperationResponse, error) {
	start := &history.ExecuteMultiOperationResponse_Response_StartWorkflow{
		StartWorkflow: &history.StartWorkflowExecutionResponse{},
	}
	update := &history.ExecuteMultiOperationResponse_Response_UpdateWorkflow{
		UpdateWorkflow: &history.UpdateWorkflowExecutionResponse{
			Response: &workflowservice.UpdateWorkflowExecutionResponse{
				Stage:   enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
				Outcome: &updatepb.Outcome{Value: &updatepb.Outcome_Success{Success: &commonpb.Payloads{}}},
			},
		},
	}
	return &history.ExecuteMultiOperationResponse{
		Responses: []*history.ExecuteMultiOperationResponse_Response{{Response: start}, {Response: update}},
	}, h.write(req)
}

func (h *registrationHistory) StartWorkflowExecution(_ context.Context, req *history.StartWorkflowExecutionRequest, _ ...grpc.CallOption) (*history.StartWorkflowExecutionResponse, error) {
	return &history.StartWorkflowExecutionResponse{}, h.write(req)
}

func TestRustWorkerRegistration(t *testing.T) {
	out, err := os.Create(os.Getenv("WORKER_REGISTRATION"))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	client := ClientImpl{
		logger:                           log.NewNoopLogger(),
		historyClient:                    &registrationHistory{out: out},
		maxIDLengthLimit:                 func() int { return 1000 },
		maxTaskQueuesInDeploymentVersion: func(string) int { return 123 },
		testHooks:                        testhooks.NewTestHooks(),
	}
	ns := namespace.NewLocalNamespaceForTest(&persistence.NamespaceInfo{Id: "namespace-id", Name: "customer"}, nil, "active")
	for i := range 256 {
		build := fmt.Sprintf("build:%d.%s", i, strings.Repeat("z", i))
		queue := fmt.Sprintf("队列/%d", i)
		var config *computepb.ComputeConfigSummary
		if i%2 != 0 {
			config = &computepb.ComputeConfigSummary{}
		}
		if err := client.StartWorkerDeploymentVersion(t.Context(), ns, "deployment", build, "deployment workflow parent", fmt.Sprintf("start-%d", i), "modifier", config); err != nil {
			t.Fatal(err)
		}
		for _, kind := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY, enumspb.TASK_QUEUE_TYPE_NEXUS} {
			if err := client.RegisterTaskQueueWorker(t.Context(), ns, "deployment", build, queue, kind, "matching service"); err != nil {
				t.Fatal(err)
			}
		}
	}
}
