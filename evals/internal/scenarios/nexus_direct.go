package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/api/workflowservice/v1/workflowservicenexus"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func NexusDirect() Scenario {
	return Scenario{Name: "nexus_standalone", Once: true, Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		id := ns.GetNamespaceInfo().GetId()
		file, err := os.Create(filepath.Join(os.Getenv("HISTORY_PEERS"), "nexus.jsonl"))
		if err != nil {
			return err
		}
		defer file.Close()
		ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(io.MultiWriter(file, os.Stdout)))
		conn, err := historyConn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		client := historyservice.NewHistoryServiceClient(conn)
		service := workflowservicenexus.TemporalAPIWorkflowserviceV1WorkflowService.ServiceName
		operation := "SignalWithStartWorkflowExecution"
		workflow := "direct-" + uuid.NewString()
		shard := common.WorkflowIDToHistoryShard(id, workflow, 4)
		input := &workflowservice.SignalWithStartWorkflowExecutionRequest{
			Namespace: env.Namespace, WorkflowId: workflow, RequestId: uuid.NewString(), SignalName: "direct-signal",
			WorkflowType: &commonpb.WorkflowType{Name: "direct-target"}, TaskQueue: &taskqueuepb.TaskQueue{Name: workflow},
			WorkflowExecutionTimeout: durationpb.New(time.Hour), WorkflowRunTimeout: durationpb.New(time.Hour), WorkflowTaskTimeout: durationpb.New(10 * time.Second),
		}
		payload, err := sdk.PreferProtoDataConverter.ToPayload(input)
		if err != nil {
			return err
		}
		start := &historyservice.StartNexusOperationRequest{NamespaceId: id, ShardId: shard, Request: &nexuspb.StartOperationRequest{Service: service, Operation: operation, Payload: payload, RequestId: input.RequestId}}
		cancel := &historyservice.CancelNexusOperationRequest{NamespaceId: id, ShardId: shard, Request: &nexuspb.CancelOperationRequest{Service: service, Operation: operation, OperationToken: "synthetic"}}
		fmt.Println("system service", service)
		for _, name := range []string{"MissingService", service} {
			start.Request.Service, cancel.Request.Service = name, name
			if name != service {
				if _, err := client.StartNexusOperation(ctx, start); err == nil {
					return fmt.Errorf("unexpected unknown service success")
				}
			}
			_, _ = client.CancelNexusOperation(ctx, cancel)
		}
		result, err := client.StartNexusOperation(ctx, start)
		if err != nil {
			return fmt.Errorf("system start: %w", err)
		}
		sync := result.GetResponse().GetSyncSuccess()
		var response workflowservice.SignalWithStartWorkflowExecutionResponse
		if err := proto.Unmarshal(sync.GetPayload().GetData(), &response); err != nil || !response.Started || response.RunId == "" || len(sync.GetLinks()) != 1 {
			return fmt.Errorf("invalid sync response: %v", err)
		}
		row, err := inspectRun(ctx, id, env.Client.GetWorkflow(ctx, workflow, response.RunId))
		if err != nil || row.next != 4 {
			return fmt.Errorf("persisted signal: next=%d %v", row.next, err)
		}
		return nil
	}}
}
