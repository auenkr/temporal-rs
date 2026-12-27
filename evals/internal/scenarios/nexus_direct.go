package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/api/workflowservice/v1/workflowservicenexus"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/api/historyservice/v1"
	operationpb "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
		if err := directStandalone(ctx, env, id, operationpb.NewNexusOperationServiceClient(conn)); err != nil {
			return err
		}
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

func directStandalone(ctx context.Context, env *Env, ns string, client operationpb.NexusOperationServiceClient) error {
	id := uuid.NewString()
	queue := "standalone-" + id
	worker, op, err := completionWorker(ctx, env.Client, env.Namespace, queue, false)
	if err != nil {
		return err
	}
	var run, endpoint string
	err = func() error {
		defer worker.Stop()
		list, err := env.Client.OperatorService().ListNexusEndpoints(ctx, &operatorservice.ListNexusEndpointsRequest{Name: queue})
		if err != nil || len(list.GetEndpoints()) != 1 {
			return fmt.Errorf("endpoint lookup: %v", err)
		}
		endpoint = list.Endpoints[0].Id
		input, err := converter.GetDefaultDataConverter().ToPayload("input")
		if err != nil {
			return err
		}
		start := &operationpb.StartNexusOperationRequest{NamespaceId: ns, EndpointId: endpoint, FrontendRequest: &workflowservice.StartNexusOperationExecutionRequest{
			Namespace: env.Namespace, OperationId: id, Endpoint: queue, Service: "completion", Operation: "capture",
			Input: input, RequestId: "start-control", ScheduleToCloseTimeout: durationpb.New(5 * time.Minute), NexusHeader: map[string]string{"x-cancel-control": id},
			IdReusePolicy: enumspb.NEXUS_OPERATION_ID_REUSE_POLICY_ALLOW_DUPLICATE, IdConflictPolicy: enumspb.NEXUS_OPERATION_ID_CONFLICT_POLICY_FAIL,
		}}
		result, err := client.StartNexusOperation(ctx, start)
		run = result.GetFrontendResponse().GetRunId()
		if err != nil || run == "" || !result.GetFrontendResponse().GetStarted() {
			return fmt.Errorf("standalone start: %v", err)
		}
		replay, err := client.StartNexusOperation(ctx, start)
		if err != nil || replay.GetFrontendResponse().GetRunId() != run || replay.GetFrontendResponse().GetStarted() {
			return fmt.Errorf("standalone replay: %v", err)
		}
		start.FrontendRequest.RequestId = "conflict"
		_, err = client.StartNexusOperation(ctx, start)
		if status.Code(err) != codes.AlreadyExists || status.Convert(err).Message() != "nexus operation execution already started: request_id=start-control, run_id="+run {
			return fmt.Errorf("standalone conflict: %v", err)
		}
		select {
		case <-op.token:
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(30 * time.Second):
			return fmt.Errorf("no standalone dispatch")
		}
		poll, err := client.PollNexusOperation(ctx, &operationpb.PollNexusOperationRequest{NamespaceId: ns, FrontendRequest: &workflowservice.PollNexusOperationExecutionRequest{
			Namespace: env.Namespace, OperationId: id, RunId: run, WaitStage: enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED,
		}})
		if err != nil || poll.GetFrontendResponse().GetOperationToken() != "async-token" || poll.GetFrontendResponse().GetRunId() != run {
			return fmt.Errorf("standalone poll: %v", err)
		}
		return nil
	}()
	if err != nil {
		return err
	}
	cancel := &operationpb.RequestCancelNexusOperationRequest{NamespaceId: ns, FrontendRequest: &workflowservice.RequestCancelNexusOperationExecutionRequest{
		Namespace: env.Namespace, OperationId: id, RunId: run, RequestId: "cancel-control", Reason: cancelReason,
	}}
	for range 2 {
		if _, err := client.RequestCancelNexusOperation(ctx, cancel); err != nil {
			return err
		}
	}
	cancel.FrontendRequest.RequestId = "conflict"
	_, err = client.RequestCancelNexusOperation(ctx, cancel)
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "cancellation already requested") {
		return fmt.Errorf("cancel conflict: %v", err)
	}
	if err := answerCancel(ctx, env, id, 1, false); err != nil {
		return err
	}
	return persistedCancellation(ctx, ns, id, run, endpoint)
}

func persistedCancellation(ctx context.Context, ns, id, run, endpoint string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		cmd := exec.CommandContext(ctx, "psql", "-XAt", "-F", " ", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+id, "-v", "rid="+run)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(`SELECT encode(r.data,'hex'),encode(c.data,'hex') FROM chasm_node_maps r JOIN chasm_node_maps c USING(shard_id,namespace_id,workflow_id,run_id) WHERE r.namespace_id=uuid_send(:'ns'::uuid) AND r.workflow_id=:'wid' AND r.run_id=uuid_send(:'rid'::uuid) AND octet_length(r.chasm_path)=0 AND c.chasm_path=convert_to('Cancellation','UTF8');`)
		out, err := cmd.Output()
		if err != nil {
			return fmt.Errorf("read cancellation rows: %w", err)
		}
		fields := strings.Fields(string(out))
		if len(fields) != 2 {
			return fmt.Errorf("expected operation and cancellation rows, got %d fields", len(fields))
		}
		root, child := &operationpb.OperationState{}, &operationpb.CancellationState{}
		for index, msg := range []proto.Message{root, child} {
			data, err := hex.DecodeString(fields[index])
			if err != nil || proto.Unmarshal(data, msg) != nil {
				return fmt.Errorf("invalid persisted Nexus state %d", index)
			}
		}
		if child.Status == operationpb.CANCELLATION_STATUS_SUCCEEDED {
			if root.Status != operationpb.OPERATION_STATUS_STARTED || root.OperationToken != "async-token" || root.EndpointId != endpoint || root.Attempt != 1 || child.Attempt != 1 || child.RequestId != "cancel-control" || child.Reason != cancelReason || child.RequestedTime == nil || child.LastAttemptCompleteTime == nil {
				return fmt.Errorf("unexpected durable state: operation=%v attempts=%d/%d", root.Status, root.Attempt, child.Attempt)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("cancellation remained %v", child.Status)
		case <-time.After(100 * time.Millisecond):
		}
	}
}
