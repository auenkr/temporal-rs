package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	batch "go.temporal.io/api/batch/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

func FrontendBatch(impl string) Scenario {
	return Scenario{Name: "frontend_batch", Run: func(ctx context.Context, env *Env) error {
		conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		validation := batchValidation(ctx, conn, env.Namespace, impl)
		if err := restartWorker(ctx, env); err != nil {
			return errors.Join(validation, err)
		}
		pages := eventually(ctx, 30*time.Second, func() error { return batchPages(ctx, env) })
		return errors.Join(validation, pages)
	}}
}

func batchValidation(ctx context.Context, conn *grpc.ClientConn, namespace, impl string) error {
	var failures []error
	check := func(name, method string, request proto.Message) {
		err := conn.Invoke(ctx, "/temporal.api.workflowservice.v1.WorkflowService/"+method, request, &emptypb.Empty{})
		if status.Code(err) != codes.InvalidArgument {
			failures = append(failures, fmt.Errorf("%s: expected InvalidArgument, got %v", name, err))
			return
		}
		wire := status.Convert(err).Proto()
		fmt.Printf("frontend_batch %s %s %v\n", impl, name, wire)
		path := filepath.Join(os.Getenv("RESULTS"), "batch-"+name+".pb")
		if impl == "go" {
			data, err := proto.Marshal(wire)
			if err == nil {
				err = os.WriteFile(path, data, 0600)
			}
			if err != nil {
				failures = append(failures, err)
			}
			return
		}
		want := status.Convert(err).Proto()
		data, err := os.ReadFile(path)
		if err == nil {
			err = proto.Unmarshal(data, want)
		}
		if err != nil || !proto.Equal(want, wire) {
			failures = append(failures, fmt.Errorf("%s: Go %v Rust %v read %v", name, want, wire, err))
		}
	}
	check("describe-id", "DescribeBatchOperation", &wf.DescribeBatchOperationRequest{Namespace: namespace})
	check("stop-id", "StopBatchOperation", &wf.StopBatchOperationRequest{Namespace: namespace})
	check("stop-reason", "StopBatchOperation", &wf.StopBatchOperationRequest{Namespace: namespace, JobId: "probe"})
	check("list-namespace", "ListBatchOperations", &wf.ListBatchOperationsRequest{})
	request := &wf.StartBatchOperationRequest{Namespace: namespace, Reason: "validation"}
	check("missing", "StartBatchOperation", request)
	signal := &batch.BatchOperationSignal{}
	request.Operation = &wf.StartBatchOperationRequest_SignalOperation{SignalOperation: signal}
	request.VisibilityQuery = "()"
	check("start-id", "StartBatchOperation", request)
	request.JobId = "validation"
	check("signal", "StartBatchOperation", request)
	signal.Signal = finishSignal
	check("query", "StartBatchOperation", request)
	request.TargetExecutions = []*common.Execution{{BusinessId: "probe", Type: enums.EXECUTION_TYPE_ACTIVITY}}
	check("mixed", "StartBatchOperation", request)
	request.VisibilityQuery = ""
	check("wrong-type", "StartBatchOperation", request)
	request.TargetExecutions[0].Type = enums.EXECUTION_TYPE_UNSPECIFIED
	check("unspecified-type", "StartBatchOperation", request)
	request.TargetExecutions[0].Type = enums.ExecutionType(999)
	check("unknown-type", "StartBatchOperation", request)
	request.TargetExecutions[0].Type = enums.ExecutionType(-1)
	check("negative-type", "StartBatchOperation", request)
	return errors.Join(failures...)
}

func batchPages(ctx context.Context, env *Env) error {
	svc := env.Client.WorkflowService()
	request := &wf.ListBatchOperationsRequest{Namespace: env.Namespace, PageSize: 1}
	seen := map[string]bool{}
	states := map[enums.BatchOperationState]int{}
	for page := 1; page <= 3; page++ {
		response, err := svc.ListBatchOperations(ctx, request)
		if err != nil {
			return err
		}
		if len(response.OperationInfo) > 1 || len(response.OperationInfo) == 0 && len(response.NextPageToken) != 0 {
			return fmt.Errorf("invalid page %d: %v", page, response)
		}
		for _, item := range response.OperationInfo {
			if item.JobId == "" || seen[item.JobId] || item.OperationType != enums.BATCH_OPERATION_TYPE_SIGNAL_WORKFLOW || item.StartTime == nil || item.CloseTime == nil {
				return fmt.Errorf("unexpected batch page %d: %v", page, item)
			}
			seen[item.JobId] = true
			job, err := svc.DescribeBatchOperation(ctx, &wf.DescribeBatchOperationRequest{Namespace: env.Namespace, JobId: item.JobId})
			if err != nil {
				return err
			}
			if job.State != item.State || job.OperationType != item.OperationType || job.Identity != "evals" || job.State == enums.BATCH_OPERATION_STATE_FAILED && (job.Reason != "stop before restart" || len(job.Executions) != 1) {
				return fmt.Errorf("batch summary mismatch: %v vs %v", item, job)
			}
			states[item.State]++
		}
		if len(response.NextPageToken) == 0 {
			if len(seen) != 2 || states[enums.BATCH_OPERATION_STATE_COMPLETED] != 1 || states[enums.BATCH_OPERATION_STATE_FAILED] != 1 {
				return fmt.Errorf("expected one stopped and one completed batch: %v", states)
			}
			fmt.Printf("frontend_batch pagination pages=%d states=%v\n", page, states)
			return nil
		}
		request.NextPageToken = response.NextPageToken
	}
	return fmt.Errorf("batch pagination did not terminate")
}
