package main

import (
	"context"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	batchpb "go.temporal.io/api/batch/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	batchspb "go.temporal.io/server/api/batch/v1"
	"go.temporal.io/server/service/worker/batcher"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Both workers run real workflows and activities. Capture their final target
// RPCs because standalone activity and Nexus execution are feature-gated.
func verifyStandalone(t *testing.T, ctx context.Context, cli client.Client, ns, id string) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	type call struct {
		method  string
		request proto.Message
	}
	requests := make(chan call, 32)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(_ context.Context, req any, info *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		requests <- call{info.FullMethod, proto.Clone(req.(proto.Message))}
		switch req.(type) {
		case *api.DeleteActivityExecutionRequest, *api.DeleteNexusOperationExecutionRequest:
			return nil, status.Error(codes.NotFound, "already deleted")
		default:
			return nil, status.Error(codes.FailedPrecondition, "already closed")
		}
	}))
	api.RegisterWorkflowServiceServer(server, &api.UnimplementedWorkflowServiceServer{})
	go server.Serve(listener)
	defer server.Stop()
	addr := listener.Addr().String()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
				return serviceerror.FromStatus(status.Convert(err))
			}
			return nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	const goTasks = "standalone-go"
	const rustTasks = "standalone-rust"
	activities := batcher.BatchForEval(ns, id, cli)
	activities.FrontendClient = api.NewWorkflowServiceClient(conn)
	w := worker.New(cli, goTasks, worker.Options{})
	w.RegisterWorkflowWithOptions(batcher.BatchWorkflowProtobuf, workflow.RegisterOptions{Name: batcher.BatchWFTypeProtobufName})
	w.RegisterActivity(activities.BatchActivityWithProtobuf)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	rust := exec.CommandContext(ctx, os.Getenv("DRAINAGE_WORKER"))
	rust.Env = append(os.Environ(), "TEMPORAL_ADDRESS=http://"+cluster.FrontendAddress, "BATCH_FRONTEND_URL=http://"+addr,
		"TEMPORAL_NAMESPACE="+ns, "TEMPORAL_NAMESPACE_ID="+id, "DRAINAGE_QUEUE="+rustTasks, "TEMPORAL_IDENTITY="+identity)
	rust.Stdout, rust.Stderr = os.Stdout, os.Stderr
	if err := rust.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = rust.Process.Signal(os.Interrupt)
		if err := rust.Wait(); err != nil {
			t.Error(err)
		}
	}()
	for _, tc := range []struct {
		kind     enumspb.BatchOperationType
		target   enumspb.ExecutionType
		request  *api.StartBatchOperationRequest
		deletion bool
	}{
		{enumspb.BATCH_OPERATION_TYPE_TERMINATE_ACTIVITY, enumspb.EXECUTION_TYPE_ACTIVITY, &api.StartBatchOperationRequest{Operation: &api.StartBatchOperationRequest_TerminateActivitiesOperation{TerminateActivitiesOperation: &batchpb.BatchOperationTerminateActivities{Identity: identity, Reason: "terminate"}}}, false},
		{enumspb.BATCH_OPERATION_TYPE_CANCEL_ACTIVITY, enumspb.EXECUTION_TYPE_ACTIVITY, &api.StartBatchOperationRequest{Operation: &api.StartBatchOperationRequest_CancelActivitiesOperation{CancelActivitiesOperation: &batchpb.BatchOperationCancelActivities{Identity: identity, Reason: "cancel"}}}, false},
		{enumspb.BATCH_OPERATION_TYPE_DELETE_ACTIVITY, enumspb.EXECUTION_TYPE_ACTIVITY, &api.StartBatchOperationRequest{Operation: &api.StartBatchOperationRequest_DeleteActivitiesOperation{DeleteActivitiesOperation: &batchpb.BatchOperationDeleteActivities{}}}, true},
		{enumspb.BATCH_OPERATION_TYPE_TERMINATE_NEXUS_OPERATION, enumspb.EXECUTION_TYPE_NEXUS_OPERATION, &api.StartBatchOperationRequest{Operation: &api.StartBatchOperationRequest_TerminateNexusOperationsOperation{TerminateNexusOperationsOperation: &batchpb.BatchOperationTerminateNexusOperations{Identity: identity, Reason: "terminate"}}}, false},
		{enumspb.BATCH_OPERATION_TYPE_CANCEL_NEXUS_OPERATION, enumspb.EXECUTION_TYPE_NEXUS_OPERATION, &api.StartBatchOperationRequest{Operation: &api.StartBatchOperationRequest_CancelNexusOperationsOperation{CancelNexusOperationsOperation: &batchpb.BatchOperationCancelNexusOperations{Identity: identity, Reason: "cancel"}}}, false},
		{enumspb.BATCH_OPERATION_TYPE_DELETE_NEXUS_OPERATION, enumspb.EXECUTION_TYPE_NEXUS_OPERATION, &api.StartBatchOperationRequest{Operation: &api.StartBatchOperationRequest_DeleteNexusOperationsOperation{DeleteNexusOperationsOperation: &batchpb.BatchOperationDeleteNexusOperations{}}}, true},
	} {
		tc.request.Namespace = ns
		tc.request.Reason = "outer reason"
		tc.request.JobId = "job-" + tc.kind.String()
		tc.request.TargetExecutions = []*commonpb.Execution{{Type: tc.target, BusinessId: "business:abc", RunId: "run:123"}}
		var reference call
		for _, queue := range []string{goTasks, rustTasks} {
			input := &batchspb.BatchOperationInput{NamespaceId: id, BatchType: tc.kind, Request: tc.request, AttemptsOnRetryableError: 2}
			run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: queue + "-" + tc.request.JobId, TaskQueue: queue}, batcher.BatchWFTypeProtobufName, input)
			if err != nil {
				t.Fatal(err)
			}
			var result batcher.HeartBeatDetails
			if err := run.Get(ctx, &result); err != nil {
				t.Fatal(err)
			}
			if result.SuccessCount+result.ErrorCount != 1 || (result.SuccessCount == 1) != tc.deletion || len(requests) != 1 {
				t.Fatalf("%s %v: %+v, target RPC count %d", queue, tc.kind, result, len(requests))
			}
			actual := <-requests
			if queue == goTasks {
				reference = actual
			} else if reference.method != actual.method || !proto.Equal(reference.request, actual.request) {
				t.Fatalf("%v: Go %+v Rust %+v", tc.kind, reference, actual)
			}
		}
	}
}
