package main

import (
	"bytes"
	"context"
	"net"
	"os"
	"os/exec"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	batchpb "go.temporal.io/api/batch/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	batchspb "go.temporal.io/server/api/batch/v1"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/service/worker/batcher"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestBatchRestartOwner(t *testing.T) {
	queue := os.Getenv("EVAL_BATCH_OWNER_QUEUE")
	if !strings.HasPrefix(queue, "eval-batch-restart-") {
		t.Skip("subprocess of the disposable batch restart fixture")
	}
	ns := os.Getenv("TEMPORAL_NAMESPACE")
	dial := func(addr string) client.Client {
		cli, err := client.Dial(client.Options{HostPort: addr, Namespace: ns, DataConverter: sdk.PreferProtoDataConverter})
		if err != nil {
			t.Fatal(err)
		}
		return cli
	}
	cli := dial(cluster.FrontendAddress)
	defer cli.Close()
	proxy := dial(strings.TrimPrefix(os.Getenv("BATCH_FRONTEND_URL"), "http://"))
	defer proxy.Close()
	owner := worker.New(cli, queue, worker.Options{Identity: "go-" + queue})
	owner.RegisterWorkflowWithOptions(batcher.BatchWorkflowProtobuf, workflow.RegisterOptions{Name: batcher.BatchWFTypeProtobufName})
	owner.RegisterActivity(batcher.BatchForEval(ns, os.Getenv("TEMPORAL_NAMESPACE_ID"), proxy).BatchActivityWithProtobuf)
	if err := owner.Run(worker.InterruptCh()); err != nil {
		t.Fatal(err)
	}
}

func verifyBatchRestart(t *testing.T, ctx context.Context, cli client.Client, ns, id, owners string) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	queue := "eval-batch-restart-" + owners
	var targets []*workflowpb.WorkflowExecutionInfo
	for index := range 5 {
		target, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: queue + "-" + strconv.Itoa(index), TaskQueue: "batch-unpolled"}, pinnedExecution)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.TerminateWorkflow(ctx, target.GetID(), target.GetRunID(), "cleanup")
		targets = append(targets, &workflowpb.WorkflowExecutionInfo{Execution: &commonpb.WorkflowExecution{WorkflowId: target.GetID(), RunId: target.GetRunID()}})
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	token := []byte{0xff, 0, 1}
	blocked := make(chan struct{})
	var lock sync.Mutex
	var counts int
	var pages []string
	var calls []*api.SignalWorkflowExecutionRequest
	server := grpc.NewServer(grpc.UnaryInterceptor(func(callCtx context.Context, request any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		switch req := request.(type) {
		case *api.GetSystemInfoRequest:
			return cli.WorkflowService().GetSystemInfo(callCtx, req)
		case *api.CountWorkflowExecutionsRequest:
			lock.Lock()
			counts++
			lock.Unlock()
			return &api.CountWorkflowExecutionsResponse{Count: 5}, nil
		case *api.ListWorkflowExecutionsRequest:
			lock.Lock()
			pages = append(pages, string(req.NextPageToken))
			lock.Unlock()
			if len(req.NextPageToken) == 0 {
				return &api.ListWorkflowExecutionsResponse{Executions: targets[:2], NextPageToken: token}, nil
			}
			if bytes.Equal(req.NextPageToken, token) {
				return &api.ListWorkflowExecutionsResponse{Executions: targets[2:]}, nil
			}
		case *api.SignalWorkflowExecutionRequest:
			lock.Lock()
			calls = append(calls, proto.Clone(req).(*api.SignalWorkflowExecutionRequest))
			ordinal := len(calls)
			lock.Unlock()
			response, err := cli.WorkflowService().SignalWorkflowExecution(callCtx, req)
			if ordinal == 4 && err == nil {
				close(blocked)
				<-callCtx.Done()
				return nil, callCtx.Err()
			}
			return response, err
		}
		return nil, status.Error(codes.InvalidArgument, "unexpected batch RPC or token")
	}))
	api.RegisterWorkflowServiceServer(server, &api.UnimplementedWorkflowServiceServer{})
	go server.Serve(listener)
	defer server.Stop()
	start := func(language string) func() {
		cmd := exec.CommandContext(ctx, os.Getenv("DRAINAGE_WORKER"))
		if language == "go" {
			cmd = exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBatchRestartOwner$")
		}
		cmd.Env = append(os.Environ(), "EVAL_BATCH_OWNER_QUEUE="+queue, "DRAINAGE_QUEUE="+queue, "TEMPORAL_IDENTITY=rust-"+queue,
			"TEMPORAL_ADDRESS=http://"+cluster.FrontendAddress, "TEMPORAL_NAMESPACE="+ns, "TEMPORAL_NAMESPACE_ID="+id, "BATCH_FRONTEND_URL=http://"+listener.Addr().String())
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return sync.OnceFunc(func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		})
	}
	first, second, _ := strings.Cut(owners, "-")
	stop := start(first)
	defer stop()
	input := &batchspb.BatchOperationInput{
		NamespaceId: id, BatchType: enumspb.BATCH_OPERATION_TYPE_SIGNAL_WORKFLOW, Concurrency: 1, ActivityHeartbeatTimeout: durationpb.New(4 * time.Second),
		Request: &api.StartBatchOperationRequest{
			Namespace: ns, JobId: queue, Reason: "restart", VisibilityQuery: "WorkflowId STARTS_WITH '" + queue + "-'",
			Operation: &api.StartBatchOperationRequest_SignalOperation{SignalOperation: &batchpb.BatchOperationSignal{Signal: "restart", Identity: identity}},
		},
	}
	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: queue, TaskQueue: queue}, batcher.BatchWFTypeProtobufName, input)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatal("fourth signal never reached the target")
	}
	for {
		desc, err := cli.DescribeWorkflowExecution(ctx, queue, run.GetRunID())
		if err != nil {
			t.Fatal(err)
		}
		if len(desc.PendingActivities) == 1 && desc.PendingActivities[0].HeartbeatDetails != nil {
			pending := desc.PendingActivities[0]
			var progress batcher.HeartBeatDetails
			if err := sdk.PreferProtoDataConverter.FromPayloads(pending.HeartbeatDetails, &progress); err != nil {
				t.Fatal(err)
			}
			if pending.Attempt != 1 || progress.CurrentPage != 1 || !bytes.Equal(progress.PageToken, token) || progress.SuccessCount != 2 || progress.ErrorCount != 0 || progress.TotalEstimate != 5 {
				t.Fatalf("unexpected persisted checkpoint: attempt %d %+v", pending.Attempt, progress)
			}
			t.Logf("%s checkpoint %+v", owners, progress)
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	stop()
	defer start(second)()
	var result batcher.HeartBeatDetails
	if err := run.Get(ctx, &result); err != nil {
		t.Fatal(err)
	}
	if result.CurrentPage != 2 || result.PageToken != nil || result.TotalEstimate != 5 || result.SuccessCount != 5 || result.ErrorCount != 0 {
		t.Fatalf("final checkpoint: %+v", result)
	}
	lock.Lock()
	defer lock.Unlock()
	if counts != 1 || !reflect.DeepEqual(pages, []string{"", string(token), string(token)}) || len(calls) != 7 {
		t.Fatalf("counts=%d pages=%q signals=%d", counts, pages, len(calls))
	}
	for ordinal, index := range []int{0, 1, 2, 3, 2, 3, 4} {
		if !proto.Equal(calls[ordinal].WorkflowExecution, targets[index].Execution) || calls[ordinal].RequestId == "" || (ordinal == 4 || ordinal == 5) && !proto.Equal(calls[ordinal], calls[index]) {
			t.Fatalf("unexpected signal %d: %v", ordinal, calls[ordinal])
		}
	}
	for _, target := range targets {
		events := cli.GetWorkflowHistory(ctx, target.Execution.WorkflowId, target.Execution.RunId, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		signals := 0
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			if event.GetWorkflowExecutionSignaledEventAttributes() != nil {
				signals++
			}
		}
		if signals != 1 {
			t.Fatalf("%s received %d signals", target.Execution.WorkflowId, signals)
		}
	}
	full := &historypb.History{}
	events := cli.GetWorkflowHistory(ctx, queue, run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		full.Events = append(full.Events, event)
	}
	replayHistory(t, ctx, full, queue)
}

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
