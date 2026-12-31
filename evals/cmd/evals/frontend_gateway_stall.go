package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type queryBarrier struct {
	entered chan time.Time
	release chan struct{}
	answer  string
}

type lateQueryResult struct {
	answer  string
	err     error
	request *wf.RespondQueryTaskCompletedRequest
}

func expiredQueryTask(err error) bool {
	const message = "query task not found, or already expired"
	var missing *serviceerror.NotFound
	if errors.As(err, &missing) {
		return missing.Error() == message
	}
	return status.Code(err) == codes.NotFound && status.Convert(err).Message() == message
}

func stalledGatewayQuery(ctx context.Context, peer client.Client, options client.Options, frontend string, services *cluster.Cluster) error {
	limit := 20 * time.Second
	if services != nil {
		limit = 90 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	routes := make(chan string, 16)
	observePeer := os.Getenv("GATEWAY_QUERY_PEER") == "true"
	late := make(chan lateQueryResult, 4)
	observe := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := invoke(ctx, method, req, reply, cc, opts...)
		if task, ok := reply.(*wf.PollWorkflowTaskQueueResponse); (services != nil || observePeer) && ok && err == nil && task.Query != nil {
			routes <- req.(*wf.PollWorkflowTaskQueueRequest).TaskQueue.Name
		}
		if q, ok := req.(*wf.RespondQueryTaskCompletedRequest); ok {
			var answer string
			if converter.GetDefaultDataConverter().FromPayloads(q.QueryResult, &answer) == nil && answer != "ready" {
				select {
				case late <- lateQueryResult{answer, err, proto.Clone(q).(*wf.RespondQueryTaskCompletedRequest)}:
				case <-ctx.Done():
				}
			}
		}
		return err
	}
	options.ConnectionOptions.DialOptions = append(options.ConnectionOptions.DialOptions, grpc.WithChainUnaryInterceptor(observe))
	sdk, err := client.DialContext(ctx, options)
	if err != nil {
		return err
	}
	defer sdk.Close()
	id := uuid.NewString()
	queue := "stall-" + id
	gates := make(chan queryBarrier, 1)
	const stickyTimeout = 2 * time.Second
	w := worker.New(sdk, queue, worker.Options{StickyScheduleToStartTimeout: stickyTimeout})
	// Only the read-only query handler interacts with the test barrier.
	w.RegisterWorkflowWithOptions(func(wctx workflow.Context) (string, error) {
		if err := workflow.SetQueryHandler(wctx, "state", func() (string, error) {
			select {
			case gate := <-gates:
				gate.entered <- time.Now()
				select {
				case <-gate.release:
					return gate.answer, nil
				case <-ctx.Done():
					return "", ctx.Err()
				}
			default:
				return "ready", nil
			}
		}); err != nil {
			return "", err
		}
		var result string
		workflow.GetSignalChannel(wctx, "finish").Receive(wctx, &result)
		return result, nil
	}, workflow.RegisterOptions{Name: "GatewayStall"})
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	run, err := sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue, WorkflowExecutionTimeout: max(time.Minute, limit+10*time.Second)}, "GatewayStall")
	if err != nil {
		return err
	}
	ready := func() error {
		value, err := sdk.QueryWorkflow(ctx, id, run.GetRunID(), "state")
		if err != nil {
			return err
		}
		var answer string
		if err := value.Get(&answer); err != nil || answer != "ready" {
			return fmt.Errorf("SDK query returned %q (%v)", answer, err)
		}
		return nil
	}
	if err := ready(); err != nil {
		return err
	}
	var mismatch error
	for _, test := range []struct {
		mode string
		ms   int
	}{
		{"cancel-sticky", 0}, {"sticky", 250}, {"sticky", 750}, {"expired", 250}, {"normal", 750}, {"cancel-normal", 0},
	} {
		if test.ms == 0 && !observePeer {
			continue
		}
		var binding stickyBinding
		if services != nil {
			if test.mode != "expired" {
				continue
			}
			if err := ready(); err != nil {
				return err
			}
			binding, err = readStickyBinding(ctx, run.GetRunID(), "before")
			if err != nil || binding.queue == "" || binding.timeout != stickyTimeout {
				return fmt.Errorf("expected persisted sticky queue before expiry: %+v (%v)", binding, err)
			}
			for len(routes) > 0 {
				<-routes
			}
		}
		if test.mode == "normal" {
			_, err := peer.WorkflowService().ResetStickyTaskQueue(ctx, &wf.ResetStickyTaskQueueRequest{
				Namespace: options.Namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()},
			})
			if err != nil {
				return err
			}
		}
		header := fmt.Sprintf("%dm", test.ms)
		gate := queryBarrier{make(chan time.Time, 1), make(chan struct{}), test.mode + "-" + header}
		if observePeer {
			for len(routes) > 0 {
				<-routes
			}
		}
		checkRoute := func() {
			if !observePeer {
				return
			}
			select {
			case got := <-routes:
				normal := test.mode == "normal" || test.mode == "cancel-normal"
				fmt.Printf("gateway-delivery answer=%s queue=%q normal=%t\n", gate.answer, got, got == queue)
				if got == "" || (got == queue) != normal {
					mismatch = errors.Join(mismatch, fmt.Errorf("unexpected delivery queue for %s", gate.answer))
				}
			default:
				mismatch = errors.Join(mismatch, fmt.Errorf("missing delivery for %s", gate.answer))
			}
		}
		gates <- gate
		if test.ms == 0 {
			err := cancelWorkerQuery(ctx, peer, id, run.GetRunID(), gate, late, frontend)
			checkRoute()
			mismatch = errors.Join(mismatch, err)
			if err := ready(); err != nil {
				return err
			}
			continue
		}
		start := time.Now()
		code, body, err := queryThroughGateway(ctx, id, run.GetRunID(), header)
		elapsed := time.Since(start)
		if test.mode == "expired" {
			time.Sleep(stickyTimeout)
		}
		time.Sleep(250 * time.Millisecond)
		released := time.Since(start)
		close(gate.release)
		if err != nil {
			return err
		}
		var entered time.Duration
		select {
		case at := <-gate.entered:
			entered = at.Sub(start)
		default:
			return fmt.Errorf("worker did not start query %s before release", header)
		}
		var result lateQueryResult
		select {
		case result = <-late:
		case <-ctx.Done():
			return fmt.Errorf("missing late submission %s: %w", header, ctx.Err())
		}
		var compact bytes.Buffer
		checkRoute()
		if err := json.Compact(&compact, body); err != nil {
			return err
		}
		fmt.Printf("gateway-stall frontend=%s timeout=%s entered-ms=%d HTTP=%d elapsed-ms=%d body=%s answer=%s rpc=%v\n", frontend, header, entered.Milliseconds(), code, elapsed.Milliseconds(), compact.String(), result.answer, result.err)
		_, duplicate := peer.WorkflowService().RespondQueryTaskCompleted(ctx, result.request)
		fmt.Printf("gateway-stall mode=%s released-ms=%d duplicate=%v\n", test.mode, released.Milliseconds(), duplicate)
		timeout := time.Duration(test.ms) * time.Millisecond
		valid := expiredQueryTask(result.err)
		if test.mode == "sticky" {
			valid = released < stickyTimeout && result.err == nil
		}
		if entered < 0 || entered >= timeout || entered >= elapsed || elapsed < timeout-100*time.Millisecond || elapsed > timeout+time.Second || code != 504 ||
			compact.String() != `{"code":4,"message":"query timed out before a worker could process it"}` || result.answer != gate.answer ||
			!valid || !expiredQueryTask(duplicate) {
			mismatch = errors.Join(mismatch, fmt.Errorf("unexpected %s query outcome at %s", test.mode, header))
		}
		if services != nil {
			mismatch = errors.Join(mismatch, checkStickyRow(ctx, run.GetRunID(), "expired", binding))
		}
		if err := ready(); err != nil {
			return err
		}
		code, body, err = queryThroughGateway(ctx, id, run.GetRunID(), "2500m")
		response := new(wf.QueryWorkflowResponse)
		var got string
		if err != nil || code != 200 || protojson.Unmarshal(body, response) != nil || converter.GetDefaultDataConverter().FromPayloads(response.QueryResult, &got) != nil || got != "ready" {
			return fmt.Errorf("stalled query recovery HTTP %d: %.256s (%v)", code, body, err)
		}
		fmt.Printf("gateway-stall recovery timeout=%s run=%s SDK=ready HTTP=ready\n", header, run.GetRunID())
		if services != nil {
			mismatch = errors.Join(mismatch, verifyStickyCleanup(ctx, services, run.GetRunID(), binding, routes, queue, ready))
		}
	}
	if err := sdk.SignalWorkflow(ctx, id, run.GetRunID(), "finish", "done"); err != nil {
		return err
	}
	var result string
	if err := run.Get(ctx, &result); err != nil || result != "done" {
		return fmt.Errorf("stalled query result %q (%v)", result, err)
	}
	fmt.Printf("gateway-stall completed run=%s result=done\n", run.GetRunID())
	return mismatch
}
