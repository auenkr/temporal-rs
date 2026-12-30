package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

type queryBarrier struct {
	entered chan time.Time
	release chan struct{}
	answer  string
}

type lateQueryResult struct {
	answer string
	err    error
}

func stalledGatewayQuery(ctx context.Context, options client.Options, frontend string) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	late := make(chan lateQueryResult, 4)
	observe := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := invoke(ctx, method, req, reply, cc, opts...)
		if q, ok := req.(*wf.RespondQueryTaskCompletedRequest); ok {
			var answer string
			if converter.GetDefaultDataConverter().FromPayloads(q.QueryResult, &answer) == nil && answer != "ready" {
				select {
				case late <- lateQueryResult{answer, err}:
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
	w := worker.New(sdk, queue, worker.Options{})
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
	run, err := sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue, WorkflowExecutionTimeout: time.Minute}, "GatewayStall")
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
	for _, ms := range []int{250, 750} {
		header := fmt.Sprintf("%dm", ms)
		gate := queryBarrier{make(chan time.Time, 1), make(chan struct{}), "late-" + header}
		gates <- gate
		start := time.Now()
		code, body, err := queryThroughGateway(ctx, id, run.GetRunID(), header)
		elapsed := time.Since(start)
		// Give Matching time to discard the expired waiter before submission.
		time.Sleep(250 * time.Millisecond)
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
		if err := json.Compact(&compact, body); err != nil {
			return err
		}
		fmt.Printf("gateway-stall frontend=%s timeout=%s entered-ms=%d HTTP=%d elapsed-ms=%d body=%s answer=%s rpc=%v\n", frontend, header, entered.Milliseconds(), code, elapsed.Milliseconds(), compact.String(), result.answer, result.err)
		timeout := time.Duration(ms) * time.Millisecond
		if entered < 0 || entered >= timeout || entered >= elapsed || elapsed < timeout-100*time.Millisecond || elapsed > timeout+time.Second || code != 504 ||
			compact.String() != `{"code":4,"message":"query timed out before a worker could process it"}` || result.answer != gate.answer ||
			status.Code(result.err) != codes.NotFound || status.Convert(result.err).Message() != "query task not found, or already expired" {
			mismatch = errors.Join(mismatch, fmt.Errorf("unexpected stalled query outcome at %s", header))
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
