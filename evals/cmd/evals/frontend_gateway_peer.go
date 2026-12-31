package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	common "go.temporal.io/api/common/v1"
	query "go.temporal.io/api/query/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func cancelWorkerQuery(ctx context.Context, peer client.Client, id, run string, gate queryBarrier, late <-chan lateQueryResult, frontend string) error {
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		close(gate.release)
		return err
	}
	defer conn.Close()
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := wf.NewWorkflowServiceClient(conn).QueryWorkflow(call, &wf.QueryWorkflowRequest{
			Namespace: gatewayHistoryNamespace,
			Execution: &common.WorkflowExecution{WorkflowId: id, RunId: run},
			Query:     &query.WorkflowQuery{QueryType: "state"},
		})
		done <- err
	}()
	var entered time.Time
	select {
	case entered = <-gate.entered:
	case err := <-done:
		close(gate.release)
		return fmt.Errorf("query ended before worker entry: %v", err)
	case <-ctx.Done():
		close(gate.release)
		return ctx.Err()
	}
	cancel()
	err = <-done
	time.Sleep(350 * time.Millisecond)
	delay := time.Since(entered)
	close(gate.release)
	if status.Code(err) != codes.Canceled || delay >= 2*time.Second {
		return fmt.Errorf("caller cancellation after %s: %v", delay, err)
	}
	select {
	case result := <-late:
		_, duplicate := peer.WorkflowService().RespondQueryTaskCompleted(ctx, result.request)
		fmt.Printf("gateway-cancel frontend=%s answer=%s delay-ms=%d caller=%v late=%v duplicate=%v\n", frontend, result.answer, delay.Milliseconds(), err, result.err, duplicate)
		sticky := gate.answer == "cancel-sticky-0m"
		if result.answer != gate.answer || !expiredQueryTask(duplicate) || (sticky && result.err != nil) || (!sticky && !expiredQueryTask(result.err)) {
			return fmt.Errorf("unexpected late response to %s", gate.answer)
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// Replace the disposable History listener only after all real Worker checks.
// The live Frontend keeps its existing ring entry during these short probes.
type queryPeer struct {
	history.UnimplementedHistoryServiceServer
	run   gatewayHistoryRun
	calls chan chan error
}

func (p *queryPeer) QueryWorkflow(ctx context.Context, req *history.QueryWorkflowRequest) (*history.QueryWorkflowResponse, error) {
	q := req.GetRequest()
	if q.GetExecution().GetWorkflowId() != p.run.id || q.GetExecution().GetRunId() != p.run.run || q.GetQuery().GetQueryType() != "state" || req.GetNamespaceId() == "" {
		return nil, status.Error(codes.InvalidArgument, "wrong query route")
	}
	reply := make(chan error, 1)
	select {
	case p.calls <- reply:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case err := <-reply:
		return nil, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func gatewayQueryPeer(ctx context.Context, services *cluster.Cluster, run gatewayHistoryRun, frontend string) error {
	if err := services.CrashService("history"); err != nil {
		return err
	}
	listener, err := net.Listen("tcp", "127.0.0.1:7234")
	if err != nil {
		return err
	}
	server := grpc.NewServer()
	defer server.Stop()
	p := &queryPeer{run: run, calls: make(chan chan error)}
	history.RegisterHistoryServiceServer(server, p)
	go server.Serve(listener)
	// A reconnect can hit the gap between process exit and net.Listen.
	// Establish a separate successful round trip before measuring errors.
	ready, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	go func() {
		select {
		case reply := <-p.calls:
			reply <- status.Error(codes.InvalidArgument, "query peer ready")
		case <-ready.Done():
		}
	}()
	for {
		code, body, err := queryThroughGateway(ready, run.id, run.run, "2000m")
		var got struct {
			Code    int
			Message string
		}
		if err != nil || json.Unmarshal(body, &got) != nil {
			return fmt.Errorf("query peer readiness HTTP %d %.256s (%v)", code, body, err)
		}
		if code == 400 && got.Code == int(codes.InvalidArgument) && got.Message == "query peer ready" {
			break
		}
		if code != 503 || got.Code != int(codes.Unavailable) {
			return fmt.Errorf("unexpected peer readiness HTTP %d %.256s", code, body)
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, test := range []struct {
		code codes.Code
		msg  string
		http int
		want string
	}{
		{codes.Canceled, "peer cancelled", 499, "peer cancelled"},
		{codes.Canceled, "Timeout expired", 499, "Timeout expired"},
		{codes.DeadlineExceeded, "late", 504, "query timed out before a worker could process it"},
	} {
		done := make(chan error, 1)
		go func() {
			code, body, err := queryThroughGateway(ctx, run.id, run.run, "4000m")
			var got struct {
				Code    int
				Message string
			}
			if err != nil || json.Unmarshal(body, &got) != nil || code != test.http || got.Code != int(test.code) || got.Message != test.want {
				done <- fmt.Errorf("peer %s HTTP %d %.256s (%v)", test.code, code, body, err)
				return
			}
			fmt.Printf("gateway-peer frontend=%s status=%s HTTP=%d message=%q\n", frontend, test.code, code, got.Message)
			done <- nil
		}()
		select {
		case reply := <-p.calls:
			time.Sleep(100 * time.Millisecond)
			reply <- status.Error(test.code, test.msg)
		case err := <-done:
			return fmt.Errorf("query ended before peer received it: %v", err)
		case <-ctx.Done():
			return ctx.Err()
		}
		if err := <-done; err != nil {
			return err
		}
	}
	return nil
}
