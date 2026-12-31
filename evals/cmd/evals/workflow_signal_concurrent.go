package main

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/jackc/pgx/v5"
	enumspb "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"
)

// The visibility fixture paces RPCs. Use separate warmed HTTP/2 connections
// for creation only and require overlap in client transport observations.
func concurrentSignalCreate(ctx context.Context, req *wf.SignalWithStartWorkflowExecutionRequest, opts ...grpc.CallOption) (*wf.SignalWithStartWorkflowExecutionResponse, error) {
	replies, err := signalBurst(ctx, [4]*wf.SignalWithStartWorkflowExecutionRequest{req, req, req, req}, false, opts...)
	if err != nil {
		return nil, err
	}
	for _, reply := range replies[1:] {
		if !proto.Equal(reply, replies[0]) {
			return nil, fmt.Errorf("same-ID responses differ: %v", replies)
		}
	}
	return replies[0], nil
}

func signalBurst(ctx context.Context, requests [4]*wf.SignalWithStartWorkflowExecutionRequest, rustFirst bool, opts ...grpc.CallOption) ([]*wf.SignalWithStartWorkflowExecutionResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	addresses := []string{cluster.FrontendAddress}
	if os.Getenv("EVALS_SWS_MIXED") == "true" {
		addresses = append(addresses, signalRustAddress)
	}
	var clients []wf.WorkflowServiceClient
	for _, address := range addresses {
		conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDisableRetry(), grpc.WithStatsHandler(startTimingHandler{}))
		if err != nil {
			return nil, err
		}
		defer conn.Close()
		api := wf.NewWorkflowServiceClient(conn)
		if _, err := api.GetSystemInfo(ctx, &wf.GetSystemInfoRequest{}); err != nil {
			return nil, err
		}
		clients = append(clients, api)
	}

	const calls = len(requests)
	var results [calls]struct {
		timing startTiming
		remote peer.Peer
		resp   *wf.SignalWithStartWorkflowExecutionResponse
		err    error
	}
	origin := time.Now()
	invoke := func(i int) {
		r := &results[i]
		r.timing.origin = origin
		call := context.WithValue(ctx, startTimingKey{}, &r.timing)
		api := clients[i%len(clients)]
		options := append(opts[:len(opts):len(opts)], grpc.Peer(&r.remote))
		r.resp, r.err = api.SignalWithStartWorkflowExecution(call, proto.CloneOf(requests[i]), options...)
	}
	// The controlled case serializes creation only. The free race still
	// releases all four requests together and measures all four intervals.
	concurrent := []int{0, 1, 2, 3}
	if rustFirst {
		if len(clients) != 2 {
			return nil, fmt.Errorf("Rust-first ordering requires both Frontends")
		}
		invoke(1)
		creator := &results[1]
		if creator.err != nil || !creator.resp.GetStarted() || creator.remote.Addr == nil || creator.remote.Addr.String() != signalRustAddress {
			return nil, fmt.Errorf("Rust creator peer=%v reply=%v err=%v", creator.remote.Addr, creator.resp, creator.err)
		}
		if err := verifyRustSignalPrefix(ctx, clients[0], requests[1], creator.resp.RunId); err != nil {
			return nil, err
		}
		concurrent = []int{0, 2, 3}
	}
	var ready, done sync.WaitGroup
	ready.Add(len(concurrent))
	gate := make(chan struct{})
	for _, i := range concurrent {
		done.Go(func() {
			ready.Done()
			<-gate
			invoke(i)
		})
	}
	ready.Wait()
	close(gate)
	done.Wait()
	var lastSend, firstReply int64
	for i := range results {
		r := &results[i]
		sent, reply := r.timing.rpcSent.Load(), r.timing.rpcReply.Load()
		fmt.Printf("SignalWithStart request=%s call=%d peer=%v sent_ns=%d reply_ns=%d run=%s started=%t err=%v\n",
			requests[i].RequestId, i, r.remote.Addr, sent, reply, r.resp.GetRunId(), r.resp.GetStarted(), r.err)
		if rustFirst {
			if i == 1 {
				continue
			}
			if sent <= results[1].timing.rpcReply.Load() {
				return nil, fmt.Errorf("call %d did not follow Rust creation", i)
			}
		}
		lastSend = max(lastSend, sent)
		if i == 0 || reply < firstReply {
			firstReply = reply
		}
	}
	for i := range results {
		r := &results[i]
		if r.err != nil || r.timing.rpcSent.Load() == 0 || r.timing.rpcReply.Load() == 0 || r.resp == nil {
			return nil, fmt.Errorf("concurrent call %d: response=%v error=%v first=%v", i, r.resp, r.err, results[0].resp)
		}
		if want := addresses[i%len(addresses)]; r.remote.Addr == nil || r.remote.Addr.String() != want {
			return nil, fmt.Errorf("concurrent call %d reached %v, want %s", i, r.remote.Addr, want)
		}
	}
	if lastSend >= firstReply {
		return nil, fmt.Errorf("inconclusive overlap: last send %d first reply %d", lastSend, firstReply)
	}
	fmt.Printf("SignalWithStart request=%s calls=%d common_overlap_ns=%d rust_first=%t\n", requests[0].RequestId, len(concurrent), firstReply-lastSend, rustFirst)
	replies := make([]*wf.SignalWithStartWorkflowExecutionResponse, calls)
	for i := range results {
		replies[i] = results[i].resp
	}
	return replies, nil
}

func checkSignalCreateRows(ctx context.Context, api wf.WorkflowServiceClient, req *wf.SignalWithStartWorkflowExecutionRequest, runID string, events int) error {
	return checkCompletedWorkflowRows(ctx, api, req.Namespace, req.WorkflowId, req.RequestId, runID, events)
}

func workflowEvalDB(ctx context.Context) (*pgx.Conn, error) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != "temporal_business_ids" {
		return nil, fmt.Errorf("workflow checks require disposable Actions persistence")
	}
	cfg, err := pgx.ParseConfig("host=127.0.0.1 port=5432 dbname=temporal_business_ids sslmode=disable")
	if err != nil {
		return nil, err
	}
	cfg.User, cfg.Password = os.Getenv("SQL_USER"), os.Getenv("SQL_PASSWORD")
	return pgx.ConnectConfig(ctx, cfg)
}

func checkCompletedWorkflowRows(ctx context.Context, api wf.WorkflowServiceClient, namespace, workflowID, requestID, runID string, events int) error {
	ns, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: namespace})
	if err != nil {
		return err
	}
	db, err := workflowEvalDB(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	var runs, matches int
	err = db.QueryRow(ctx, `SELECT count(*), count(*) FILTER (
		WHERE e.run_id=uuid_send($3::text::uuid) AND e.next_event_id=$6
		AND c.run_id=e.run_id AND c.create_request_id=$4 AND c.status=$5)
		FROM executions e LEFT JOIN current_executions c USING (shard_id, namespace_id, workflow_id)
		WHERE e.namespace_id=uuid_send($1::text::uuid) AND e.workflow_id=$2`,
		ns.GetNamespaceInfo().GetId(), workflowID, runID, requestID, int32(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED), events+1).Scan(&runs, &matches)
	if err != nil || runs != 1 || matches != 1 {
		return fmt.Errorf("workflow %s expected only completed run %s: runs=%d matches=%d err=%v", workflowID, runID, runs, matches, err)
	}
	return nil
}
