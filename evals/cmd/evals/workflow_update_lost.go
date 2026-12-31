package main

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Only the probe's first call goes through this one-method loopback proxy.
// Keep its downstream RPC open until the observer cuts the transport.
type acceptanceProxy struct {
	wf.UnimplementedWorkflowServiceServer
	upstream wf.WorkflowServiceClient
	address  string
	observed chan *wf.ExecuteMultiOperationResponse
	calls    atomic.Int32
}

func (p *acceptanceProxy) ExecuteMultiOperation(ctx context.Context, req *wf.ExecuteMultiOperationRequest) (*wf.ExecuteMultiOperationResponse, error) {
	if p.calls.Add(1) != 1 {
		return nil, status.Error(codes.Internal, "unexpected automatic retry")
	}
	var remote peer.Peer
	resp, err := p.upstream.ExecuteMultiOperation(ctx, req, grpc.Peer(&remote))
	if err != nil {
		return nil, err
	}
	if remote.Addr == nil || remote.Addr.String() != p.address {
		return nil, status.Errorf(codes.Internal, "unexpected upstream peer %v", remote.Addr)
	}
	p.observed <- resp
	<-ctx.Done()
	return nil, ctx.Err()
}

func loseUpdateAcceptance(ctx context.Context, clients []wf.WorkflowServiceClient, addresses []string, creator int, req *wf.ExecuteMultiOperationRequest, replace func(context.Context) error) (*wf.ExecuteMultiOperationResponse, error) {
	timeout := 30 * time.Second
	if replace != nil {
		timeout = 120 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	defer listener.Close()
	proxy := &acceptanceProxy{upstream: clients[creator], address: addresses[creator], observed: make(chan *wf.ExecuteMultiOperationResponse, 1)}
	server := grpc.NewServer()
	wf.RegisterWorkflowServiceServer(server, proxy)
	go server.Serve(listener)
	defer server.Stop()
	conn, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	type result struct {
		resp *wf.ExecuteMultiOperationResponse
		err  error
	}
	caller := make(chan result, 1)
	go func() {
		resp, err := wf.NewWorkflowServiceClient(conn).ExecuteMultiOperation(ctx, proto.CloneOf(req))
		caller <- result{resp, err}
	}()
	var observed *wf.ExecuteMultiOperationResponse
	select {
	case observed = <-proxy.observed:
	case early := <-caller:
		return nil, fmt.Errorf("caller finished before fault: %v %v", early.resp, early.err)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if len(observed.GetResponses()) != 2 {
		return nil, fmt.Errorf("missing upstream operations: %v", observed)
	}
	s := observed.Responses[0].GetStartWorkflow()
	u := observed.Responses[1].GetUpdateWorkflow()
	id := req.Operations[1].GetUpdateWorkflow().GetRequest().GetMeta().GetUpdateId()
	if !s.GetStarted() || s.GetRunId() == "" || u.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED ||
		u.GetOutcome() != nil || u.GetUpdateRef().GetUpdateId() != id || u.GetUpdateRef().GetWorkflowExecution().GetRunId() != s.RunId {
		return nil, fmt.Errorf("upstream did not accept: %v", observed)
	}
	other := 1 - creator
	run := u.UpdateRef.WorkflowExecution
	before, err := fullLocalHistory(ctx, clients[other], req.Namespace, run)
	if err != nil {
		return nil, err
	}
	var accepted int64
	for _, event := range before.Events {
		if a := event.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil {
			if accepted != 0 || a.ProtocolInstanceId != id {
				return nil, fmt.Errorf("unexpected pre-loss acceptance: %v", event)
			}
			accepted = event.EventId
		}
		if event.GetWorkflowExecutionUpdateCompletedEventAttributes() != nil {
			return nil, fmt.Errorf("completed before fault: %v", event)
		}
	}
	if accepted == 0 {
		return nil, fmt.Errorf("no persisted acceptance before fault: %v", before)
	}
	link := u.GetLink().GetWorkflowEvent()
	if link.GetNamespace() != req.Namespace || link.GetWorkflowId() != run.WorkflowId || link.GetRunId() != run.RunId ||
		link.GetEventRef().GetEventId() != accepted || link.GetEventRef().GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED {
		return nil, fmt.Errorf("wrong acceptance link for event %d: %v", accepted, link)
	}

	// Stop only the proxy. No status or payload has been sent downstream.
	server.Stop()
	lost := <-caller
	if lost.resp != nil || status.Code(lost.err) != codes.Unavailable || proxy.calls.Load() != 1 {
		return nil, fmt.Errorf("expected one lost reply: calls=%d response=%v error=%v", proxy.calls.Load(), lost.resp, lost.err)
	}
	if replace != nil {
		if err := replace(ctx); err != nil {
			return nil, fmt.Errorf("replace History after acceptance %d: %w", accepted, err)
		}
		restored, err := fullLocalHistory(ctx, clients[other], req.Namespace, run)
		if err != nil || !proto.Equal(before, restored) {
			return nil, fmt.Errorf("accepted history changed before retry: %v %v %v", before, restored, err)
		}
		fmt.Printf("Accepted history restored before retry run=%s update=%s event=%d\n", run.RunId, id, accepted)
	}
	// The retry gets only the original request, without any learned run ID.
	var remote peer.Peer
	recovered, err := clients[other].ExecuteMultiOperation(ctx, req, grpc.Peer(&remote))
	if err != nil || remote.Addr == nil || remote.Addr.String() != addresses[other] || len(recovered.GetResponses()) != 2 {
		return nil, fmt.Errorf("retry peer=%v response=%v error=%v", remote.Addr, recovered, err)
	}
	restarted := recovered.Responses[0].GetStartWorkflow()
	if restarted.GetStarted() || restarted.GetRunId() != s.RunId || restarted.GetStatus() != s.GetStatus() ||
		!proto.Equal(recovered.Responses[1], observed.Responses[1]) {
		return nil, fmt.Errorf("retry did not attach: original=%v retry=%v", observed, recovered)
	}
	after, err := fullLocalHistory(ctx, clients[creator], req.Namespace, run)
	if err != nil || !proto.Equal(before, after) {
		return nil, fmt.Errorf("retry changed accepted history: %v %v %v", before, after, err)
	}
	fmt.Printf("Lost acceptance creator=%s retry=%s caller=Unavailable attached=true event=%d run=%s\n", addresses[creator], addresses[other], accepted, s.RunId)
	// Keep the upstream observation only as the oracle for the existing
	// completion, SQL and closed-replay checks.
	return observed, nil
}
