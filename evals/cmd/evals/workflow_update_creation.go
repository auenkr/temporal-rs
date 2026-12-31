package main

import (
	"context"
	"fmt"
	"os"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func raceUpdateCreation(ctx context.Context, clients []wf.WorkflowServiceClient, addresses []string, req *wf.ExecuteMultiOperationRequest, startWorker func() error) (*wf.ExecuteMultiOperationResponse, error) {
	burst, err := updateCreationBurst(ctx, clients, addresses, [4]*wf.ExecuteMultiOperationRequest{req, req, req, req}, startWorker)
	if err != nil {
		return nil, err
	}
	winner := burst.replies[burst.creator]
	var duplicate *wf.ExecuteMultiOperationResponse
	for i, resp := range burst.replies {
		if i == burst.creator {
			continue
		}
		if duplicate != nil && !proto.Equal(duplicate, resp) {
			return nil, fmt.Errorf("inconsistent attached replies: %v %v", duplicate, resp)
		}
		duplicate = resp
	}
	if !proto.Equal(winner.Responses[1], duplicate.Responses[1]) {
		return nil, fmt.Errorf("creator and attached update differ: %v %v", winner, duplicate)
	}
	return winner, nil
}

type creationBurst struct {
	creator int
	replies [4]*wf.ExecuteMultiOperationResponse
}

// The unique queue has no poller until both listeners observe the initial
// history. No caller can receive an accepted update before startWorker.
func updateCreationBurst(ctx context.Context, clients []wf.WorkflowServiceClient, addresses []string, requests [4]*wf.ExecuteMultiOperationRequest, startWorker func() error) (*creationBurst, error) {
	req := requests[0]
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	for _, api := range clients {
		if _, err := api.GetSystemInfo(ctx, &wf.GetSystemInfoRequest{}); err != nil {
			return nil, err
		}
	}
	const calls = 4
	type result struct {
		index int
		resp  *wf.ExecuteMultiOperationResponse
		err   error
	}
	results := make(chan result, calls)
	rustFirst := os.Getenv("EVALS_UPDATE_RUST_FIRST") == "true"
	const leader = 1 // Odd callers use the Rust listener.
	gate := make(chan struct{})
	var timings [calls]startTiming
	origin := time.Now()
	for i := range timings {
		timings[i].origin = origin
		go func() {
			call := context.WithValue(ctx, startTimingKey{}, &timings[i])
			request := proto.CloneOf(requests[i])
			index := i % 2
			var remote peer.Peer
			if !rustFirst || i != leader {
				select {
				case <-gate:
				case <-ctx.Done():
					return
				}
			}
			resp, err := clients[index].ExecuteMultiOperation(call, request, grpc.Peer(&remote))
			if err == nil && (remote.Addr == nil || remote.Addr.String() != addresses[index]) {
				err = fmt.Errorf("unexpected peer %v", remote.Addr)
			}
			results <- result{i, resp, err}
		}()
	}
	expected := calls
	if rustFirst {
		expected = 1
	} else {
		close(gate)
	}
	var prefix *historypb.History
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	exec := &commonpb.WorkflowExecution{WorkflowId: req.Operations[0].GetStartWorkflow().WorkflowId}
	for {
		select {
		case early := <-results:
			return nil, fmt.Errorf("caller %d returned before worker start: %v %v", early.index, early.resp, early.err)
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-tick.C:
		}
		sent := 0
		for i := range timings {
			if timings[i].rpcSent.Load() > 0 {
				sent++
			}
		}
		if sent != expected {
			continue
		}
		h, err := fullLocalHistory(ctx, clients[0], req.Namespace, exec)
		if status.Code(err) == codes.NotFound {
			continue
		}
		if err != nil || len(h.GetEvents()) != 2 || h.Events[1].GetWorkflowTaskScheduledEventAttributes() == nil {
			return nil, fmt.Errorf("expected unpolled workflow: %v %v", h, err)
		}
		other, err := fullLocalHistory(ctx, clients[1], req.Namespace, exec)
		if err != nil || !proto.Equal(h, other) {
			return nil, fmt.Errorf("pre-acceptance histories differ: %v %v %v", h, other, err)
		}
		exec.RunId = h.Events[0].GetWorkflowExecutionStartedEventAttributes().GetFirstExecutionRunId()
		if exec.RunId == "" {
			return nil, fmt.Errorf("missing initial run: %v", h)
		}
		if expected == 1 {
			// Creation is ordered, but Rust is still waiting for acceptance.
			// Both Frontends must see its run before any follower can send.
			prefix = h
			expected = calls
			fmt.Printf("Rust first observed by both Frontends before followers events=2 run=%s\n", exec.RunId)
			exec.RunId = "" // Resolve current independently again after all sends.
			close(gate)
			continue
		}
		if prefix != nil && !proto.Equal(prefix, h) {
			return nil, fmt.Errorf("followers changed unpolled history: %v -> %v", prefix, h)
		}
		break
	}
	poll := time.Since(origin).Nanoseconds()
	if err := startWorker(); err != nil {
		return nil, err
	}
	burst := &creationBurst{creator: -1}
	for range calls {
		r := <-results
		if r.err != nil || len(r.resp.GetResponses()) != 2 {
			return nil, fmt.Errorf("initial caller %d: %v %v", r.index, r.resp, r.err)
		}
		t := &timings[r.index]
		if t.rpcSent.Load() >= poll || t.rpcReply.Load() <= poll {
			return nil, fmt.Errorf("initial caller %d did not span worker start", r.index)
		}
		s := r.resp.Responses[0].GetStartWorkflow()
		if s.GetRunId() != exec.RunId || s.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return nil, fmt.Errorf("initial run mismatch: %v", r.resp)
		}
		if s.GetStarted() {
			if rustFirst && r.index != leader {
				return nil, fmt.Errorf("caller %d created instead of the gated Rust leader", r.index)
			}
			if burst.creator != -1 || s.GetFirstExecutionRunId() != exec.RunId {
				return nil, fmt.Errorf("unexpected creator: %d %v", burst.creator, r.resp)
			}
			burst.creator = r.index
		} else if s.GetFirstExecutionRunId() != "" {
			return nil, fmt.Errorf("unexpected attached first execution ID: %v", s)
		}
		burst.replies[r.index] = r.resp
	}
	if burst.creator == -1 {
		return nil, fmt.Errorf("no creator: %v", burst.replies)
	}
	link := burst.replies[burst.creator].Responses[0].GetStartWorkflow().GetLink()
	for _, resp := range burst.replies {
		if !proto.Equal(link, resp.Responses[0].GetStartWorkflow().GetLink()) {
			return nil, fmt.Errorf("inconsistent start links: %v", resp)
		}
	}
	creator := addresses[burst.creator%2]
	fmt.Printf("Initial Update-with-Start go=2 rust=2 overlap=4 pre_accept_events=2 started=1 attached=3 creator=%s run=%s rust_first=%t\n", creator, exec.RunId, rustFirst)
	return burst, nil
}
