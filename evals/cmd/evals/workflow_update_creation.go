package main

import (
	"context"
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The unique queue has no poller until both listeners observe the initial
// history. No caller can receive an accepted update before startWorker.
func raceUpdateCreation(ctx context.Context, clients []wf.WorkflowServiceClient, addresses []string, req *wf.ExecuteMultiOperationRequest, startWorker func() error) (*wf.ExecuteMultiOperationResponse, error) {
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
	gate := make(chan struct{})
	var timings [calls]startTiming
	origin := time.Now()
	for i := range timings {
		timings[i].origin = origin
		go func() {
			call := context.WithValue(ctx, startTimingKey{}, &timings[i])
			request := proto.CloneOf(req)
			index := i % 2
			var remote peer.Peer
			<-gate
			resp, err := clients[index].ExecuteMultiOperation(call, request, grpc.Peer(&remote))
			if err == nil && (remote.Addr == nil || remote.Addr.String() != addresses[index]) {
				err = fmt.Errorf("unexpected peer %v", remote.Addr)
			}
			results <- result{i, resp, err}
		}()
	}
	close(gate)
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
		if sent != calls {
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
		break
	}
	poll := time.Since(origin).Nanoseconds()
	if err := startWorker(); err != nil {
		return nil, err
	}
	var winner, duplicate *wf.ExecuteMultiOperationResponse
	var creator string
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
			if winner != nil || s.GetFirstExecutionRunId() != exec.RunId {
				return nil, fmt.Errorf("unexpected creator: %v %v", winner, r.resp)
			}
			winner = r.resp
			creator = addresses[r.index%2]
		} else {
			if s.GetFirstExecutionRunId() != "" || (duplicate != nil && !proto.Equal(duplicate, r.resp)) {
				return nil, fmt.Errorf("inconsistent attached replies: %v %v", duplicate, r.resp)
			}
			duplicate = r.resp
		}
	}
	if winner == nil || duplicate == nil || !proto.Equal(winner.Responses[1], duplicate.Responses[1]) ||
		!proto.Equal(winner.Responses[0].GetStartWorkflow().GetLink(), duplicate.Responses[0].GetStartWorkflow().GetLink()) {
		return nil, fmt.Errorf("creator and attached update differ: %v %v", winner, duplicate)
	}
	fmt.Printf("Initial Update-with-Start go=2 rust=2 overlap=4 pre_accept_events=2 started=1 attached=3 creator=%s run=%s\n", creator, exec.RunId)
	return winner, nil
}
