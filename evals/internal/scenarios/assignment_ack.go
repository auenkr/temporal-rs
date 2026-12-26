package scenarios

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// The relay records the real Frontend response as an independent oracle. The
// caller sees only a transport failure and must retry its original request.
type ruleRelay struct {
	wf.UnimplementedWorkflowServiceServer
	upstream wf.WorkflowServiceClient
	result   chan ruleResult
}

type ruleResult struct {
	response *wf.UpdateWorkerVersioningRulesResponse
	err      error
}

func (p *ruleRelay) UpdateWorkerVersioningRules(ctx context.Context, req *wf.UpdateWorkerVersioningRulesRequest) (*wf.UpdateWorkerVersioningRulesResponse, error) {
	response, err := p.upstream.UpdateWorkerVersioningRules(ctx, req)
	select {
	case p.result <- ruleResult{response, err}:
	case <-ctx.Done():
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (r *assignmentRace) loseAcknowledgment(ctx context.Context, e *Env, next string) error {
	_, version, err := r.snapshot(ctx)
	if err != nil {
		return err
	}
	limited, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	listener := bufconn.Listen(1 << 20)
	defer listener.Close()
	relay := &ruleRelay{upstream: e.Client.WorkflowService(), result: make(chan ruleResult, 1)}
	server := grpc.NewServer()
	defer server.Stop()
	wf.RegisterWorkflowServiceServer(server, relay)
	go server.Serve(listener)
	conn, err := grpc.NewClient("passthrough:///rule-relay", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		return err
	}
	defer conn.Close()
	req := r.request(e, r.committed.ConflictToken, r.loser, false)
	caller := make(chan ruleResult, 1)
	go func() {
		response, err := wf.NewWorkflowServiceClient(conn).UpdateWorkerVersioningRules(limited, req)
		caller <- ruleResult{response, err}
	}()
	var committed ruleResult
	select {
	case committed = <-relay.result:
	case early := <-caller:
		return fmt.Errorf("caller finished before commit: %v", early.err)
	case <-limited.Done():
		return limited.Err()
	}
	if committed.err != nil {
		return fmt.Errorf("upstream replacement: %w", committed.err)
	}
	token := committed.response.GetConflictToken()
	if len(token) == 0 || bytes.Equal(token, req.ConflictToken) || bytes.Equal(token, r.stale) {
		return errors.New("committed replacement did not advance token")
	}
	durable, after, err := r.snapshot(limited)
	if err != nil {
		return err
	}
	if after != version+1 {
		return fmt.Errorf("commit advanced version %d to %d", version, after)
	}
	// Drop the connection while the successful reply is still held in the relay.
	server.Stop()
	lost := <-caller
	if lost.response != nil || status.Code(lost.err) != codes.Unavailable {
		return fmt.Errorf("expected lost reply, got %v, %v", lost.response, lost.err)
	}
	previous := e.Cluster.PIDs()["matching"]
	if err = e.Cluster.CrashService("matching"); err != nil {
		return err
	}
	if err = e.Cluster.StartMatchingReplacement(ctx, next, previous); err != nil {
		return err
	}
	r.committed = committed.response
	if err = r.verify(ctx, e, r.loser); err != nil {
		return err
	}
	response, err := e.Client.WorkflowService().UpdateWorkerVersioningRules(ctx, req)
	if response != nil {
		return errors.New("stale replay returned a response")
	}
	if err = staleAssignment(err, req.ConflictToken, token); err != nil {
		return err
	}
	row, _, err := r.snapshot(ctx)
	if err != nil {
		return err
	}
	if row != durable {
		return errors.New("takeover or stale retry changed committed row or reverse index")
	}
	if err = r.verify(ctx, e, r.loser); err != nil {
		return err
	}
	fmt.Printf("Matching lost reply Unavailable pid=%d committed version=%d token retained and stale retry rejected by %s\n", previous, after, next)
	return nil
}
