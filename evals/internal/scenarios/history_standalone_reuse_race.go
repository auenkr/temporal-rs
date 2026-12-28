package scenarios

import (
	"context"
	"fmt"
	"sync"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	details "go.temporal.io/api/errordetails/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func raceClosedActivity(ctx context.Context, api wf.WorkflowServiceClient, request *wf.StartActivityExecutionRequest) (*wf.StartActivityExecutionResponse, error) {
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	peer := wf.NewWorkflowServiceClient(conn)
	if _, err := peer.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: request.Namespace, ActivityId: request.ActivityId}); err != nil {
		return nil, fmt.Errorf("second client readiness: %w", err)
	}
	type contender struct {
		request  *wf.StartActivityExecutionRequest
		response *wf.StartActivityExecutionResponse
		err      error
	}
	var ready sync.WaitGroup
	ready.Add(2)
	gate := make(chan struct{})
	results := make(chan contender, 2)
	for _, client := range []wf.WorkflowServiceClient{api, peer} {
		candidate := proto.Clone(request).(*wf.StartActivityExecutionRequest)
		candidate.RequestId = uuid.NewString()
		candidate.IdConflictPolicy = enums.ACTIVITY_ID_CONFLICT_POLICY_FAIL
		go func() {
			ready.Done()
			<-gate
			response, err := client.StartActivityExecution(ctx, candidate)
			results <- contender{candidate, response, err}
		}()
	}
	ready.Wait()
	close(gate)
	winner, loser := <-results, <-results
	if winner.err != nil {
		winner, loser = loser, winner
	}
	if winner.err != nil || !winner.response.GetStarted() || winner.response.GetRunId() == "" || loser.err == nil || loser.response != nil {
		return nil, fmt.Errorf("expected one winner: first=%s/%v second=%s/%v", winner.response.GetRunId(), winner.err, loser.response.GetRunId(), loser.err)
	}
	run := winner.response.GetRunId()
	before, err := reuseSnapshot(ctx, request.ActivityId, run, 2)
	if err != nil {
		return nil, err
	}
	rejection := status.Convert(loser.err)
	if rejection.Code() != codes.AlreadyExists || rejection.Message() != "activity execution already started" || len(rejection.Details()) != 1 {
		return nil, fmt.Errorf("winner=%s losing status=%v details=%v", run, loser.err, rejection.Details())
	}
	detail, ok := rejection.Details()[0].(*details.ActivityExecutionAlreadyStartedFailure)
	if !ok || detail.GetStartRequestId() != winner.request.RequestId || detail.GetRunId() != run {
		return nil, fmt.Errorf("winner request=%s run=%s conflict=%v", winner.request.RequestId, run, rejection.Details())
	}
	replay, err := api.StartActivityExecution(ctx, winner.request)
	if err != nil || replay.GetStarted() || replay.GetRunId() != run || replay.GetEagerActivityTask() != nil {
		return nil, fmt.Errorf("winner replay: %v %v", replay, err)
	}
	if after, err := reuseSnapshot(ctx, request.ActivityId, run, 2); err != nil || after != before {
		return nil, fmt.Errorf("winner replay changed pointer or runs: %v", err)
	}
	fmt.Printf("reuse-race winner=%s request=%s loser=%s conflict=AlreadyExists replay=unchanged\n", run, winner.request.RequestId, loser.request.RequestId)
	return winner.response, nil
}
