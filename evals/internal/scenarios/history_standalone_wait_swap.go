package scenarios

import (
	"context"
	"fmt"
	"time"

	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
)

func HistoryStandaloneWaitSwap(original string) Scenario {
	return standaloneReplacement(original, "history_standalone_wait_swap")
}

type activityWaitResult struct {
	response *wf.DescribeActivityExecutionResponse
	err      error
}

func describeWithToken(ctx context.Context, api wf.WorkflowServiceClient, query *wf.DescribeActivityExecutionRequest, snapshot *wf.DescribeActivityExecutionResponse) activityWaitResult {
	if len(snapshot.GetLongPollToken()) == 0 || snapshot.GetRunId() != query.RunId {
		return activityWaitResult{err: fmt.Errorf("missing or wrong-run snapshot for %s", query.RunId)}
	}
	request := proto.Clone(query).(*wf.DescribeActivityExecutionRequest)
	request.LongPollToken = snapshot.GetLongPollToken()
	response, err := api.DescribeActivityExecution(ctx, request)
	return activityWaitResult{response: response, err: err}
}

func unchangedActivityWait(ctx context.Context, api wf.WorkflowServiceClient, query *wf.DescribeActivityExecutionRequest, snapshot *wf.DescribeActivityExecutionResponse) error {
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	start := time.Now()
	observed := describeWithToken(deadline, api, query, snapshot)
	elapsed := time.Since(start)
	if elapsed < time.Second || deadline.Err() != nil || observed.err != nil || !proto.Equal(observed.response, &wf.DescribeActivityExecutionResponse{}) {
		return fmt.Errorf("unchanged %s run=%s elapsed=%s response=%v error=%v", snapshot.GetInfo().GetStatus(), query.RunId, elapsed, observed.response, observed.err)
	}
	fmt.Printf("unchanged %s run=%s elapsed=%s empty=true\n", snapshot.GetInfo().GetStatus(), query.RunId, elapsed)
	return nil
}

func advancedActivityWait(ctx context.Context, api wf.WorkflowServiceClient, query *wf.DescribeActivityExecutionRequest, before, started *wf.DescribeActivityExecutionResponse) error {
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	observed := describeWithToken(deadline, api, query, before)
	if observed.err != nil || !proto.Equal(observed.response, started) {
		return fmt.Errorf("pre-swap scheduled token got=%v want=%v: %v", observed.response, started, observed.err)
	}
	return nil
}
