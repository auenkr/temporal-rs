package batcher

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	batchpb "go.temporal.io/api/batch/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/mocks"
	batchspb "go.temporal.io/server/api/batch/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/quotas"
	"google.golang.org/grpc"
)

type closingFrontend struct {
	workflowservice.WorkflowServiceClient
	mode string
}

func (frontend closingFrontend) RequestCancelWorkflowExecution(_ context.Context, request *workflowservice.RequestCancelWorkflowExecutionRequest, _ ...grpc.CallOption) (*workflowservice.RequestCancelWorkflowExecutionResponse, error) {
	target := request.WorkflowExecution
	if frontend.mode == "ledger" {
		fmt.Printf("ledger %s %s %s\n", target.WorkflowId, target.RunId, request.RequestId)
		var reply string
		if _, err := fmt.Fscanln(os.Stdin, &reply); err != nil || reply != "ok" {
			panic("missing ledger reply")
		}
		return &workflowservice.RequestCancelWorkflowExecutionResponse{}, nil
	}
	fmt.Printf("closing %s %s %s %s\n", frontend.mode, target.WorkflowId, target.RunId, request.RequestId)
	if frontend.mode == "explicit" && (target.WorkflowId == "w8" || target.WorkflowId == "w9" || target.WorkflowId == "w10") {
		return nil, serviceerror.NewNotFound("closed")
	}
	return &workflowservice.RequestCancelWorkflowExecutionResponse{}, nil
}

func TestClosingTargetReplay(t *testing.T) {
	cases := map[string]int{"query": 10, "unsaved": 8, "explicit": 11}
	pending := strings.Fields(os.Getenv("EVAL_BATCH_PENDING"))
	if len(pending) > 0 {
		cases = map[string]int{"ledger": len(pending)}
	}
	for mode, expected := range cases {
		worker := &activities{}
		worker.FrontendClient = closingFrontend{mode: mode}
		batch := &batchspb.BatchOperationInput{
			BatchType: enumspb.BATCH_OPERATION_TYPE_CANCEL_WORKFLOW,
			Request: &workflowservice.StartBatchOperationRequest{
				Namespace: "test", JobId: "job", Reason: "why",
				Operation: &workflowservice.StartBatchOperationRequest_CancellationOperation{
					CancellationOperation: &batchpb.BatchOperationCancellation{},
				},
			},
		}
		before := HeartBeatDetails{TotalEstimate: 11}
		config := batchProcessorConfig{targetExecutionType: enumspb.EXECUTION_TYPE_WORKFLOW, concurrency: 1}
		client := &mocks.Client{}
		if mode != "explicit" && mode != "ledger" {
			if mode == "query" {
				before.CurrentPage, before.SuccessCount, before.PageToken = 1, 2, []byte("2")
			}
			config.initialPageToken = before.PageToken
			config.adjustedQuery = worker.adjustQueryBatchTypeEnum("WorkflowType = 'x'", batch.BatchType)
			end := before.SuccessCount + 8
			for start := before.SuccessCount; start < end; start += 2 {
				response := &workflowservice.ListWorkflowExecutionsResponse{}
				for number := start; number < start+2; number++ {
					response.Executions = append(response.Executions, &workflowpb.WorkflowExecutionInfo{
						Execution: &commonpb.WorkflowExecution{WorkflowId: fmt.Sprintf("w%d", number), RunId: fmt.Sprintf("r%d", number)},
					})
				}
				if start+2 < end {
					response.NextPageToken = []byte(fmt.Sprint(start + 2))
				}
				client.On("ListWorkflow", mock.Anything, mock.MatchedBy(func(request *workflowservice.ListWorkflowExecutionsRequest) bool {
					if start == 0 {
						return len(request.NextPageToken) == 0
					}
					return string(request.NextPageToken) == fmt.Sprint(start)
				})).Return(response, nil).Once()
			}
		} else {
			for i := range expected {
				number := fmt.Sprint(i)
				if mode == "ledger" {
					number = pending[i]
				}
				config.initialTargetExecutions = append(config.initialTargetExecutions, &commonpb.Execution{
					Type: enumspb.EXECUTION_TYPE_WORKFLOW, BusinessId: "w" + number, RunId: "r" + number,
				})
			}
		}
		process := func(ctx context.Context, tasks chan task, results chan taskResponse, limiter quotas.RequestRateLimiter, frontend workflowservice.WorkflowServiceClient, handler metrics.Handler, logger log.Logger) {
			worker.startTaskProcessor(ctx, batch, "test", tasks, results, limiter, frontend, handler, logger)
		}
		limiter := quotas.NewRequestRateLimiterAdapter(quotas.NewDefaultOutgoingRateLimiter(func() float64 { return 10000 }))
		ctx, cancel := context.WithCancel(t.Context())
		result, err := worker.processWorkflowsWithProactiveFetching(ctx, config, process, limiter, client, metrics.NoopMetricsHandler, log.NewTestLogger(), before)
		cancel()
		require.NoError(t, err)
		require.Equal(t, expected, result.SuccessCount)
		require.Zero(t, result.ErrorCount)
		client.AssertExpectations(t)
	}
}

func TestClosingTargetCheckpoint(t *testing.T) {
	for remaining, reported := range map[int]int{8: 10, 9: 11} {
		var progress HeartBeatDetails
		first := &page{executionInfos: make([]*workflowpb.WorkflowExecutionInfo, 2), nextPageToken: []byte("saved")}
		second := &page{pageNumber: 1, executionInfos: make([]*workflowpb.WorkflowExecutionInfo, 2), nextPageToken: []byte("later"), prev: first}
		first.next = second
		for _, result := range []*page{first, first, second} {
			result.successCount++
			recordCompletedPages(&progress, result)
		}
		if progress.SuccessCount != 2 || progress.CurrentPage != 1 || string(progress.PageToken) != "saved" {
			t.Fatalf("partial page changed checkpoint: %+v", progress)
		}
		retry := &page{pageNumber: progress.CurrentPage, executionInfos: make([]*workflowpb.WorkflowExecutionInfo, remaining)}
		for range remaining {
			retry.successCount++
			recordCompletedPages(&progress, retry)
		}
		if progress.SuccessCount != reported || progress.ErrorCount != 0 || len(progress.PageToken) != 0 {
			t.Fatalf("%d retry rows: %+v", remaining, progress)
		}
	}
}

func TestClosingTargetGap(t *testing.T) {
	progress := HeartBeatDetails{TotalEstimate: 11}
	var pages [3]page
	for i := range pages {
		p := &pages[i]
		p.pageNumber = i
		p.nextPageToken = []byte(fmt.Sprint(2 * (i + 1)))
		p.executionInfos = make([]*workflowpb.WorkflowExecutionInfo, 2)
		if i > 0 {
			p.prev = &pages[i-1]
			p.prev.next = p
		}
	}
	for _, id := range []int{0, 0, 1, 2, 2, 1} {
		p := &pages[id]
		p.successCount++
		recordCompletedPages(&progress, p)
		wire, err := json.Marshal(progress)
		require.NoError(t, err)
		fmt.Printf("prefix %s\n", wire)
	}
	require.Equal(t, 6, progress.SuccessCount)
	require.Equal(t, 3, progress.CurrentPage)
}
