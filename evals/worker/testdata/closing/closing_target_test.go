package batcher

import (
	"testing"

	workflowpb "go.temporal.io/api/workflow/v1"
)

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
