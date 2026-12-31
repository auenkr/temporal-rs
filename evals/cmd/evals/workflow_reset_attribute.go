package main

import (
	"bytes"
	"context"
	"fmt"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// No persistence, observer ID, mutation or timestamp input. Only the eval
// harness knows the number of runs and the actual successful response.
type resetEvidenceReader interface {
	resetReader
	ListWorkflowExecutions(context.Context, *wf.ListWorkflowExecutionsRequest, ...grpc.CallOption) (*wf.ListWorkflowExecutionsResponse, error)
	GetWorkflowExecutionHistory(context.Context, *wf.GetWorkflowExecutionHistoryRequest, ...grpc.CallOption) (*wf.GetWorkflowExecutionHistoryResponse, error)
}

type resetEvidence struct {
	runs, sameReason int
	matches          []string
}

func resetPublicEvidence(ctx context.Context, reader resetEvidenceReader, req *wf.ResetWorkflowExecutionRequest) (resetEvidence, error) {
	var evidence resetEvidence
	base := req.WorkflowExecution
	if uuid.Validate(base.WorkflowId) != nil || base.RunId == "" || req.RequestId == "" {
		return evidence, fmt.Errorf("expected explicit fixture IDs")
	}
	// The isolated fixture has three runs and short histories. Fail closed
	// on a partial result instead of treating it as a unique observation.
	list, err := reader.ListWorkflowExecutions(ctx, &wf.ListWorkflowExecutionsRequest{
		Namespace: req.Namespace, Query: "WorkflowId = '" + base.WorkflowId + "'", PageSize: 10,
	})
	if err != nil || len(list.GetNextPageToken()) != 0 {
		return evidence, fmt.Errorf("incomplete reset visibility: %v", err)
	}
	seen := map[string]bool{}
	for _, row := range list.Executions {
		exec := row.GetExecution()
		if exec.GetWorkflowId() != base.WorkflowId || exec.RunId == "" || seen[exec.RunId] {
			return resetEvidence{}, fmt.Errorf("invalid visibility candidate")
		}
		seen[exec.RunId] = true
		evidence.runs++
		page, err := reader.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: req.Namespace, Execution: exec})
		if err != nil || len(page.GetNextPageToken()) != 0 || len(page.GetHistory().GetEvents()) == 0 {
			return resetEvidence{}, fmt.Errorf("incomplete candidate history: %v", err)
		}
		wire, err := proto.Marshal(page.History)
		if err != nil || bytes.Contains(wire, []byte(req.RequestId)) {
			return resetEvidence{}, fmt.Errorf("review history for reset request ID evidence: %v", err)
		}
		for _, event := range page.History.Events {
			fork := event.GetWorkflowTaskFailedEventAttributes()
			if event.EventId != req.WorkflowTaskFinishEventId || fork.GetCause() != enums.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW ||
				fork.GetBaseRunId() != base.RunId || fork.GetNewRunId() != exec.RunId {
				continue
			}
			if fork.GetFailure().GetMessage() == req.Reason {
				evidence.sameReason++
			}
			desc, err := reader.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: req.Namespace, Execution: exec})
			if err != nil || !proto.Equal(desc.GetWorkflowExecutionInfo().GetExecution(), exec) {
				return resetEvidence{}, fmt.Errorf("describe candidate: %v", err)
			}
			entry := desc.GetWorkflowExtendedInfo().GetRequestIdInfos()[req.RequestId]
			if entry.GetEventId() == 1 && entry.GetEventType() == enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED && !entry.GetBuffered() {
				evidence.matches = append(evidence.matches, exec.RunId)
			}
		}
	}
	return evidence, nil
}

func checkResetAttribution(ctx context.Context, reader resetEvidenceReader, original *wf.ResetWorkflowExecutionRequest, observed string, continued bool) error {
	var evidence resetEvidence
	if err := awaitRestore(ctx, "reset candidates visible", func(ctx context.Context) error {
		var err error
		evidence, err = resetPublicEvidence(ctx, reader, original)
		if err != nil || evidence.runs != 3 {
			return fmt.Errorf("public reset runs=%d: %v", evidence.runs, err)
		}
		return nil
	}); err != nil {
		return err
	}
	want := 2
	if continued {
		want = 1
	}
	if evidence.sameReason != want || len(evidence.matches) != 1 || evidence.matches[0] != observed {
		return fmt.Errorf("continued=%t unexpected public evidence %+v", continued, evidence)
	}
	absent := proto.CloneOf(original)
	absent.RequestId = uuid.NewString()
	negative, err := resetPublicEvidence(ctx, reader, absent)
	if err != nil || negative.runs != 3 || negative.sameReason != want || len(negative.matches) != 0 {
		return fmt.Errorf("unrelated request evidence %+v: %v", negative, err)
	}
	fmt.Printf("Reset attribution continued=%t same_reason=%d history_id=false describe_matches=1 unrelated_matches=0\n", continued, want)
	return nil
}
