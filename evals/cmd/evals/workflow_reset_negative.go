package main

import (
	"context"
	"fmt"

	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// This adapter exposes only public reads. The two Describe faults modify
// copies, never execution state or the response used by another check.
type resetReadFault struct {
	resetEvidenceReader
	kind, id string
	applied  bool
}

func (f *resetReadFault) ListWorkflowExecutions(ctx context.Context, req *wf.ListWorkflowExecutionsRequest, opts ...grpc.CallOption) (*wf.ListWorkflowExecutionsResponse, error) {
	if f.kind == "page" {
		req = proto.CloneOf(req)
		req.PageSize = 1
	}
	list, err := f.resetEvidenceReader.ListWorkflowExecutions(ctx, req, opts...)
	if err != nil {
		return nil, err
	}
	if f.kind == "page" {
		f.applied = len(list.Executions) == 1 && len(list.NextPageToken) > 0
	}
	if f.kind == "omitted" || f.kind == "parent" {
		list = proto.CloneOf(list)
		for i, row := range list.Executions {
			if (f.kind == "omitted" && row.Status == enums.WORKFLOW_EXECUTION_STATUS_RUNNING) ||
				(f.kind == "parent" && row.Status == enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW) {
				list.Executions = append(list.Executions[:i], list.Executions[i+1:]...)
				f.applied = len(list.NextPageToken) == 0
				break
			}
		}
	}
	return list, nil
}

func (f *resetReadFault) DescribeWorkflowExecution(ctx context.Context, req *wf.DescribeWorkflowExecutionRequest, opts ...grpc.CallOption) (*wf.DescribeWorkflowExecutionResponse, error) {
	desc, err := f.resetEvidenceReader.DescribeWorkflowExecution(ctx, req, opts...)
	if err != nil || req.Execution.GetRunId() == "" {
		return desc, err
	}
	desc = proto.CloneOf(desc)
	tags := desc.GetWorkflowExtendedInfo().GetRequestIdInfos()
	switch f.kind {
	case "missing":
		if tags[f.id] != nil {
			delete(tags, f.id)
			f.applied = true
		}
	case "duplicate":
		if tags[f.id] == nil {
			for _, tag := range tags {
				if tag.GetEventId() == 1 && tag.GetEventType() == enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
					tags[f.id] = proto.CloneOf(tag)
					f.applied = true
					break
				}
			}
		}
	}
	return desc, nil
}

func checkResetReadFaults(ctx context.Context, reader resetEvidenceReader, req *wf.ResetWorkflowExecutionRequest, continued bool) error {
	faults := []string{"page", "omitted", "missing"}
	if continued {
		faults = append(faults, "parent")
	} else {
		// Only the second-reset case has two genuine forks at the same point.
		faults = append(faults, "duplicate")
	}
	for _, kind := range faults {
		fault := &resetReadFault{resetEvidenceReader: reader, kind: kind, id: req.RequestId}
		evidence, err := resetPublicEvidence(ctx, fault, req)
		if !fault.applied || evidence.candidate() != "" {
			return fmt.Errorf("fault=%s applied=%t evidence=%+v: %v", kind, fault.applied, evidence, err)
		}
		switch kind {
		case "page", "omitted", "parent":
			if err == nil || len(evidence.matches) != 0 {
				return fmt.Errorf("accepted incomplete visibility: %s", kind)
			}
		default:
			want := 0
			if kind == "duplicate" {
				want = 2
			}
			if err != nil || evidence.runs != 3 || len(evidence.matches) != want {
				return fmt.Errorf("fault=%s evidence=%+v: %v", kind, evidence, err)
			}
		}
		fmt.Printf("Reset negative fault=%s decision=unresolved continued=%t\n", kind, continued)
	}
	return nil
}
