package main

import (
	"context"
	"fmt"

	enumspb "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
)

type terminalProjection struct {
	activity *wf.ListActivityExecutionsResponse
	nexus    *wf.ListNexusOperationExecutionsResponse
}

func (p *terminalProjection) compare(other *terminalProjection) error {
	if !proto.Equal(p.activity, other.activity) || !proto.Equal(p.nexus, other.nexus) {
		return fmt.Errorf("terminal list mismatch: Go %v %v, Rust %v %v", p.activity, p.nexus, other.activity, other.nexus)
	}
	return nil
}

func (s *standaloneTargets) terminatePair(ctx context.Context, api wf.WorkflowServiceClient, ns string) error {
	if _, err := api.TerminateActivityExecution(ctx, &wf.TerminateActivityExecutionRequest{
		Namespace: ns, ActivityId: "target-0", RunId: s.activity[0], Reason: "visibility eval",
	}); err != nil {
		return fmt.Errorf("terminate activity: %w", err)
	}
	if _, err := api.TerminateNexusOperationExecution(ctx, &wf.TerminateNexusOperationExecutionRequest{
		Namespace: ns, OperationId: "target-0", RunId: s.nexus[0], Reason: "visibility eval",
	}); err != nil {
		return fmt.Errorf("terminate Nexus: %w", err)
	}
	return nil
}

func (s *standaloneTargets) closedPair(ctx context.Context, api wf.WorkflowServiceClient, ns, workflowRun string) (*terminalProjection, error) {
	// Both divisions contain a terminated target-0 and two open controls.
	// An unscoped query would see both terminal runs, or the ordinary workflow.
	out := &terminalProjection{}
	for _, tc := range []struct {
		filter string
		byID   bool
		want   int
	}{
		{"CloseTime is not null", false, 1},
		{"CloseTime is not null and ExecutionStatus = 'Terminated'", true, 1},
		{"CloseTime is null", true, 0},
		{"CloseTime is null", false, 2},
	} {
		aq, nq := tc.filter, tc.filter
		if tc.byID {
			aq += " and TemporalActivityId = 'target-0'"
			nq += " and TemporalOperationId = 'target-0'"
		}
		a, err := api.ListActivityExecutions(ctx, &wf.ListActivityExecutionsRequest{Namespace: ns, Query: aq, PageSize: 5})
		if err != nil || len(a.GetExecutions()) != tc.want {
			return nil, fmt.Errorf("activity list %s: %v %v", aq, a, err)
		}
		ac, err := api.CountActivityExecutions(ctx, &wf.CountActivityExecutionsRequest{Namespace: ns, Query: aq})
		if err != nil || ac.GetCount() != int64(tc.want) {
			return nil, fmt.Errorf("activity count %s: %v %v", aq, ac, err)
		}
		n, err := api.ListNexusOperationExecutions(ctx, &wf.ListNexusOperationExecutionsRequest{Namespace: ns, Query: nq, PageSize: 5})
		if err != nil || len(n.GetOperations()) != tc.want {
			return nil, fmt.Errorf("Nexus list %s: %v %v", nq, n, err)
		}
		nc, err := api.CountNexusOperationExecutions(ctx, &wf.CountNexusOperationExecutionsRequest{Namespace: ns, Query: nq})
		if err != nil || nc.GetCount() != int64(tc.want) {
			return nil, fmt.Errorf("Nexus count %s: %v %v", nq, nc, err)
		}
		if tc.want == 1 {
			ar, nr := a.Executions[0], n.Operations[0]
			if ar.ActivityId != "target-0" || ar.RunId != s.activity[0] || ar.Status != enumspb.ACTIVITY_EXECUTION_STATUS_TERMINATED ||
				ar.CloseTime == nil || ar.ScheduleTime == nil || ar.CloseTime.AsTime().Before(ar.ScheduleTime.AsTime()) ||
				ar.ExecutionDuration == nil || ar.ExecutionDuration.AsDuration() != ar.CloseTime.AsTime().Sub(ar.ScheduleTime.AsTime()) {
				return nil, fmt.Errorf("wrong terminal activity: %v", ar)
			}
			if nr.OperationId != "target-0" || nr.RunId != s.nexus[0] || nr.Status != enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TERMINATED ||
				nr.CloseTime == nil || nr.ScheduleTime == nil || nr.CloseTime.AsTime().Before(nr.ScheduleTime.AsTime()) ||
				nr.ExecutionDuration == nil || nr.ExecutionDuration.AsDuration() != nr.CloseTime.AsTime().Sub(nr.ScheduleTime.AsTime()) {
				return nil, fmt.Errorf("wrong terminal Nexus: %v", nr)
			}
			if out.activity != nil && (!proto.Equal(out.activity, a) || !proto.Equal(out.nexus, n)) {
				return nil, fmt.Errorf("terminal filters returned different executions")
			}
			out.activity, out.nexus = a, n
		}
	}
	const open = "WorkflowId = 'target-0' and CloseTime is null"
	w, err := api.ListWorkflowExecutions(ctx, &wf.ListWorkflowExecutionsRequest{Namespace: ns, Query: open, PageSize: 5})
	if err != nil || len(w.GetExecutions()) != 1 || w.Executions[0].GetExecution().GetRunId() != workflowRun {
		return nil, fmt.Errorf("open workflow control: %v %v", w, err)
	}
	wc, err := api.CountWorkflowExecutions(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: ns, Query: open})
	if err != nil || wc.GetCount() != 1 {
		return nil, fmt.Errorf("open workflow count: %v %v", wc, err)
	}
	return out, nil
}
