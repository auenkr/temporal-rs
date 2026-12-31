package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
)

type terminalProjection struct {
	activity *wf.ListActivityExecutionsResponse
	nexus    *wf.ListNexusOperationExecutionsResponse
}

func (p *terminalProjection) compare(other *terminalProjection) error {
	if !proto.Equal(p.activity, other.activity) || !proto.Equal(p.nexus, other.nexus) {
		return fmt.Errorf("terminal list mismatch: first %v %v, second %v %v", p.activity, p.nexus, other.activity, other.nexus)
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

const visibilityOperationToken = "async-token"

// Only target-0 uses this queue. Complete real worker tasks using Matching's
// tokens so both History implementations must publish the final state.
func (s *standaloneTargets) completePair(ctx context.Context, api wf.WorkflowServiceClient, ns string, writer string, handoff func() (wf.WorkflowServiceClient, error)) error {
	const worker = "visibility-completion"
	queue := &taskqueuepb.TaskQueue{Name: s.completionQueue}
	result := &commonpb.Payload{Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte(`"done"`)}
	a, err := api.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{
		Namespace: ns, TaskQueue: queue, Identity: worker,
	})
	if err != nil || a.GetActivityId() != "target-0" || len(a.GetTaskToken()) == 0 {
		return fmt.Errorf("poll standalone activity: id=%q err=%v", a.GetActivityId(), err)
	}
	completeActivity := func() error {
		if _, err := api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{
			Namespace: ns, Identity: worker, TaskToken: a.TaskToken,
			Result: &commonpb.Payloads{Payloads: []*commonpb.Payload{result}},
		}); err != nil {
			return fmt.Errorf("complete standalone activity: %w", err)
		}
		return nil
	}
	beforeStart := s.earlyCallback || s.concurrentStart
	if beforeStart && writer == "rust" {
		api, err = handoff()
		if err != nil {
			return err
		}
	}
	if writer == "" || beforeStart {
		if err := completeActivity(); err != nil {
			return err
		}
	}
	n, err := api.PollNexusTaskQueue(ctx, &wf.PollNexusTaskQueueRequest{
		Namespace: ns, TaskQueue: queue, Identity: worker,
	})
	start := n.GetRequest().GetStartOperation()
	if err != nil || start.GetService() != "Eval" || start.GetOperation() != "Standalone" || len(n.GetTaskToken()) == 0 {
		return fmt.Errorf("poll standalone Nexus: service=%q operation=%q err=%v", start.GetService(), start.GetOperation(), err)
	}
	success := &nexuspb.StartOperationResponse{Variant: &nexuspb.StartOperationResponse_SyncSuccess{
		SyncSuccess: &nexuspb.StartOperationResponse_Sync{Payload: result},
	}}
	if writer != "" {
		success.Variant = &nexuspb.StartOperationResponse_AsyncSuccess{
			AsyncSuccess: &nexuspb.StartOperationResponse_Async{OperationToken: visibilityOperationToken},
		}
		for key, value := range start.GetCallbackHeader() {
			if strings.EqualFold(key, "Temporal-Callback-Token") {
				s.callbackToken = value
			}
		}
		if s.callbackToken == "" {
			return fmt.Errorf("missing standalone callback token")
		}
	}
	// Hold the worker response until the HTTP callback has returned. No
	// asynchronous start acknowledgment can have reached History yet.
	if s.earlyCallback {
		if err := s.deliverCallback(ctx, ns, false); err != nil {
			return err
		}
		fmt.Println("Early Nexus callback accepted before worker start acknowledgment")
	}
	ack := &wf.RespondNexusTaskCompletedRequest{
		Namespace: ns, Identity: worker, TaskToken: n.TaskToken, PollerGroupId: n.PollerGroupId,
		Response: &nexuspb.Response{Variant: &nexuspb.Response_StartOperation{StartOperation: success}},
	}
	if s.concurrentStart {
		if err := s.raceWorkerAck(ctx, api, ns, "start", ack); err != nil {
			return err
		}
	} else if _, err := api.RespondNexusTaskCompleted(ctx, ack); err != nil {
		return fmt.Errorf("complete standalone Nexus: %w", err)
	}
	if writer == "" {
		return nil
	}
	if beforeStart {
		if !s.failedNexus {
			fmt.Printf("Activity and async Nexus completed through %s frontend\n", writer)
		}
		return nil
	}
	started, err := api.PollNexusOperationExecution(ctx, &wf.PollNexusOperationExecutionRequest{
		Namespace: ns, OperationId: "target-0", RunId: s.nexus[0], WaitStage: enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED,
	})
	if err != nil || started.GetRunId() != s.nexus[0] || started.GetWaitStage() != enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED || started.GetOperationToken() != visibilityOperationToken {
		return fmt.Errorf("async start not persisted: %v %v", started, err)
	}
	if writer == "rust" || s.membershipProbe {
		api, err = handoff()
		if err != nil {
			return err
		}
	}
	if err := completeActivity(); err != nil {
		return err
	}
	fmt.Printf("Activity result accepted by %s frontend\n", writer)
	if s.raceCallbacks {
		return s.raceNexusCallbacks(ctx, ns)
	}
	if s.cancelAckRace {
		if err := s.raceCancelAck(ctx, api, ns, queue, worker); err != nil {
			return err
		}
	} else if err := s.deliverCallback(ctx, ns, false); err != nil {
		return err
	}
	if !s.failedNexus {
		fmt.Printf("Activity and async Nexus completed through %s frontend\n", writer)
	}
	return nil
}

const visibilityCancelReason = "visibility cancellation race"

// Acknowledging a cancellation request does not decide the operation result.
// Require a real cancel task before releasing its response alongside completion.
func (s *standaloneTargets) raceCancelAck(ctx context.Context, api wf.WorkflowServiceClient, ns string, queue *taskqueuepb.TaskQueue, worker string) error {
	request := &wf.RequestCancelNexusOperationExecutionRequest{
		Namespace: ns, OperationId: "target-0", RunId: s.nexus[0],
		RequestId: "cancel-" + s.nexus[0], Reason: visibilityCancelReason,
	}
	if s.membershipProbe {
		fmt.Printf("membership %d cancel-request run=%s\n", time.Now().UnixNano(), s.nexus[0])
	}
	if _, err := api.RequestCancelNexusOperationExecution(ctx, request); err != nil {
		return fmt.Errorf("request cancellation: %w", err)
	}
	task, err := api.PollNexusTaskQueue(ctx, &wf.PollNexusTaskQueueRequest{
		Namespace: ns, Identity: worker, TaskQueue: queue,
	})
	cancel := task.GetRequest().GetCancelOperation()
	if err != nil || len(task.GetTaskToken()) == 0 || cancel.GetOperationToken() != visibilityOperationToken ||
		cancel.GetService() != "Eval" || cancel.GetOperation() != "Standalone" {
		return fmt.Errorf("expected dispatched cancellation for target-0: %v %v", cancel, err)
	}
	ack := &wf.RespondNexusTaskCompletedRequest{
		Namespace: ns, Identity: worker, TaskToken: task.TaskToken, PollerGroupId: task.PollerGroupId,
		Response: &nexuspb.Response{Variant: &nexuspb.Response_CancelOperation{CancelOperation: &nexuspb.CancelOperationResponse{}}},
	}
	if s.cancelOrder != "" {
		if err := s.orderedCancel(ctx, api, ns, ack); err != nil {
			return err
		}
	} else if err := s.raceWorkerAck(ctx, api, ns, "cancel", ack); err != nil {
		return err
	}
	if _, err := api.RequestCancelNexusOperationExecution(ctx, request); err != nil {
		return fmt.Errorf("same-ID cancellation replay after callback: %w", err)
	}
	return nil
}

// Hold both requests after connection acquisition and before writing either
// request. This synchronizes the clients without prescribing a History winner.
func (s *standaloneTargets) raceNexusCallbacks(ctx context.Context, ns string) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	ready := make(chan struct{}, 2)
	send := make(chan struct{})
	type result struct {
		failed bool
		code   int
		err    error
	}
	results := make(chan result, 2)
	for _, failed := range []bool{s.failedNexus, !s.failedNexus} {
		attempt := *s
		attempt.failedNexus = failed
		go func() {
			trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) {
				select {
				case ready <- struct{}{}:
				case <-ctx.Done():
					return
				}
				select {
				case <-send:
				case <-ctx.Done():
				}
			}}
			code, _, err := attempt.postCallback(httptrace.WithClientTrace(ctx, trace), ns)
			results <- result{attempt.failedNexus, code, err}
		}()
	}
	for i := 0; i < 2; i++ {
		select {
		case <-ready:
		case r := <-results:
			return fmt.Errorf("callback ended before race: HTTP %d, %v", r.code, r.err)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	close(send)
	a, b := <-results, <-results
	if a.err != nil || b.err != nil {
		return fmt.Errorf("callback race transport errors: %v, %v", a.err, b.err)
	}
	if b.code == http.StatusOK {
		a, b = b, a
	}
	if a.code != http.StatusOK || b.code != http.StatusBadRequest || a.failed == b.failed {
		return fmt.Errorf("expected one accepted callback and one rejected conflict: %+v %+v", a, b)
	}
	s.failedNexus = a.failed
	fmt.Printf("Nexus race run=%s failedWinner=%t accepted=%d rejected=%d\n", s.nexus[0], a.failed, a.code, b.code)
	return nil
}

func (s *standaloneTargets) postCallback(ctx context.Context, ns string) (int, []byte, error) {
	state, body := "succeeded", `"done"`
	if s.failedNexus {
		state, body = "failed", `{"message":"visibility failure","metadata":{"type":"temporal.api.failure.v1.Failure"},"details":{}}`
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1:7243/namespaces/"+ns+"/nexus/callback", strings.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Nexus-Operation-State", state)
	req.Header.Set("Nexus-Operation-Token", visibilityOperationToken)
	req.Header.Set("Temporal-Callback-Token", s.callbackToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("async Nexus callback: %w", err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return resp.StatusCode, data, err
}

func (s *standaloneTargets) deliverCallback(ctx context.Context, ns string, duplicate bool) error {
	state := "succeeded"
	if s.failedNexus {
		state = "failed"
	}
	code, data, err := s.postCallback(ctx, ns)
	want := http.StatusOK
	if duplicate {
		want = http.StatusBadRequest
	}
	if err != nil || code != want {
		return fmt.Errorf("async %s duplicate=%t: HTTP %d %q, %v", state, duplicate, code, data, err)
	}
	fmt.Printf("Nexus %s duplicate=%t HTTP %d\n", state, duplicate, code)
	return nil
}

func (s *standaloneTargets) closedPair(ctx context.Context, api wf.WorkflowServiceClient, ns, workflowRun string, completed bool) (*terminalProjection, error) {
	// Both divisions contain a closed target-0 and two open controls.
	// An unscoped query would see both terminal runs, or the ordinary workflow.
	status := "Terminated"
	activityStatus := enumspb.ACTIVITY_EXECUTION_STATUS_TERMINATED
	nexusStatus := enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TERMINATED
	if completed {
		status = "Completed"
		activityStatus = enumspb.ACTIVITY_EXECUTION_STATUS_COMPLETED
		nexusStatus = enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED
	}
	nexusFilter := status
	if s.failedNexus {
		nexusFilter = "Failed"
		nexusStatus = enumspb.NEXUS_OPERATION_EXECUTION_STATUS_FAILED
	}
	out := &terminalProjection{}
	for _, tc := range []struct {
		filter string
		byID   bool
		want   int
	}{
		{"CloseTime is not null", false, 1},
		{"CloseTime is not null", true, 1},
		{"CloseTime is null", true, 0},
		{"CloseTime is null", false, 2},
	} {
		aq, nq := tc.filter, tc.filter
		if tc.byID {
			if tc.want == 1 {
				aq += fmt.Sprintf(" and ExecutionStatus = '%s'", status)
				nq += fmt.Sprintf(" and ExecutionStatus = '%s'", nexusFilter)
			}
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
			if ar.ActivityId != "target-0" || ar.RunId != s.activity[0] || ar.Status != activityStatus ||
				ar.CloseTime == nil || ar.ScheduleTime == nil || ar.CloseTime.AsTime().Before(ar.ScheduleTime.AsTime()) ||
				ar.ExecutionDuration == nil || ar.ExecutionDuration.AsDuration() != ar.CloseTime.AsTime().Sub(ar.ScheduleTime.AsTime()) {
				return nil, fmt.Errorf("wrong terminal activity: %v", ar)
			}
			if nr.OperationId != "target-0" || nr.RunId != s.nexus[0] || nr.Status != nexusStatus ||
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
	if s.raceCallbacks || s.earlyCallback || s.concurrentStart || s.cancelAckRace {
		loser := "Failed"
		if s.failedNexus {
			loser = "Completed"
		}
		query := fmt.Sprintf("TemporalOperationId = 'target-0' and ExecutionStatus = '%s'", loser)
		if s.cancelAckRace {
			query = fmt.Sprintf("TemporalOperationId = 'target-0' and ExecutionStatus IN ('%s', 'Canceled')", loser)
		}
		list, err := api.ListNexusOperationExecutions(ctx, &wf.ListNexusOperationExecutionsRequest{Namespace: ns, Query: query, PageSize: 5})
		if err != nil || len(list.GetOperations()) != 0 {
			return nil, fmt.Errorf("losing status %s list: %v %v", loser, list, err)
		}
		count, err := api.CountNexusOperationExecutions(ctx, &wf.CountNexusOperationExecutionsRequest{Namespace: ns, Query: query})
		if err != nil || count.GetCount() != 0 {
			return nil, fmt.Errorf("losing status %s count: %v %v", loser, count, err)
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
