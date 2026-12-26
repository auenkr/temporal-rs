package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	filterpb "go.temporal.io/api/filter/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var FrontendHistory = Scenario{Name: "frontend_history", Once: true, Run: func(ctx context.Context, e *Env) error {
	conn, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	api := wf.NewWorkflowServiceClient(conn)
	ns := e.Namespace
	bad := &filterpb.StartTimeFilter{EarliestTime: timestamppb.New(time.Unix(2, 0)), LatestTime: timestamppb.New(time.Unix(1, 0))}
	_, reverse := api.GetWorkflowExecutionHistoryReverse(ctx, &wf.GetWorkflowExecutionHistoryReverseRequest{Namespace: ns})
	_, open := api.ListOpenWorkflowExecutions(ctx, &wf.ListOpenWorkflowExecutionsRequest{Namespace: ns, StartTimeFilter: bad})
	_, closed := api.ListClosedWorkflowExecutions(ctx, &wf.ListClosedWorkflowExecutionsRequest{Namespace: ns, StartTimeFilter: bad})
	_, scan := api.ScanWorkflowExecutions(ctx, &wf.ScanWorkflowExecutionsRequest{Namespace: ns, Query: "UnknownProbeField = 'bad'"})
	_, failed := api.RespondWorkflowTaskFailed(ctx, &wf.RespondWorkflowTaskFailedRequest{Namespace: ns, TaskToken: []byte{0xff}})
	for i, err := range []error{reverse, open, closed, scan, failed} {
		name := []string{"reverse", "open", "closed", "scan", "failed"}[i]
		fmt.Printf("HISTORY %s %v\n", name, err)
		if status.Code(err) != codes.InvalidArgument {
			return fmt.Errorf("%s validation: %v", name, err)
		}
	}
	w := resetWorkflow{env: e, id: uuid.NewString(), queue: "history-" + uuid.NewString()}
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: w.id, TaskQueue: w.queue}, "history-probe")
	if err != nil {
		return err
	}
	id := run.GetRunID()
	if err := w.frontendVisible(ctx, api, id, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING); err != nil {
		return err
	}
	task, err := w.poll(ctx, id)
	if err != nil {
		return err
	}
	cause := enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE
	if _, err := api.RespondWorkflowTaskFailed(ctx, &wf.RespondWorkflowTaskFailedRequest{Namespace: ns, TaskToken: task.TaskToken, Cause: cause, Identity: "probe"}); err != nil {
		return err
	}
	if err := w.completeTask(ctx, id, true); err != nil {
		return err
	}
	if err := w.frontendVisible(ctx, api, id, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED); err != nil {
		return err
	}
	forward, err := api.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: w.execution(id)})
	if err != nil || len(forward.GetNextPageToken()) != 0 {
		return fmt.Errorf("expected a single forward page: %v", err)
	}
	events := forward.GetHistory().GetEvents()
	remaining, failures := len(events), 0
	req := &wf.GetWorkflowExecutionHistoryReverseRequest{Namespace: ns, Execution: w.execution(id), MaximumPageSize: 1}
	for page := 1; page <= len(events)+1; page++ {
		resp, err := api.GetWorkflowExecutionHistoryReverse(ctx, req)
		if err != nil {
			return err
		}
		for _, event := range resp.GetHistory().GetEvents() {
			remaining--
			if remaining < 0 || !proto.Equal(event, events[remaining]) {
				return fmt.Errorf("reverse page %d unexpected event %v", page, event)
			}
			if a := event.GetWorkflowTaskFailedEventAttributes(); a != nil {
				if a.GetCause() != cause || a.GetIdentity() != "probe" {
					return fmt.Errorf("unexpected task failure %v", a)
				}
				failures++
			}
			fmt.Printf("HISTORY page=%d id=%d type=%v\n", page, event.GetEventId(), event.GetEventType())
		}
		req.NextPageToken = resp.GetNextPageToken()
		if len(req.NextPageToken) == 0 {
			if page < 2 || remaining != 0 || failures != 1 {
				return fmt.Errorf("pages=%d missing=%d failures=%d", page, remaining, failures)
			}
			return nil
		}
	}
	return fmt.Errorf("reverse history did not terminate")
}}

func (w resetWorkflow) frontendVisible(ctx context.Context, api wf.WorkflowServiceClient, run string, want enumspb.WorkflowExecutionStatus) error {
	ns := w.env.Namespace
	filter := &filterpb.WorkflowExecutionFilter{WorkflowId: w.id}
	err := eventually(ctx, 15*time.Second, func() error {
		// Budget three reads per observation under Go's 10 visibility requests/s.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(600 * time.Millisecond):
		}
		open, err := api.ListOpenWorkflowExecutions(ctx, &wf.ListOpenWorkflowExecutionsRequest{Namespace: ns, Filters: &wf.ListOpenWorkflowExecutionsRequest_ExecutionFilter{ExecutionFilter: filter}})
		if err != nil {
			return err
		}
		closed, err := api.ListClosedWorkflowExecutions(ctx, &wf.ListClosedWorkflowExecutionsRequest{Namespace: ns, Filters: &wf.ListClosedWorkflowExecutionsRequest_ExecutionFilter{ExecutionFilter: filter}})
		if err != nil {
			return err
		}
		scan, err := api.ScanWorkflowExecutions(ctx, &wf.ScanWorkflowExecutionsRequest{Namespace: ns, Query: fmt.Sprintf("WorkflowId = '%s'", w.id)})
		if err != nil {
			return err
		}
		listed, other := open.Executions, closed.Executions
		if want == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
			listed, other = other, listed
		}
		if len(other) != 0 || len(listed) != 1 || len(scan.Executions) != 1 || !proto.Equal(listed[0].Execution, w.execution(run)) || !proto.Equal(scan.Executions[0].Execution, w.execution(run)) || listed[0].Status != want || scan.Executions[0].Status != want {
			return fmt.Errorf("want %v, open=%v closed=%v scan=%v", want, open, closed, scan)
		}
		return nil
	})
	if err == nil {
		fmt.Printf("HISTORY visibility=%v\n", want)
	}
	return err
}
