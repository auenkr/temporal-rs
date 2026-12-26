package scenarios

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// Use raw Frontend RPCs so the SDK does not default request IDs or retry errors.
func FrontendStart() Scenario {
	return Scenario{Name: "frontend_start", Once: true, Run: func(ctx context.Context, e *Env) error {
		conn, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		api := workflowservice.NewWorkflowServiceClient(conn)
		queue := &taskqueuepb.TaskQueue{Name: "unpolled-" + uuid.NewString()}
		kind := &commonpb.WorkflowType{Name: "frontend-start"}
		start := &workflowservice.StartWorkflowExecutionRequest{
			Namespace: e.Namespace, WorkflowId: uuid.NewString(), WorkflowType: kind, TaskQueue: queue, RequestId: uuid.NewString(),
		}
		callback := func(url string) *commonpb.Callback {
			return &commonpb.Callback{Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: url, Header: map[string]string{"X-Probe": "v"}}}}
		}
		check := func(err error, code codes.Code, text string) error {
			fmt.Printf("Frontend validation %v\n", err)
			if status.Code(err) != code || status.Convert(err).Message() != text {
				return fmt.Errorf("expected %s %q, got %v", code, text, err)
			}
			return nil
		}
		start.OnConflictOptions = &workflowpb.OnConflictOptions{AttachCompletionCallbacks: true}
		_, err = api.StartWorkflowExecution(ctx, start)
		if err := check(err, codes.InvalidArgument, "attaching request ID is required for attaching completion callbacks"); err != nil {
			return err
		}
		start.OnConflictOptions = nil
		large := callback("http://127.0.0.1:18988/header")
		large.GetNexus().Header["X-Probe"] = strings.Repeat("x", 8192)
		for _, tc := range []struct {
			cb   *commonpb.Callback
			code codes.Code
			text string
		}{
			{&commonpb.Callback{}, codes.Unimplemented, "unknown callback variant: <nil>"},
			{callback("temporal://internal"), codes.InvalidArgument, "missing internal callback token"},
			{callback(strings.Repeat("x", 1001)), codes.InvalidArgument, "invalid url: url length longer than max length allowed of 1000"},
			{large, codes.InvalidArgument, "invalid header: header size longer than max allowed size of 8192"},
			{callback("http:///no-host"), codes.InvalidArgument, "invalid url: missing host"},
			{callback("ftp://example.com"), codes.InvalidArgument, "invalid url: unknown scheme: ftp://example.com"},
		} {
			start.CompletionCallbacks = []*commonpb.Callback{tc.cb}
			_, err = api.StartWorkflowExecution(ctx, start)
			if err := check(err, tc.code, tc.text); err != nil {
				return err
			}
		}
		start.CompletionCallbacks = []*commonpb.Callback{callback("http://127.0.0.1:18988/first")}
		first, err := api.StartWorkflowExecution(ctx, start)
		if err != nil || !first.GetStarted() || first.GetRunId() == "" {
			return fmt.Errorf("first start %v %v", first, err)
		}
		replay, err := api.StartWorkflowExecution(ctx, start)
		if err != nil || replay.GetRunId() != first.RunId || !replay.GetStarted() {
			return fmt.Errorf("replay %v %v", replay, err)
		}
		start.RequestId = uuid.NewString()
		if _, err := api.StartWorkflowExecution(ctx, start); status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("competing start %v", err)
		}
		start.WorkflowIdConflictPolicy = enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
		start.OnConflictOptions = &workflowpb.OnConflictOptions{AttachRequestId: true, AttachCompletionCallbacks: true}
		start.CompletionCallbacks = []*commonpb.Callback{callback("http://127.0.0.1:18988/second")}
		for range 2 {
			attached, err := api.StartWorkflowExecution(ctx, start)
			if err != nil || attached.GetRunId() != first.RunId || attached.GetStarted() {
				return fmt.Errorf("attach %v %v", attached, err)
			}
		}
		desc, err := api.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{Namespace: e.Namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: first.RunId}})
		if err != nil || len(desc.GetCallbacks()) != 2 {
			return fmt.Errorf("expected two callbacks, got %v %v", desc.GetCallbacks(), err)
		}
		for _, cb := range desc.Callbacks {
			if cb.GetCallback().GetNexus().GetHeader()["x-probe"] != "v" {
				return fmt.Errorf("header normalization %v", cb)
			}
		}
		signal := &workflowservice.SignalWithStartWorkflowExecutionRequest{
			Namespace: e.Namespace, WorkflowId: uuid.NewString(), WorkflowType: kind, TaskQueue: queue, RequestId: uuid.NewString(),
		}
		_, err = api.SignalWithStartWorkflowExecution(ctx, signal)
		if err := check(err, codes.InvalidArgument, "signal not set"); err != nil {
			return err
		}
		signal.SignalName = "probe"
		signal.WorkflowIdConflictPolicy = enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL
		_, err = api.SignalWithStartWorkflowExecution(ctx, signal)
		if err := check(err, codes.InvalidArgument, "Invalid WorkflowIDConflictPolicy: WORKFLOW_ID_CONFLICT_POLICY_FAIL is not supported for this operation."); err != nil {
			return err
		}
		signal.WorkflowIdConflictPolicy = enumspb.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED
		var runID string
		for i, id := range []string{signal.RequestId, signal.RequestId, uuid.NewString(), "", ""} {
			signal.RequestId = id
			resp, err := api.SignalWithStartWorkflowExecution(ctx, signal)
			if err != nil || resp.GetRunId() == "" || (i > 0 && resp.GetRunId() != runID) || resp.GetStarted() != (i < 2) {
				return fmt.Errorf("signal %d: %v %v", i, resp, err)
			}
			runID = resp.RunId
			run := e.Client.GetWorkflow(ctx, signal.WorkflowId, runID)
			if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, max(1, i)); err != nil {
				return err
			}
		}
		return e.wantEvents(ctx, e.Client.GetWorkflow(ctx, signal.WorkflowId, runID), enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 1)
	}}
}
