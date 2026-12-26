package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	activitypb "go.temporal.io/api/activity/v1"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

var FrontendActivity = Scenario{Name: "frontend_activity", Once: true, Run: func(ctx context.Context, e *Env) error {
	conn, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	api := wf.NewWorkflowServiceClient(conn)
	ns, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: e.Namespace})
	if err != nil {
		return err
	}
	if err := activityValidation(ctx, api, e.Namespace); err != nil {
		return err
	}
	for _, outcome := range []string{"complete", "fail", "cancel"} {
		queue := "by-id-" + uuid.NewString()
		run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "by-id")
		if err != nil {
			return err
		}
		w := pausedWorkflow{resetWorkflow: resetWorkflow{env: e, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue}, runID: run.GetRunID()}
		if err := w.byIDOutcome(ctx, api, outcome); err != nil {
			return fmt.Errorf("%s: %w", outcome, err)
		}
	}
	return standaloneActivityChecks(ctx, api, e.Namespace)
}}

func activityValidation(ctx context.Context, api wf.WorkflowServiceClient, ns string) error {
	exec := &commonpb.WorkflowExecution{WorkflowId: "probe"}
	const selector = "Either Activity.Id or Activity.Type should be set on request."
	const id = "ActivityId is not set on request."
	_, pause := api.PauseActivity(ctx, &wf.PauseActivityRequest{Namespace: ns, Execution: exec})
	_, unpause := api.UnpauseActivity(ctx, &wf.UnpauseActivityRequest{Namespace: ns, Execution: exec})
	_, reset := api.ResetActivity(ctx, &wf.ResetActivityRequest{Namespace: ns, Execution: exec})
	_, update := api.UpdateActivityOptions(ctx, &wf.UpdateActivityOptionsRequest{Namespace: ns, Execution: exec})
	_, beat := api.RecordActivityTaskHeartbeatById(ctx, &wf.RecordActivityTaskHeartbeatByIdRequest{Namespace: ns, WorkflowId: exec.WorkflowId})
	_, complete := api.RespondActivityTaskCompletedById(ctx, &wf.RespondActivityTaskCompletedByIdRequest{Namespace: ns, WorkflowId: exec.WorkflowId})
	_, fail := api.RespondActivityTaskFailedById(ctx, &wf.RespondActivityTaskFailedByIdRequest{Namespace: ns, WorkflowId: exec.WorkflowId})
	_, cancel := api.RespondActivityTaskCanceledById(ctx, &wf.RespondActivityTaskCanceledByIdRequest{Namespace: ns, WorkflowId: exec.WorkflowId})
	for want, errors := range map[string][]error{selector: {pause, unpause, reset, update}, id: {beat, complete, fail, cancel}} {
		for _, err := range errors {
			if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != want {
				return fmt.Errorf("expected InvalidArgument %q, got %v", want, err)
			}
		}
	}
	return nil
}

func (w pausedWorkflow) byIDOutcome(ctx context.Context, api wf.WorkflowServiceClient, outcome string) error {
	ns := w.env.Namespace
	a := &commandpb.ScheduleActivityTaskCommandAttributes{
		ActivityId: "a", ActivityType: &commonpb.ActivityType{Name: "activity"}, TaskQueue: &taskqueuepb.TaskQueue{Name: w.queue},
		StartToCloseTimeout: durationpb.New(time.Minute), RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Hour), MaximumAttempts: 5},
	}
	if err := w.sendCommands(ctx, w.runID, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes:  &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a},
	}); err != nil {
		return err
	}
	if _, err := w.pollActivity(ctx); err != nil {
		return err
	}
	fail := func(terminal bool) error {
		_, err := api.RespondActivityTaskFailedById(ctx, &wf.RespondActivityTaskFailedByIdRequest{
			Namespace: ns, WorkflowId: w.id, RunId: w.runID, ActivityId: "a", Identity: "eval",
			Failure: &failurepb.Failure{Message: "by-id", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "probe", NonRetryable: terminal}}},
		})
		return err
	}
	if outcome == "complete" {
		if err := fail(false); err != nil {
			return err
		}
		if err := w.frontendActivityChanges(ctx, api); err != nil {
			return err
		}
		if _, err := w.pollActivity(ctx); err != nil {
			return err
		}
	}
	beat := func() (*wf.RecordActivityTaskHeartbeatByIdResponse, error) {
		return api.RecordActivityTaskHeartbeatById(ctx, &wf.RecordActivityTaskHeartbeatByIdRequest{Namespace: ns, WorkflowId: w.id, ActivityId: "a", Identity: "eval"})
	}
	if resp, err := beat(); err != nil || resp.GetCancelRequested() || resp.GetActivityPaused() {
		return fmt.Errorf("heartbeat %v %v", resp, err)
	}
	var finish func() error
	var event enumspb.EventType
	switch outcome {
	case "complete":
		event = enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED
		finish = func() error {
			_, err := api.RespondActivityTaskCompletedById(ctx, &wf.RespondActivityTaskCompletedByIdRequest{Namespace: ns, WorkflowId: w.id, ActivityId: "a", Identity: "eval"})
			return err
		}
	case "fail":
		event = enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED
		finish = func() error { return fail(true) }
	case "cancel":
		event = enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED
		finish = func() error {
			_, err := api.RespondActivityTaskCanceledById(ctx, &wf.RespondActivityTaskCanceledByIdRequest{Namespace: ns, WorkflowId: w.id, RunId: w.runID, ActivityId: "a", Identity: "eval"})
			return err
		}
		if err := finish(); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "unable to mark activity as canceled without activity being request canceled first" {
			return fmt.Errorf("premature cancellation %v", err)
		}
		if err := w.signal(ctx, w.runID, "cancel"); err != nil {
			return err
		}
		if err := w.sendCommands(ctx, w.runID, &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
			Attributes:  &commandpb.Command_RequestCancelActivityTaskCommandAttributes{RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{ScheduledEventId: 5}},
		}); err != nil {
			return err
		}
		if resp, err := beat(); err != nil || !resp.GetCancelRequested() {
			return fmt.Errorf("cancel heartbeat %v %v", resp, err)
		}
	}
	if err := finish(); err != nil {
		return err
	}
	duplicate := finish()
	_, late := beat()
	for _, err := range []error{duplicate, late} {
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("terminal replay %v", err)
		}
	}
	fmt.Printf("ACTIVITY %s duplicate=%v late=%v\n", outcome, duplicate, late)
	return w.env.wantEvents(ctx, w.env.Client.GetWorkflow(ctx, w.id, w.runID), event, 1)
}

func (w pausedWorkflow) frontendActivityChanges(ctx context.Context, api wf.WorkflowServiceClient) error {
	ns, exec := w.env.Namespace, w.execution(w.runID)
	pause := &wf.PauseActivityRequest{Namespace: ns, Execution: exec, Identity: "eval", Reason: "eval", RequestId: uuid.NewString(), Activity: &wf.PauseActivityRequest_Id{Id: "a"}}
	for range 2 {
		if _, err := api.PauseActivity(ctx, pause); err != nil {
			return err
		}
	}
	if err := w.wantActivity(ctx, 2, true, time.Minute, 5); err != nil {
		return err
	}
	changed, err := api.UpdateActivityOptions(ctx, &wf.UpdateActivityOptionsRequest{
		Namespace: ns, Execution: exec, Identity: "eval", Activity: &wf.UpdateActivityOptionsRequest_Type{Type: "activity"},
		ActivityOptions: &activitypb.ActivityOptions{StartToCloseTimeout: durationpb.New(30 * time.Second), RetryPolicy: &commonpb.RetryPolicy{MaximumAttempts: 7}},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"start_to_close_timeout", "retry_policy.maximum_attempts"}},
	})
	if err != nil {
		return err
	}
	if err := wantOptions(changed.GetActivityOptions(), 30*time.Second, 7); err != nil {
		return err
	}
	if _, err := api.ResetActivity(ctx, &wf.ResetActivityRequest{Namespace: ns, Execution: exec, Identity: "eval", KeepPaused: true, Activity: &wf.ResetActivityRequest_Id{Id: "a"}}); err != nil {
		return err
	}
	if err := w.wantActivity(ctx, 1, true, 30*time.Second, 7); err != nil {
		return err
	}
	_, err = api.UnpauseActivity(ctx, &wf.UnpauseActivityRequest{Namespace: ns, Execution: exec, Identity: "eval", Activity: &wf.UnpauseActivityRequest_Id{Id: "a"}})
	return err
}
