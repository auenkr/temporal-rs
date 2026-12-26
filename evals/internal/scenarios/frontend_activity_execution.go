package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	activitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func standaloneActivityChecks(ctx context.Context, api wf.WorkflowServiceClient, ns string) error {
	for _, want := range []enumspb.ActivityExecutionStatus{
		enumspb.ACTIVITY_EXECUTION_STATUS_FAILED,
		enumspb.ACTIVITY_EXECUTION_STATUS_CANCELED,
		enumspb.ACTIVITY_EXECUTION_STATUS_TERMINATED,
	} {
		if err := standaloneActivityOutcome(ctx, api, ns, want); err != nil {
			return fmt.Errorf("standalone %v: %w", want, err)
		}
	}
	return nil
}

func standaloneActivityOutcome(ctx context.Context, api wf.WorkflowServiceClient, ns string, want enumspb.ActivityExecutionStatus) error {
	id := uuid.NewString()
	queue := &taskqueuepb.TaskQueue{Name: "standalone-" + id}
	start := &wf.StartActivityExecutionRequest{
		Namespace: ns, ActivityId: id, TaskQueue: queue, Identity: "eval", RequestId: uuid.NewString(),
		ActivityType: &commonpb.ActivityType{Name: "probe"}, StartToCloseTimeout: durationpb.New(time.Minute),
		RetryPolicy: &commonpb.RetryPolicy{MaximumAttempts: 1},
	}
	if want == enumspb.ACTIVITY_EXECUTION_STATUS_TERMINATED {
		start.StartDelay = durationpb.New(time.Hour)
	}
	resp, err := api.StartActivityExecution(ctx, start)
	if err != nil || resp.GetRunId() == "" || !resp.GetStarted() {
		return fmt.Errorf("start %v %v", resp, err)
	}
	run := resp.GetRunId()
	if replay, err := api.StartActivityExecution(ctx, start); err != nil || replay.GetRunId() != run {
		return fmt.Errorf("start replay %v %v", replay, err)
	}
	describe := &wf.DescribeActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run, IncludeOutcome: true}
	if want == enumspb.ACTIVITY_EXECUTION_STATUS_TERMINATED {
		if _, err := api.PauseActivityExecution(ctx, &wf.PauseActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run, Identity: "eval", Reason: "probe", RequestId: uuid.NewString()}); err != nil {
			return err
		}
		update, err := api.UpdateActivityExecutionOptions(ctx, &wf.UpdateActivityExecutionOptionsRequest{
			Namespace: ns, ActivityId: id, RunId: run, Identity: "eval",
			ActivityOptions: &activitypb.ActivityOptions{HeartbeatTimeout: durationpb.New(20 * time.Second)},
			UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"heartbeat_timeout"}},
		})
		if err != nil || update.GetActivityOptions().GetHeartbeatTimeout().AsDuration() != 20*time.Second {
			return fmt.Errorf("update %v %v", update, err)
		}
		if _, err := api.ResetActivityExecution(ctx, &wf.ResetActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run, Identity: "eval", KeepPaused: true}); err != nil {
			return err
		}
		if saved, err := api.DescribeActivityExecution(ctx, describe); err != nil || saved.GetInfo().GetStatus() != enumspb.ACTIVITY_EXECUTION_STATUS_PAUSED {
			return fmt.Errorf("paused reset %v %v", saved, err)
		}
		if err := standaloneVisibility(ctx, api, ns, id); err != nil {
			return err
		}
		if _, err := api.UnpauseActivityExecution(ctx, &wf.UnpauseActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run, Identity: "eval"}); err != nil {
			return err
		}
		_, err = api.TerminateActivityExecution(ctx, &wf.TerminateActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run, Identity: "eval", Reason: "probe", RequestId: uuid.NewString()})
	} else {
		pollCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		task, pollErr := api.PollActivityTaskQueue(pollCtx, &wf.PollActivityTaskQueueRequest{Namespace: ns, Identity: "eval", TaskQueue: queue})
		cancel()
		if pollErr != nil || task.GetActivityId() != id || task.GetActivityRunId() != run || len(task.GetTaskToken()) == 0 {
			return fmt.Errorf("poll task %v %v", task, pollErr)
		}
		token := task.GetTaskToken()
		if want == enumspb.ACTIVITY_EXECUTION_STATUS_CANCELED {
			if _, err := api.RequestCancelActivityExecution(ctx, &wf.RequestCancelActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run, Identity: "eval", Reason: "probe", RequestId: uuid.NewString()}); err != nil {
				return err
			}
			if beat, err := api.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: ns, TaskToken: token}); err != nil || !beat.GetCancelRequested() {
				return fmt.Errorf("cancel heartbeat %v %v", beat, err)
			}
			_, err = api.RespondActivityTaskCanceled(ctx, &wf.RespondActivityTaskCanceledRequest{Namespace: ns, TaskToken: token, Identity: "eval"})
		} else {
			_, err = api.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{
				Namespace: ns, TaskToken: token, Identity: "eval",
				Failure: &failurepb.Failure{Message: "probe", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "probe", NonRetryable: true}}},
			})
		}
	}
	if err != nil {
		return err
	}
	closed, err := api.PollActivityExecution(ctx, &wf.PollActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run})
	if err != nil || closed.GetRunId() != run || closed.GetOutcome().GetFailure() == nil {
		return fmt.Errorf("poll outcome %v %v", closed, err)
	}
	saved, err := api.DescribeActivityExecution(ctx, describe)
	if err != nil || saved.GetInfo().GetStatus() != want || saved.GetOutcome().GetFailure() == nil {
		return fmt.Errorf("terminal state %v %v", saved, err)
	}
	fmt.Printf("ACTIVITY standalone status=%v retry=%v\n", want, saved.GetOutcome().GetRetryState())
	_, err = api.DeleteActivityExecution(ctx, &wf.DeleteActivityExecutionRequest{Namespace: ns, ActivityId: id, RunId: run})
	return err
}

func standaloneVisibility(ctx context.Context, api wf.WorkflowServiceClient, ns, id string) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	query := fmt.Sprintf("ActivityId = '%s' AND ExecutionStatus = 'Paused'", id)
	for {
		list, err := api.ListActivityExecutions(ctx, &wf.ListActivityExecutionsRequest{Namespace: ns, Query: query, PageSize: 10})
		if err != nil {
			return err
		}
		if len(list.GetExecutions()) == 1 && list.GetExecutions()[0].GetActivityId() == id {
			count, err := api.CountActivityExecutions(ctx, &wf.CountActivityExecutionsRequest{Namespace: ns, Query: query})
			if err != nil || count.GetCount() != 1 {
				return fmt.Errorf("count %v %v", count, err)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("paused list %v: %w", list, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}
