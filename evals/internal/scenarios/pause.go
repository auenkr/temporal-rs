package scenarios

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	activitypb "go.temporal.io/api/activity/v1"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// PauseHandoff pauses, resets and changes an activity, and pauses its workflow, while the shard
// moves between the History implementation under test and Go. Failed attempts wait for an hour, so
// an activity task arrives only because of these requests.
func PauseHandoff(original string) Scenario {
	return pauseScenario("pause_handoff", original)
}

func ActivityAdmin(original string) Scenario {
	return pauseScenario("history_activity_admin", original)
}

func pauseScenario(name, original string) Scenario {
	return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		queue := "pause-" + uuid.NewString()
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "pause")
		if err != nil {
			return err
		}
		w := pausedWorkflow{
			resetWorkflow: resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue},
			runID:         run.GetRunID(),
		}
		if name == "history_activity_admin" {
			return w.directActivityAdmin(ctx, original)
		}
		if err := w.activityRequests(ctx, original); err != nil {
			return fmt.Errorf("activity: %w", err)
		}
		if err := w.workflowRequests(ctx, original); err != nil {
			return fmt.Errorf("workflow: %w", err)
		}
		return nil
	}}
}

type pausedWorkflow struct {
	resetWorkflow
	runID string
}

func (w pausedWorkflow) swapHistory(ctx context.Context, impl string) error {
	if err := w.env.Cluster.SwapHistory(ctx, impl); err != nil {
		return err
	}
	// Frontend can still be reconnecting to the new History process after it
	// joins the ring. Probe the same run before issuing a single mutation.
	return eventually(ctx, 15*time.Second, func() error {
		_, err := w.env.Client.DescribeWorkflowExecution(ctx, w.id, w.runID)
		return err
	})
}

func (w pausedWorkflow) scheduleRetry(ctx context.Context) error {
	schedule := &commandpb.ScheduleActivityTaskCommandAttributes{
		ActivityId: "a", ActivityType: &commonpb.ActivityType{Name: "activity"},
		TaskQueue:           &taskqueuepb.TaskQueue{Name: w.queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		StartToCloseTimeout: durationpb.New(time.Minute),
		RetryPolicy:         &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Hour), MaximumAttempts: 5},
	}
	if err := w.sendCommands(ctx, w.runID, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes:  &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: schedule},
	}); err != nil {
		return err
	}
	return w.failActivity(ctx)
}

func requireActivityPauseConflict(requestID string, err error) error {
	actual := serviceerror.ToStatus(err)
	if actual.Code() != codes.FailedPrecondition || actual.Message() != "activity is already paused" {
		return fmt.Errorf("pause %s: expected already-paused conflict, got %s: %q", requestID, actual.Code(), actual.Message())
	}
	fmt.Printf("activity pause conflict request=%s code=%s message=%q\n", requestID, actual.Code(), actual.Message())
	return nil
}

func (w pausedWorkflow) activityRequests(ctx context.Context, original string) error {
	service := w.env.Client.WorkflowService()
	execution := w.execution(w.runID)
	if err := w.scheduleRetry(ctx); err != nil {
		return err
	}
	pause := func(request string) error {
		_, err := service.PauseActivity(ctx, &workflowservice.PauseActivityRequest{
			Namespace: w.env.Namespace, Execution: execution, Identity: "eval", Reason: "eval", RequestId: request,
			Activity: &workflowservice.PauseActivityRequest_Id{Id: "a"},
		})
		return err
	}
	if err := pause("pause-1"); err != nil {
		return err
	}

	// Go goes on with the paused activity.
	if err := w.swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := w.wantActivity(ctx, 2, true, time.Minute, 5); err != nil {
		return err
	}
	if err := pause("pause-1"); err != nil {
		return fmt.Errorf("repeated pause: %w", err)
	}
	if err := requireActivityPauseConflict("pause-2", pause("pause-2")); err != nil {
		return err
	}
	change := func(options *activitypb.ActivityOptions, paths ...string) (*activitypb.ActivityOptions, error) {
		response, err := service.UpdateActivityOptions(ctx, &workflowservice.UpdateActivityOptionsRequest{
			Namespace: w.env.Namespace, Execution: execution, Identity: "eval",
			Activity:        &workflowservice.UpdateActivityOptionsRequest_Type{Type: "activity"},
			ActivityOptions: options, UpdateMask: &fieldmaskpb.FieldMask{Paths: paths}, RestoreOriginal: options == nil,
		})
		return response.GetActivityOptions(), err
	}
	options, err := change(&activitypb.ActivityOptions{
		StartToCloseTimeout: durationpb.New(30 * time.Second), HeartbeatTimeout: durationpb.New(time.Hour),
		RetryPolicy: &commonpb.RetryPolicy{MaximumAttempts: 7},
	}, "start_to_close_timeout", "retry_policy.maximum_attempts")
	if err != nil {
		return err
	}
	if err := wantOptions(options, 30*time.Second, 7); err != nil {
		return err
	}

	if err := w.swapHistory(ctx, original); err != nil {
		return err
	}
	if err := w.wantActivity(ctx, 2, true, 30*time.Second, 7); err != nil {
		return err
	}
	reset := func(keepPaused, restore bool) error {
		_, err := service.ResetActivity(ctx, &workflowservice.ResetActivityRequest{
			Namespace: w.env.Namespace, Execution: execution, Identity: "eval", KeepPaused: keepPaused,
			RestoreOriginalOptions: restore, Activity: &workflowservice.ResetActivityRequest_Id{Id: "a"},
		})
		return err
	}
	if err := reset(true, false); err != nil {
		return err
	}
	if err := w.wantActivity(ctx, 1, true, 30*time.Second, 7); err != nil {
		return err
	}

	unpause := func() error {
		_, err := service.UnpauseActivity(ctx, &workflowservice.UnpauseActivityRequest{
			Namespace: w.env.Namespace, Execution: execution, Identity: "eval",
			Activity: &workflowservice.UnpauseActivityRequest_Id{Id: "a"},
		})
		return err
	}
	if err := w.swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := unpause(); err != nil {
		return err
	}
	if err := w.failActivity(ctx); err != nil {
		return err
	}

	// The same requests, with the implementations exchanged.
	if err := pause("pause-3"); err != nil {
		return err
	}
	if err := w.swapHistory(ctx, original); err != nil {
		return err
	}
	if err := w.wantActivity(ctx, 2, true, 30*time.Second, 7); err != nil {
		return err
	}
	if err := pause("pause-3"); err != nil {
		return fmt.Errorf("repeated pause: %w", err)
	}
	if err := requireActivityPauseConflict("pause-4", pause("pause-4")); err != nil {
		return err
	}
	if options, err = change(nil); err != nil {
		return err
	}
	if err := wantOptions(options, time.Minute, 5); err != nil {
		return err
	}
	if options, err = change(&activitypb.ActivityOptions{
		StartToCloseTimeout: durationpb.New(20 * time.Second), RetryPolicy: &commonpb.RetryPolicy{MaximumAttempts: 9},
	}, "startToCloseTimeout", "retryPolicy.maximumAttempts"); err != nil {
		return err
	}
	if err := wantOptions(options, 20*time.Second, 9); err != nil {
		return err
	}
	if err := w.swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := w.wantActivity(ctx, 2, true, 20*time.Second, 9); err != nil {
		return err
	}
	if err := reset(true, true); err != nil {
		return err
	}
	if err := w.swapHistory(ctx, original); err != nil {
		return err
	}
	if err := w.wantActivity(ctx, 1, true, time.Minute, 5); err != nil {
		return err
	}
	if err := unpause(); err != nil {
		return err
	}
	if err := w.failActivity(ctx); err != nil {
		return err
	}
	// It does not wait for the next attempt.
	return reset(false, false)
}

func (w pausedWorkflow) workflowRequests(ctx context.Context, original string) error {
	service := w.env.Client.WorkflowService()
	checkPause := func(paused bool) error {
		description, err := w.env.Client.DescribeWorkflowExecution(ctx, w.id, w.runID)
		if err != nil {
			return err
		}
		info := description.GetWorkflowExtendedInfo().GetPauseInfo()
		if (info != nil) != paused {
			return fmt.Errorf("describe returned pause info %v, want paused=%t", info, paused)
		}
		if paused && (info.GetIdentity() != "eval" || info.GetReason() != "eval" || info.GetPausedTime() == nil) {
			return fmt.Errorf("unexpected workflow pause details %v", info)
		}
		return nil
	}
	pause := func(request string) error {
		_, err := service.PauseWorkflowExecution(ctx, &workflowservice.PauseWorkflowExecutionRequest{
			Namespace: w.env.Namespace, WorkflowId: w.id, RunId: w.runID, Identity: "eval", Reason: "eval", RequestId: request,
		})
		return err
	}
	unpause := func() error {
		_, err := service.UnpauseWorkflowExecution(ctx, &workflowservice.UnpauseWorkflowExecutionRequest{
			Namespace: w.env.Namespace, WorkflowId: w.id, RunId: w.runID, Identity: "eval", Reason: "eval",
		})
		return err
	}
	// The activity is running when the workflow is paused, and may complete.
	task, err := w.pollActivity(ctx)
	if err != nil {
		return err
	}
	if err := pause("pause-1"); err != nil {
		return err
	}
	if _, err := service.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: w.env.Namespace, Identity: "eval", TaskToken: task.GetTaskToken(),
	}); err != nil {
		return err
	}
	if err := w.swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := pause("pause-1"); err != nil {
		return fmt.Errorf("repeated pause: %w", err)
	}
	if err := pause("pause-2"); err == nil {
		return fmt.Errorf("another pause of a paused workflow succeeded")
	}
	if err := checkPause(true); err != nil {
		return err
	}
	if err := w.signal(ctx, w.runID, "a"); err != nil {
		return err
	}
	if err := unpause(); err != nil {
		return err
	}

	// Go pauses it before a worker starts the workflow task.
	if err := pause("pause-3"); err != nil {
		return err
	}
	if err := w.swapHistory(ctx, original); err != nil {
		return err
	}
	if err := pause("pause-3"); err != nil {
		return fmt.Errorf("repeated pause: %w", err)
	}
	if err := checkPause(true); err != nil {
		return err
	}
	if err := w.signal(ctx, w.runID, "b"); err != nil {
		return err
	}
	if err := unpause(); err != nil {
		return err
	}
	if err := unpause(); err == nil {
		return fmt.Errorf("a workflow that is not paused was unpaused")
	}
	if err := checkPause(false); err != nil {
		return err
	}
	if err := pause("pause-4"); err != nil {
		return err
	}
	if err := w.swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := unpause(); err != nil {
		return err
	}
	if err := w.swapHistory(ctx, original); err != nil {
		return err
	}
	if err := w.completeTask(ctx, w.runID, true); err != nil {
		return err
	}

	events, err := w.history(ctx, w.runID)
	if err != nil {
		return err
	}
	var types []enumspb.EventType
	for _, event := range events {
		types = append(types, event.GetEventType())
		if failed := event.GetWorkflowTaskFailedEventAttributes(); failed != nil {
			want := enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_PAUSE_REQUESTED_BEFORE_TASK_STARTED
			if err := equal("cause of the failed workflow task", failed.GetCause(), want); err != nil {
				return err
			}
		}
	}
	want := []enumspb.EventType{
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
	}
	if !slices.Equal(types, want) {
		return fmt.Errorf("history is %v, want %v", types, want)
	}
	return nil
}

func (w pausedWorkflow) pollActivity(ctx context.Context) (*workflowservice.PollActivityTaskQueueResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for {
		task, err := w.env.Client.WorkflowService().PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
			Namespace: w.env.Namespace, Identity: "eval",
			TaskQueue: &taskqueuepb.TaskQueue{Name: w.queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		})
		if err != nil {
			return nil, fmt.Errorf("poll for the activity: %w", err)
		}
		if len(task.GetTaskToken()) != 0 {
			return task, equal("attempt of the activity task", task.GetAttempt(), 1)
		}
	}
}

// failActivity expects the first attempt, and leaves the activity waiting for the second one.
func (w pausedWorkflow) failActivity(ctx context.Context) error {
	task, err := w.pollActivity(ctx)
	if err != nil {
		return err
	}
	// Matching reads the original scheduled event. Describe reports the updated options.
	if err := equal("timeout of the activity task", task.GetStartToCloseTimeout().AsDuration(), time.Minute); err != nil {
		return err
	}
	_, err = w.env.Client.WorkflowService().RespondActivityTaskFailed(ctx, &workflowservice.RespondActivityTaskFailedRequest{
		Namespace: w.env.Namespace, Identity: "eval", TaskToken: task.GetTaskToken(),
		Failure: &failurepb.Failure{Message: "eval", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "eval"},
		}},
	})
	return err
}

// wantActivity asks the current History host for the only pending activity.
func (w pausedWorkflow) wantActivity(ctx context.Context, attempt int32, paused bool, startToClose time.Duration, maximumAttempts int32) error {
	description, err := w.env.Client.DescribeWorkflowExecution(ctx, w.id, w.runID)
	if err != nil {
		return err
	}
	pending := description.GetPendingActivities()
	if len(pending) != 1 {
		return fmt.Errorf("describe returned %d pending activities, want 1", len(pending))
	}
	p := pending[0]
	if p.GetAttempt() != attempt || p.GetPaused() != paused || (p.GetPauseInfo() != nil) != paused {
		return fmt.Errorf("unexpected pending activity %v, want attempt %d, paused %t", p, attempt, paused)
	}
	if manual := p.GetPauseInfo().GetManual(); paused && (manual.GetIdentity() != "eval" || manual.GetReason() != "eval" || p.GetPauseInfo().GetPauseTime() == nil) {
		return fmt.Errorf("unexpected activity pause details %v", p.GetPauseInfo())
	}
	if err := wantOptions(p.GetActivityOptions(), startToClose, maximumAttempts); err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	response, err := historyservice.NewHistoryServiceClient(conn).DescribeMutableState(ctx, &historyservice.DescribeMutableStateRequest{
		NamespaceId: w.namespaceID, Execution: w.execution(w.runID),
	})
	if err != nil {
		return fmt.Errorf("describe: %w", err)
	}
	activities := response.GetDatabaseMutableState().GetActivityInfos()
	if len(activities) != 1 {
		return fmt.Errorf("%d pending activities, want 1", len(activities))
	}
	var activity *persistencepb.ActivityInfo
	for _, activity = range activities {
	}
	if activity.GetActivityId() != "a" || activity.GetAttempt() != attempt || activity.GetPaused() != paused ||
		(activity.GetPauseInfo() != nil) != paused || activity.GetRetryInitialInterval().AsDuration() != time.Hour ||
		activity.GetHeartbeatTimeout().AsDuration() != 0 ||
		activity.GetStartToCloseTimeout().AsDuration() != startToClose || activity.GetRetryMaximumAttempts() != maximumAttempts {
		return fmt.Errorf("activity is %v, want attempt %d of %d, paused %t, timeout %v", activity, attempt, maximumAttempts, paused, startToClose)
	}
	if manual := activity.GetPauseInfo().GetManual(); paused && (manual.GetIdentity() != "eval" || manual.GetReason() != "eval") {
		return fmt.Errorf("activity has pause info %v", activity.GetPauseInfo())
	}
	return nil
}

func wantOptions(options *activitypb.ActivityOptions, startToClose time.Duration, maximumAttempts int32) error {
	if options.GetStartToCloseTimeout().AsDuration() != startToClose || options.GetHeartbeatTimeout().AsDuration() != 0 ||
		options.GetRetryPolicy().GetMaximumAttempts() != maximumAttempts || options.GetRetryPolicy().GetInitialInterval().AsDuration() != time.Hour {
		return fmt.Errorf("unexpected activity options %v", options)
	}
	return nil
}
