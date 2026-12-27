package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/failure"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var HistoryActivityExpiration = Scenario{Name: "history_activity_expiration", Once: true, Run: runActivityExpiration}

type expirationProbe struct {
	pausedWorkflow
	label     string
	budget    time.Duration
	delay     time.Duration
	maximum   int32
	heartbeat bool
	unpolled  bool
	input     *failurepb.Failure
	first     time.Time
	retry     time.Time
}

func runActivityExpiration(ctx context.Context, env *Env) error {
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	probes := []expirationProbe{
		{label: "heartbeat-cap", maximum: 1, heartbeat: true, budget: time.Minute},
		{label: "heartbeat-no-room", maximum: 3, heartbeat: true, budget: time.Minute},
		{label: "worker-cap", maximum: 1, budget: time.Minute},
		{label: "worker-no-room", maximum: 3, budget: time.Minute},
		{label: "unpolled-original", maximum: 2, unpolled: true, budget: 20 * time.Second},
		{label: "unpolled-takeover", maximum: 2, unpolled: true, budget: 65 * time.Second},
	}
	for index := range probes {
		probe := &probes[index]
		probe.resetWorkflow = resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "expiration-" + uuid.NewString()}
		if err := probe.startExpiration(ctx); err != nil {
			return fmt.Errorf("%s start: %w", probe.label, err)
		}
		if probe.unpolled {
			if err := probe.checkPendingExpiration(ctx, false); err != nil {
				return err
			}
		}
	}
	for _, takeover := range []bool{false, true} {
		completed := probes[:len(probes)-1]
		if takeover {
			last := &probes[len(probes)-1]
			if err := last.swapHistory(ctx, "go"); err != nil {
				return err
			}
			if err := last.checkPendingExpiration(ctx, true); err != nil {
				return err
			}
			completed = probes
		}
		for _, probe := range completed {
			if err := probe.checkExpired(ctx, takeover); err != nil {
				return fmt.Errorf("%s takeover=%t: %w", probe.label, takeover, err)
			}
		}
	}
	return nil
}

func (probe *expirationProbe) startExpiration(ctx context.Context) error {
	run, err := probe.env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: probe.id, TaskQueue: probe.queue}, "expiration")
	if err != nil {
		return err
	}
	probe.runID = run.GetRunID()
	delay := 2 * time.Minute
	if probe.unpolled {
		delay = 8 * time.Second
	}
	if probe.delay > 0 {
		delay = probe.delay
	}
	schedule := &commandpb.ScheduleActivityTaskCommandAttributes{
		ActivityId: "expiry", ActivityType: &commonpb.ActivityType{Name: "expiry"}, TaskQueue: &taskqueuepb.TaskQueue{Name: probe.queue},
		ScheduleToCloseTimeout: durationpb.New(probe.budget), ScheduleToStartTimeout: durationpb.New(probe.budget - 2*time.Second),
		StartToCloseTimeout: durationpb.New(probe.budget - 3*time.Second),
		RetryPolicy:         &commonpb.RetryPolicy{InitialInterval: durationpb.New(delay), MaximumInterval: durationpb.New(delay), MaximumAttempts: probe.maximum},
	}
	if probe.heartbeat {
		schedule.HeartbeatTimeout = durationpb.New(4 * time.Second)
	}
	if err := probe.sendCommands(ctx, probe.runID, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes:  &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: schedule},
	}); err != nil {
		return err
	}
	task, err := probe.pollActivity(ctx)
	if err != nil {
		return err
	}
	if task.GetWorkflowExecution().GetRunId() != probe.runID || task.GetActivityId() != "expiry" {
		return fmt.Errorf("unexpected first task %v", task)
	}
	if probe.heartbeat {
		return nil
	}
	probe.input = &failurepb.Failure{Message: probe.label, FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
		ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "retryable"},
	}}
	_, err = probe.env.Client.WorkflowService().RespondActivityTaskFailed(ctx, &ws.RespondActivityTaskFailedRequest{
		Namespace: probe.env.Namespace, TaskToken: task.GetTaskToken(), Identity: "expiry-worker", Failure: probe.input,
	})
	return err
}

func (probe expirationProbe) expirationState(ctx context.Context) (*history.DescribeMutableStateResponse, error) {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return history.NewHistoryServiceClient(conn).DescribeMutableState(ctx, &history.DescribeMutableStateRequest{
		NamespaceId: probe.namespaceID, Execution: probe.execution(probe.runID),
	})
}

func (probe *expirationProbe) checkPendingExpiration(ctx context.Context, takeover bool) error {
	response, err := probe.expirationState(ctx)
	if err != nil {
		return err
	}
	state := response.GetDatabaseMutableState()
	activity := state.GetActivityInfos()[5]
	first := activity.GetFirstScheduledTime().AsTime()
	retry := activity.GetScheduledTime().AsTime()
	expires := activity.GetRetryExpirationTime().AsTime()
	if state.GetNextEventId() != 6 || len(state.GetActivityInfos()) != 1 || activity.GetAttempt() != 2 || activity.GetStartedEventId() != common.EmptyEventID ||
		!proto.Equal(activity.GetRetryLastFailure(), probe.input) || expires.Sub(first) != probe.budget || retry.Sub(first) < 8*time.Second || !retry.Before(expires) ||
		!retry.Add(activity.GetScheduleToStartTimeout().AsDuration()).After(expires) {
		return fmt.Errorf("%s: expected unstarted second attempt with original expiration: %v", probe.label, activity)
	}
	if takeover && (!first.Equal(probe.first) || !retry.Equal(probe.retry)) {
		return fmt.Errorf("%s: schedule shifted on takeover", probe.label)
	}
	probe.first, probe.retry = first, retry
	fmt.Printf("failure limit pending=%s takeover=%t attempt=2 budget=%s\n", probe.label, takeover, probe.budget)
	return nil
}

func (probe expirationProbe) checkExpired(ctx context.Context, takeover bool) error {
	count := 8
	if probe.unpolled {
		count = 7
	}
	var events []*historypb.HistoryEvent
	err := eventually(ctx, probe.budget+15*time.Second, func() error {
		var err error
		events, err = probe.history(ctx, probe.runID)
		if err != nil {
			return err
		}
		if len(events) < count {
			return fmt.Errorf("waiting for expiration: %d events", len(events))
		}
		return nil
	})
	if err != nil {
		return err
	}
	response, err := probe.expirationState(ctx)
	if err != nil {
		return err
	}
	state := response.GetDatabaseMutableState()
	if len(events) != count || len(state.GetActivityInfos()) != 0 || state.GetNextEventId() != int64(count+1) ||
		state.GetExecutionInfo().GetWorkflowTaskScheduledEventId() != int64(count) || events[count-1].GetWorkflowTaskScheduledEventAttributes() == nil {
		return fmt.Errorf("unexpected terminal state: next=%d events=%v", state.GetNextEventId(), events)
	}
	terminal := events[count-2]
	startedID := int64(6)
	if probe.unpolled {
		startedID = common.EmptyEventID
		if !events[4].GetEventTime().AsTime().Equal(probe.first) || terminal.GetEventTime().AsTime().Before(probe.first.Add(probe.budget-time.Millisecond)) {
			return fmt.Errorf("unexpected schedule or early expiration: %v", terminal)
		}
	} else if started := events[5].GetActivityTaskStartedEventAttributes(); started.GetAttempt() != 1 || started.GetScheduledEventId() != 5 {
		return fmt.Errorf("unexpected start: %v", events[5])
	}
	reason := enumspb.RETRY_STATE_TIMEOUT
	if probe.maximum == 1 {
		reason = enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED
	}
	if probe.heartbeat || probe.unpolled {
		cause := failure.NewTimeoutFailure(common.FailureReasonActivityRetryScheduleToCloseTimeout, enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE)
		if probe.maximum == 1 {
			kind := enumspb.TIMEOUT_TYPE_HEARTBEAT
			cause = failure.NewTimeoutFailure(fmt.Sprintf(common.FailureReasonActivityTimeout, kind.String()), kind)
		}
		cause.Cause = probe.input
		want := &historypb.ActivityTaskTimedOutEventAttributes{ScheduledEventId: 5, StartedEventId: startedID, RetryState: reason, Failure: cause}
		if !proto.Equal(terminal.GetActivityTaskTimedOutEventAttributes(), want) {
			return fmt.Errorf("timeout got %v want %v", terminal, want)
		}
	} else {
		want := &historypb.ActivityTaskFailedEventAttributes{ScheduledEventId: 5, StartedEventId: startedID, RetryState: reason, Failure: probe.input, Identity: "expiry-worker"}
		if !proto.Equal(terminal.GetActivityTaskFailedEventAttributes(), want) {
			return fmt.Errorf("failure got %v want %v", terminal, want)
		}
	}
	fmt.Printf("failure limit terminal=%s takeover=%t reason=%s started=%d\n", probe.label, takeover, reason, startedID)
	return nil
}
