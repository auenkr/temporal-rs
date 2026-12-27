package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var HistoryActivitySDKExpiry = Scenario{Name: "history_activity_sdk_expiry", Once: true, Run: runSDKExpiry}

type expiryCheckpoint struct {
	pausedRetry
	original *persistence.ActivityInfo
	clear    bool
}

func runSDKExpiry(ctx context.Context, env *Env) error {
	api := env.Client.WorkflowService()
	ns, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	var cases [3]expiryCheckpoint
	for index := range cases {
		queue := "expiry-" + uuid.NewString()
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "checkpoint")
		if err != nil {
			return err
		}
		probe := &cases[index]
		probe.clear = index == 2
		probe.pausedRetry = pausedRetry{api: api, pausedWorkflow: pausedWorkflow{
			resetWorkflow: resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue}, runID: run.GetRunID(),
		}}
		if err := probe.startSilent(ctx); err != nil {
			return err
		}
		if index == 0 {
			if err := probe.pauseSilent(ctx); err != nil {
				return err
			}
			if !time.Now().Before(probe.deadline()) {
				return fmt.Errorf("missed pre-deadline pause window")
			}
		}
	}
	for _, probe := range cases[1:] {
		if err := probe.resetTimedOut(ctx); err != nil {
			return err
		}
	}
	control := cases[0]
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(control.deadline().Add(5 * time.Second))):
	}
	info, err := control.persistedActivity(ctx)
	if err != nil {
		return err
	}
	if !info.GetPaused() || info.GetAttempt() != 1 || info.GetStartedEventId() != control.original.GetStartedEventId() ||
		info.GetRequestId() != control.original.GetRequestId() || !proto.Equal(info.GetStartedTime(), control.original.GetStartedTime()) ||
		info.GetRetryLastFailure() != nil || !control.unchanged(info) {
		return fmt.Errorf("paused attempt changed after heartbeat deadline: %v", info)
	}
	fmt.Println("sdk checkpoint paused=true deadline=past attempt=1 progress=unchanged")
	if err := control.swapHistory(ctx, "go"); err != nil {
		return err
	}
	for _, probe := range cases[1:] {
		if err := probe.pendingReset(ctx); err != nil {
			return err
		}
		fmt.Printf("sdk checkpoint takeover=go paused=true pending-clear=%t progress=original\n", probe.clear)
	}
	for _, probe := range cases[1:] {
		if err := probe.readReset(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (probe *expiryCheckpoint) startSilent(ctx context.Context) error {
	schedule := &commandpb.ScheduleActivityTaskCommandAttributes{
		ActivityId: "a", ActivityType: &commonpb.ActivityType{Name: "checkpoint"}, TaskQueue: &taskqueuepb.TaskQueue{Name: probe.queue},
		StartToCloseTimeout: durationpb.New(10 * time.Minute), HeartbeatTimeout: durationpb.New(12 * time.Second),
		RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Hour), MaximumAttempts: 5},
	}
	if err := probe.sendCommands(ctx, probe.runID, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes:  &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: schedule},
	}); err != nil {
		return err
	}
	writer := worker.New(probe.env.Client, probe.queue, worker.Options{DisableWorkflowWorker: true})
	writer.RegisterActivityWithOptions(func(ctx context.Context) error {
		activity.RecordHeartbeat(ctx, "original")
		return activity.ErrResultPending
	}, activity.RegisterOptions{Name: "checkpoint"})
	if err := writer.Start(); err != nil {
		return err
	}
	defer writer.Stop()
	if err := eventually(ctx, 25*time.Second, func() error {
		return probe.checkCheckpoint(ctx, "original", 1, false)
	}); err != nil {
		return err
	}
	info, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	if info.GetStartedEventId() == common.EmptyEventID || info.GetAttempt() != 1 || info.GetHeartbeatTimeout().AsDuration() != 12*time.Second || info.GetLastHeartbeatUpdateTime() == nil {
		return fmt.Errorf("missing running heartbeat checkpoint: %v", info)
	}
	probe.original = info
	return nil
}

func (probe expiryCheckpoint) deadline() time.Time {
	return probe.original.GetLastHeartbeatUpdateTime().AsTime().Add(probe.original.GetHeartbeatTimeout().AsDuration())
}

func (probe expiryCheckpoint) unchanged(info *persistence.ActivityInfo) bool {
	return proto.Equal(info.GetLastHeartbeatDetails(), probe.original.GetLastHeartbeatDetails()) &&
		proto.Equal(info.GetLastHeartbeatUpdateTime(), probe.original.GetLastHeartbeatUpdateTime())
}

func (probe expiryCheckpoint) pauseSilent(ctx context.Context) error {
	_, err := probe.api.PauseActivity(ctx, &ws.PauseActivityRequest{
		Namespace: probe.env.Namespace, Execution: probe.execution(probe.runID), Identity: "expiry", RequestId: uuid.NewString(),
		Activity: &ws.PauseActivityRequest_Id{Id: "a"},
	})
	return err
}

func (probe expiryCheckpoint) resetTimedOut(ctx context.Context) error {
	if err := eventually(ctx, 40*time.Second, func() error {
		info, err := probe.persistedActivity(ctx)
		if err != nil {
			return err
		}
		if info.GetPaused() || info.GetAttempt() != 2 || info.GetStartedEventId() != common.EmptyEventID || !probe.unchanged(info) ||
			info.GetRetryLastFailure().GetTimeoutFailureInfo().GetTimeoutType() != enumspb.TIMEOUT_TYPE_HEARTBEAT || !info.GetScheduledTime().AsTime().After(time.Now()) {
			return fmt.Errorf("expected heartbeat timeout in backoff: %v", info)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := probe.pauseSilent(ctx); err != nil {
		return err
	}
	if err := probe.checkCheckpoint(ctx, "original", 2, true); err != nil {
		return err
	}
	if _, err := probe.api.ResetActivity(ctx, &ws.ResetActivityRequest{
		Namespace: probe.env.Namespace, Execution: probe.execution(probe.runID), KeepPaused: true, ResetHeartbeat: probe.clear, Identity: "expiry",
		Activity: &ws.ResetActivityRequest_Id{Id: "a"},
	}); err != nil {
		return err
	}
	if err := probe.pendingReset(ctx); err != nil {
		return err
	}
	fmt.Printf("sdk checkpoint timeout=HEARTBEAT backoff=2 reset=1 clear=%t\n", probe.clear)
	return nil
}

func (probe expiryCheckpoint) pendingReset(ctx context.Context) error {
	info, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	if !info.GetPaused() || !info.GetActivityReset() || info.GetResetHeartbeats() != probe.clear || info.GetAttempt() != 1 ||
		info.GetStartedEventId() != common.EmptyEventID || !probe.unchanged(info) {
		return fmt.Errorf("unexpected deferred timeout reset: %v", info)
	}
	return nil
}

func (probe expiryCheckpoint) readReset(ctx context.Context) error {
	if err := probe.unpause(ctx, false); err != nil {
		return err
	}
	info, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	if info.GetPaused() || info.GetActivityReset() || info.GetResetHeartbeats() || info.GetAttempt() != 1 || info.GetStartedEventId() != common.EmptyEventID {
		return fmt.Errorf("reset not consumed: %v", info)
	}
	want := "1:original"
	if probe.clear {
		want = "1:absent"
		if info.GetLastHeartbeatDetails() != nil || info.GetLastHeartbeatUpdateTime() != nil {
			return fmt.Errorf("heartbeat survived clear: %v", info)
		}
	} else if !probe.unchanged(info) {
		return fmt.Errorf("heartbeat changed during unpause: %v", info)
	}
	reader := worker.New(probe.env.Client, probe.queue, worker.Options{DisableWorkflowWorker: true})
	reader.RegisterActivityWithOptions(func(ctx context.Context) (string, error) {
		if activity.HasHeartbeatDetails(ctx) == probe.clear {
			return "", fmt.Errorf("unexpected heartbeat presence after timeout reset")
		}
		value := "absent"
		if !probe.clear {
			if err := activity.GetHeartbeatDetails(ctx, &value); err != nil {
				return "", err
			}
		}
		return fmt.Sprintf("%d:%s", activity.GetInfo(ctx).Attempt, value), nil
	}, activity.RegisterOptions{Name: "checkpoint"})
	if err := reader.Start(); err != nil {
		return err
	}
	defer reader.Stop()
	if err := eventually(ctx, 30*time.Second, func() error {
		events, err := probe.history(ctx, probe.runID)
		if err != nil {
			return err
		}
		if len(events) != 8 || events[5].GetActivityTaskStartedEventAttributes().GetAttempt() != 1 || events[6].GetActivityTaskCompletedEventAttributes().GetStartedEventId() != 6 || events[7].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("expected only replacement completion: %v", events)
		}
		var got string
		if err := converter.GetDefaultDataConverter().FromPayloads(events[6].GetActivityTaskCompletedEventAttributes().GetResult(), &got); err != nil || got != want {
			return fmt.Errorf("replacement decoded %q, want %q: %v", got, want, err)
		}
		return nil
	}); err != nil {
		return err
	}
	fmt.Printf("sdk checkpoint clear=%t completion=%s\n", probe.clear, want)
	return nil
}
