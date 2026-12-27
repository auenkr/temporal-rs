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
	"go.temporal.io/server/common"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var HistoryActivitySDKCheckpoint = Scenario{Name: "history_activity_sdk_checkpoint", Once: true, Run: runSDKCheckpoint}

var HistoryActivitySDKCheckpointClear = Scenario{Name: "history_activity_sdk_checkpoint_clear", Once: true, Run: func(ctx context.Context, env *Env) error {
	return runCheckpointReset(ctx, env, true)
}}

func runSDKCheckpoint(ctx context.Context, env *Env) error {
	return runCheckpointReset(ctx, env, false)
}

func runCheckpointReset(ctx context.Context, env *Env, clear bool) error {
	api := env.Client.WorkflowService()
	ns, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	queue := "checkpoint-" + uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "checkpoint")
	if err != nil {
		return err
	}
	probe := pausedRetry{api: api, pausedWorkflow: pausedWorkflow{
		resetWorkflow: resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue}, runID: run.GetRunID(),
	}}
	schedule := &commandpb.ScheduleActivityTaskCommandAttributes{
		ActivityId: "a", ActivityType: &commonpb.ActivityType{Name: "checkpoint"}, TaskQueue: &taskqueuepb.TaskQueue{Name: queue},
		StartToCloseTimeout: durationpb.New(10 * time.Minute), HeartbeatTimeout: durationpb.New(5 * time.Minute),
		RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Hour), MaximumAttempts: 5},
	}
	if err := probe.sendCommands(ctx, probe.runID, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes:  &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: schedule},
	}); err != nil {
		return err
	}
	if err := probe.checkpointWriter(ctx, "", "original"); err != nil {
		return err
	}
	fmt.Println("sdk checkpoint stopped=original pending=2")
	if _, err := api.ResetActivity(ctx, &ws.ResetActivityRequest{
		Namespace: env.Namespace, Execution: probe.execution(probe.runID), KeepPaused: true, ResetHeartbeat: clear, Identity: "checkpoint",
		Activity: &ws.ResetActivityRequest_Id{Id: "a"},
	}); err != nil {
		return err
	}
	if err := probe.checkCheckpoint(ctx, "original", 1, true); err != nil {
		return err
	}
	paused, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	if !paused.GetActivityReset() || paused.GetResetHeartbeats() != clear {
		return fmt.Errorf("unexpected paused reset flags: %v", paused)
	}
	if err := probe.unpause(ctx, false); err != nil {
		return err
	}
	ready, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	if ready.GetAttempt() != 1 || ready.GetPaused() || ready.GetStartedEventId() != common.EmptyEventID || ready.GetActivityReset() || ready.GetResetHeartbeats() {
		return fmt.Errorf("reset not consumed before replacement: %v", ready)
	}
	inherited := "original"
	if clear {
		if ready.GetLastHeartbeatDetails() != nil || ready.GetLastHeartbeatUpdateTime() != nil {
			return fmt.Errorf("reset left heartbeat details or timestamp: %v", ready)
		}
		inherited = ""
		fmt.Println("sdk checkpoint paused=original clear-requested=true rescheduled=empty")
	} else if !proto.Equal(paused.GetLastHeartbeatDetails(), ready.GetLastHeartbeatDetails()) || !proto.Equal(paused.GetLastHeartbeatUpdateTime(), ready.GetLastHeartbeatUpdateTime()) {
		return fmt.Errorf("rescheduling changed retained checkpoint")
	}
	if err := probe.checkpointWriter(ctx, inherited, "replacement"); err != nil {
		return err
	}
	if clear {
		fmt.Println("sdk checkpoint stopped=replacement inherited=none pending=2")
	} else {
		fmt.Println("sdk checkpoint stopped=replacement inherited=original pending=2")
	}
	if err := probe.swapHistory(ctx, "go"); err != nil {
		return err
	}
	if err := probe.checkCheckpoint(ctx, "replacement", 2, true); err != nil {
		return err
	}
	fmt.Println("sdk checkpoint takeover=go persisted=replacement pending=2")
	if err := probe.unpause(ctx, false); err != nil {
		return err
	}
	reader := worker.New(env.Client, queue, worker.Options{DisableWorkflowWorker: true, Identity: "checkpoint-reader"})
	reader.RegisterActivityWithOptions(func(ctx context.Context) (string, error) {
		var value string
		if err := activity.GetHeartbeatDetails(ctx, &value); err != nil {
			return "", err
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
		if len(events) != 8 || events[5].GetActivityTaskStartedEventAttributes().GetAttempt() != 2 || events[6].GetActivityTaskCompletedEventAttributes().GetStartedEventId() != 6 || events[7].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("expected only completed retry in history: %v", events)
		}
		var value string
		if err := converter.GetDefaultDataConverter().FromPayloads(events[6].GetActivityTaskCompletedEventAttributes().GetResult(), &value); err != nil || value != "2:replacement" {
			return fmt.Errorf("unexpected SDK retry checkpoint %q: %v", value, err)
		}
		return nil
	}); err != nil {
		return err
	}
	fmt.Println("sdk checkpoint retry=2 inherited=replacement completed=true")
	return nil
}

func (probe pausedRetry) checkpointWriter(ctx context.Context, previous, next string) error {
	writer := worker.New(probe.env.Client, probe.queue, worker.Options{DisableWorkflowWorker: true, Identity: "checkpoint-" + next})
	release := make(chan struct{})
	writer.RegisterActivityWithOptions(func(activityCtx context.Context) error {
		var inherited string
		if activity.HasHeartbeatDetails(activityCtx) != (previous != "") {
			return fmt.Errorf("unexpected SDK heartbeat presence for %s", next)
		}
		if previous != "" {
			if err := activity.GetHeartbeatDetails(activityCtx, &inherited); err != nil {
				return err
			}
		}
		if inherited != previous || activity.GetInfo(activityCtx).Attempt != 1 {
			return fmt.Errorf("unexpected %s checkpoint %q or attempt", next, inherited)
		}
		activity.RecordHeartbeat(activityCtx, next)
		select {
		case <-activityCtx.Done():
			return activityCtx.Err()
		case <-release:
			return fmt.Errorf("retry after %s checkpoint", next)
		}
	}, activity.RegisterOptions{Name: "checkpoint"})
	if err := writer.Start(); err != nil {
		return err
	}
	defer writer.Stop()
	if err := eventually(ctx, 25*time.Second, func() error {
		return probe.checkCheckpoint(ctx, next, 1, false)
	}); err != nil {
		return err
	}
	if _, err := probe.api.PauseActivity(ctx, &ws.PauseActivityRequest{
		Namespace: probe.env.Namespace, Execution: probe.execution(probe.runID), Identity: "checkpoint", RequestId: uuid.NewString(),
		Activity: &ws.PauseActivityRequest_Id{Id: "a"},
	}); err != nil {
		return err
	}
	close(release)
	return eventually(ctx, 20*time.Second, func() error {
		return probe.checkCheckpoint(ctx, next, 2, true)
	})
}

func (probe pausedRetry) checkCheckpoint(ctx context.Context, want string, attempt int32, paused bool) error {
	info, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	var got string
	if err := converter.GetDefaultDataConverter().FromPayloads(info.GetLastHeartbeatDetails(), &got); err != nil || got != want || info.GetAttempt() != attempt ||
		info.GetPaused() != paused || (info.GetStartedEventId() == common.EmptyEventID) != paused || info.GetLastHeartbeatUpdateTime() == nil {
		return fmt.Errorf("want %s attempt=%d paused=%t, got %v", want, attempt, paused, info)
	}
	return nil
}
