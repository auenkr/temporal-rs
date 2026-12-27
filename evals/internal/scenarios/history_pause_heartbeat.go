package scenarios

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

type pausedRetry struct {
	pausedWorkflow
	api        ws.WorkflowServiceClient
	token      []byte
	retryStamp int32
}

func HistoryPauseHeartbeat(original string) Scenario {
	return Scenario{Name: "history_pause_heartbeat", Once: true, Run: func(ctx context.Context, env *Env) error {
		conn, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		api := ws.NewWorkflowServiceClient(conn)
		ns, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		var cases []pausedRetry
		for range 2 {
			queue := "pause-heartbeat-" + uuid.NewString()
			run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "pause-heartbeat")
			if err != nil {
				return err
			}
			probe := pausedRetry{api: api, pausedWorkflow: pausedWorkflow{
				resetWorkflow: resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue}, runID: run.GetRunID(),
			}}
			if err := probe.pauseRunning(ctx); err != nil {
				return fmt.Errorf("running pause: %w", err)
			}
			cases = append(cases, probe)
		}
		for index, owner := range []string{cluster.Go, original} {
			probe := cases[index]
			if err := probe.swapHistory(ctx, owner); err != nil {
				return err
			}
			if err := probe.resumeRetry(ctx, index == 1); err != nil {
				return fmt.Errorf("owner=%s resetHeartbeat=%t: %w", owner, index == 1, err)
			}
		}
		if err := cases[1].swapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		for _, probe := range cases {
			events, err := probe.history(ctx, probe.runID)
			if err != nil {
				return err
			}
			if len(events) != 8 || events[5].GetActivityTaskStartedEventAttributes().GetAttempt() != 2 || events[6].GetActivityTaskCompletedEventAttributes().GetStartedEventId() != events[5].GetEventId() || events[7].GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED {
				return fmt.Errorf("expected only final attempt in history: %v", events)
			}
		}
		return nil
	}}
}

func progressPayload(value string) *commonpb.Payloads {
	return &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte(value)}}}
}

func (probe pausedRetry) progress(ctx context.Context, token []byte, value string, paused bool) error {
	response, err := probe.api.RecordActivityTaskHeartbeat(ctx, &ws.RecordActivityTaskHeartbeatRequest{
		Namespace: probe.env.Namespace, TaskToken: token, Identity: "eval", Details: progressPayload(value),
	})
	if err != nil {
		return err
	}
	if response.GetActivityPaused() != paused || response.GetActivityReset() || response.GetCancelRequested() {
		return fmt.Errorf("heartbeat %s: got %v, want paused=%t only", value, response, paused)
	}
	return nil
}

func (probe pausedRetry) unpause(ctx context.Context, reset bool) error {
	_, err := probe.api.UnpauseActivity(ctx, &ws.UnpauseActivityRequest{
		Namespace: probe.env.Namespace, Execution: probe.execution(probe.runID), Identity: "eval", ResetHeartbeat: reset,
		Activity: &ws.UnpauseActivityRequest_Id{Id: "a"},
	})
	return err
}

func (probe *pausedRetry) pauseRunning(ctx context.Context) error {
	schedule := &commandpb.ScheduleActivityTaskCommandAttributes{
		ActivityId: "a", ActivityType: &commonpb.ActivityType{Name: "activity"}, TaskQueue: &taskqueuepb.TaskQueue{Name: probe.queue},
		StartToCloseTimeout: durationpb.New(10 * time.Minute), HeartbeatTimeout: durationpb.New(5 * time.Minute),
		RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Hour), MaximumAttempts: 5},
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
	probe.token = task.GetTaskToken()
	if err := probe.progress(ctx, probe.token, "before", false); err != nil {
		return err
	}
	for _, phase := range []string{"live", "retry"} {
		_, err := probe.api.PauseActivity(ctx, &ws.PauseActivityRequest{
			Namespace: probe.env.Namespace, Execution: probe.execution(probe.runID), Identity: "eval", RequestId: phase, Reason: phase,
			Activity: &ws.PauseActivityRequest_Id{Id: "a"},
		})
		if err != nil {
			return err
		}
		if err := probe.progress(ctx, probe.token, phase, true); err != nil {
			return err
		}
		if phase == "live" {
			if err := probe.unpause(ctx, false); err != nil {
				return err
			}
			if err := probe.progress(ctx, probe.token, "resumed", false); err != nil {
				return err
			}
		}
	}
	before, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	if before.GetAttempt() != 1 || !before.GetPaused() || before.GetStartedEventId() == common.EmptyEventID {
		return fmt.Errorf("expected paused running first attempt: %v", before)
	}
	probe.retryStamp = before.GetStamp()
	if os.Getenv("EVALS_RETRY_STAMP") == "true" {
		probe.retryStamp++
	}
	fmt.Printf("retry safety increment=%s before=%d expected=%d\n", os.Getenv("EVALS_RETRY_STAMP"), before.GetStamp(), probe.retryStamp)
	_, err = probe.api.RespondActivityTaskFailed(ctx, &ws.RespondActivityTaskFailedRequest{
		Namespace: probe.env.Namespace, Identity: "eval", TaskToken: probe.token, LastHeartbeatDetails: progressPayload("last"),
		Failure: &failurepb.Failure{Message: "retry while paused", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "retry"},
		}},
	})
	if err != nil {
		return err
	}
	return probe.checkRetry(ctx, true, progressPayload("last"))
}

func (probe pausedRetry) persistedActivity(ctx context.Context) (*persistence.ActivityInfo, error) {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	state, err := history.NewHistoryServiceClient(conn).DescribeMutableState(ctx, &history.DescribeMutableStateRequest{
		NamespaceId: probe.namespaceID, Execution: probe.execution(probe.runID),
	})
	if err != nil {
		return nil, err
	}
	activities := state.GetDatabaseMutableState().GetActivityInfos()
	if len(activities) > 1 || (len(activities) == 1 && activities[5].GetActivityId() != "a") {
		return nil, fmt.Errorf("unexpected activities: %v", activities)
	}
	return activities[5], nil
}

func (probe pausedRetry) checkRetry(ctx context.Context, paused bool, details *commonpb.Payloads) error {
	activity, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	wantStamp := probe.retryStamp
	if !paused {
		wantStamp++
	}
	if activity.GetStamp() != wantStamp {
		return fmt.Errorf("retry paused=%t stamp=%d, want %d", paused, activity.GetStamp(), wantStamp)
	}
	fmt.Printf("retry safety paused=%t attempt=%d stamp=%d\n", paused, activity.GetAttempt(), activity.GetStamp())
	if activity.GetAttempt() != 2 || activity.GetPaused() != paused || (activity.GetPauseInfo() != nil) != paused || !proto.Equal(activity.GetLastHeartbeatDetails(), details) || (activity.GetLastHeartbeatUpdateTime() != nil) != (details != nil) {
		return fmt.Errorf("unexpected persisted retry: %v", activity)
	}
	if paused && (activity.GetStartedEventId() != common.EmptyEventID || activity.GetStartedTime() != nil || activity.GetStartedClock() != nil || activity.GetRequestId() != "" || activity.GetPauseInfo().GetRequestId() != "retry" || activity.GetRetryLastFailure().GetMessage() != "retry while paused") {
		return fmt.Errorf("stale start or missing paused failure: %v", activity)
	}
	return nil
}

func (probe pausedRetry) rejectLate(ctx context.Context, stage string, token []byte, completed bool) error {
	before, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	if (before == nil) != completed {
		return fmt.Errorf("%s: unexpected activity before heartbeat: %v", stage, before)
	}
	late := probe.progress(ctx, token, "late-"+stage, false)
	if late == nil || !proto.Equal(status.Convert(late).Proto(), serviceerror.ToStatus(consts.ErrActivityTaskNotFound).Proto()) {
		return fmt.Errorf("%s: late heartbeat: %v", stage, late)
	}
	after, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	if !proto.Equal(before, after) {
		return fmt.Errorf("%s: rejected heartbeat changed activity: %v -> %v", stage, before, after)
	}
	fmt.Printf("retry safety rejected=%s code=%s unchanged=true\n", stage, status.Code(late))
	return nil
}

func (probe pausedRetry) resumeRetry(ctx context.Context, reset bool) error {
	if err := probe.checkRetry(ctx, true, progressPayload("last")); err != nil {
		return err
	}
	if err := probe.rejectLate(ctx, "paused-retry", probe.token, false); err != nil {
		return err
	}
	if err := probe.unpause(ctx, reset); err != nil {
		return err
	}
	want := progressPayload("last")
	if reset {
		want = nil
	}
	if err := probe.checkRetry(ctx, false, want); err != nil {
		return err
	}
	pollCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	task, err := probe.api.PollActivityTaskQueue(pollCtx, &ws.PollActivityTaskQueueRequest{
		Namespace: probe.env.Namespace, Identity: "eval", TaskQueue: &taskqueuepb.TaskQueue{Name: probe.queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
	})
	if err != nil {
		return err
	}
	if task.GetActivityId() != "a" || task.GetAttempt() != 2 || len(task.GetTaskToken()) == 0 || !proto.Equal(task.GetHeartbeatDetails(), want) {
		return fmt.Errorf("unexpected retry delivery: %v", task)
	}
	if err := probe.rejectLate(ctx, "delivered", probe.token, false); err != nil {
		return err
	}
	if err := probe.checkRetry(ctx, false, want); err != nil {
		return err
	}
	if err := probe.progress(ctx, task.GetTaskToken(), "accepted", false); err != nil {
		return err
	}
	if err := probe.checkRetry(ctx, false, progressPayload("accepted")); err != nil {
		return err
	}
	if err := probe.rejectLate(ctx, "new-progress", probe.token, false); err != nil {
		return err
	}
	_, err = probe.api.RespondActivityTaskCompleted(ctx, &ws.RespondActivityTaskCompletedRequest{Namespace: probe.env.Namespace, TaskToken: task.GetTaskToken(), Identity: "eval"})
	if err != nil {
		return err
	}
	return probe.rejectLate(ctx, "completed", task.GetTaskToken(), true)
}
