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
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/tasktoken"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func HistoryActivityByID(original string) Scenario {
	return Scenario{Name: "history_activity_by_id", Once: true, Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		queue := "history-by-id-" + uuid.NewString()
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "by-id")
		if err != nil {
			return err
		}
		workflow := pausedWorkflow{resetWorkflow: resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue}, runID: run.GetRunID()}
		return workflow.byIDTakeover(ctx, original)
	}}
}

func (w pausedWorkflow) startByIDActivity(ctx context.Context) (*ws.PollActivityTaskQueueResponse, error) {
	if err := w.scheduleByIDActivity(ctx); err != nil {
		return nil, err
	}
	return w.pollActivity(ctx)
}

func (w pausedWorkflow) scheduleByIDActivity(ctx context.Context) error {
	schedule := &commandpb.ScheduleActivityTaskCommandAttributes{
		ActivityId: "a", ActivityType: &commonpb.ActivityType{Name: "activity"}, TaskQueue: &taskqueuepb.TaskQueue{Name: w.queue},
		StartToCloseTimeout: durationpb.New(10 * time.Minute), RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Hour), MaximumAttempts: 5},
	}
	return w.sendCommands(ctx, w.runID, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes:  &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: schedule},
	})
}

func (w pausedWorkflow) byIDTakeover(ctx context.Context, original string) error {
	task, err := w.startByIDActivity(ctx)
	if err != nil {
		return err
	}
	serializer := tasktoken.NewSerializer()
	polled, err := serializer.Deserialize(task.GetTaskToken())
	if err != nil {
		return err
	}
	polled.Attempt++
	stale, err := serializer.Serialize(polled)
	if err != nil {
		return err
	}
	byID, err := serializer.Serialize(tasktoken.NewActivityTaskToken(w.namespaceID, w.id, "", common.EmptyEventID, "a", "", 1, nil, common.EmptyVersion, common.EmptyVersion, nil, 0))
	if err != nil {
		return err
	}
	payload := func(value string) *commonpb.Payloads {
		return &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte(value)}}}
	}
	for phase, owner := range []string{original, cluster.Go, original, cluster.Go} {
		if phase != 0 {
			if err := w.swapHistory(ctx, owner); err != nil {
				return err
			}
		}
		conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		service := history.NewHistoryServiceClient(conn)
		beat := func(token []byte, value string) error {
			response, err := service.RecordActivityTaskHeartbeat(ctx, &history.RecordActivityTaskHeartbeatRequest{NamespaceId: w.namespaceID, HeartbeatRequest: &ws.RecordActivityTaskHeartbeatRequest{
				Namespace: w.env.Namespace, TaskToken: token, Identity: "eval", Details: payload(value),
			}})
			if err == nil && (response.GetCancelRequested() || response.GetActivityPaused() || response.GetActivityReset()) {
				return fmt.Errorf("unexpected heartbeat flags: %v", response)
			}
			return err
		}
		complete := func(token []byte, value string) error {
			_, err := service.RespondActivityTaskCompleted(ctx, &history.RespondActivityTaskCompletedRequest{NamespaceId: w.namespaceID, CompleteRequest: &ws.RespondActivityTaskCompletedRequest{
				Namespace: w.env.Namespace, TaskToken: token, Identity: "eval", Result: payload(value),
			}})
			return err
		}
		check := func(want *commonpb.Payloads) error {
			state, err := service.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: w.namespaceID, Execution: w.execution(w.runID)})
			if err != nil {
				return err
			}
			database := state.GetDatabaseMutableState()
			if database == nil {
				return fmt.Errorf("missing database state at phase %d", phase)
			}
			activities := database.GetActivityInfos()
			if want == nil && len(activities) == 0 {
				return nil
			}
			activity := activities[polled.ScheduledEventId]
			if want == nil || len(activities) != 1 || activity.GetActivityId() != "a" || activity.GetAttempt() != 1 || activity.GetLastHeartbeatUpdateTime() == nil || !proto.Equal(activity.GetLastHeartbeatDetails(), want) {
				return fmt.Errorf("phase %d persisted activities %v, want heartbeat %v", phase, activities, want)
			}
			return nil
		}
		if phase == 1 || phase == 2 {
			if err := check(payload(fmt.Sprintf("progress-%d", phase-1))); err != nil {
				return err
			}
		}
		if phase < 2 {
			value := fmt.Sprintf("progress-%d", phase)
			if err := beat(byID, value); err != nil {
				return fmt.Errorf("phase %d by-ID heartbeat: %w", phase, err)
			}
			if err := rejectActivityToken(stale, beat, complete, "invalid activityID or activity already timed out or invoking workflow is completed"); err != nil {
				return err
			}
			if err := check(payload(value)); err != nil {
				return err
			}
			continue
		}
		if phase == 2 {
			if err := complete(byID, "accepted"); err != nil {
				return fmt.Errorf("by-ID completion: %w", err)
			}
		}
		if err := rejectActivityToken(byID, beat, complete, "cannot find pending activity with ActivityID a, check workflow execution history for more details"); err != nil {
			return err
		}
		if err := rejectActivityToken(task.GetTaskToken(), beat, complete, "invalid activityID or activity already timed out or invoking workflow is completed"); err != nil {
			return err
		}
		if err := check(nil); err != nil {
			return err
		}
		events, err := w.history(ctx, w.runID)
		if err != nil {
			return err
		}
		if len(events) != 8 || events[5].GetActivityTaskStartedEventAttributes().GetScheduledEventId() != polled.ScheduledEventId || events[7].GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED {
			return fmt.Errorf("phase %d unexpected event sequence: %v", phase, events)
		}
		result := events[6].GetActivityTaskCompletedEventAttributes()
		if result.GetScheduledEventId() != polled.ScheduledEventId || result.GetStartedEventId() != events[5].GetEventId() || result.GetIdentity() != "eval" || !proto.Equal(result.GetResult(), payload("accepted")) {
			return fmt.Errorf("phase %d unexpected completion: %v", phase, result)
		}
	}
	return nil
}

func rejectActivityToken(token []byte, beat, complete func([]byte, string) error, message string) error {
	for index, call := range []func([]byte, string) error{beat, complete} {
		if err := call(token, "rejected"); status.Code(err) != codes.NotFound || status.Convert(err).Message() != message {
			return fmt.Errorf("%s expected NotFound %q, got %v", []string{"heartbeat", "completion"}[index], message, err)
		}
	}
	return nil
}
