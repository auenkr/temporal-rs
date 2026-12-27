package scenarios

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/tasktoken"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

type terminalActivity struct {
	pausedWorkflow
	cancel    bool
	byID      []byte
	polled    []byte
	scheduled int64
}

var HistoryActivityTerminal = Scenario{Name: "history_activity_terminal", Once: true, Run: func(ctx context.Context, env *Env) error {
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	namespaceID := ns.GetNamespaceInfo().GetId()
	var cases []terminalActivity
	for _, cancel := range []bool{false, true} {
		queue := "terminal-" + uuid.NewString()
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "terminal")
		if err != nil {
			return err
		}
		activity := terminalActivity{cancel: cancel, pausedWorkflow: pausedWorkflow{
			resetWorkflow: resetWorkflow{env: env, namespaceID: namespaceID, id: run.GetID(), queue: queue}, runID: run.GetRunID(),
		}}
		task, err := activity.startByIDActivity(ctx)
		if err != nil {
			return err
		}
		activity.polled = task.GetTaskToken()
		serializer := tasktoken.NewSerializer()
		token, err := serializer.Deserialize(activity.polled)
		if err != nil {
			return err
		}
		activity.scheduled = token.ScheduledEventId
		activity.byID, err = serializer.Serialize(tasktoken.NewActivityTaskToken(namespaceID, activity.id, "", common.EmptyEventID, "a", "", 1, nil, common.EmptyVersion, common.EmptyVersion, nil, 0))
		if err != nil {
			return err
		}
		if err := activity.exercise(ctx, false); err != nil {
			return fmt.Errorf("initial owner cancel=%t: %w", cancel, err)
		}
		cases = append(cases, activity)
	}
	if err := cases[0].swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	for _, activity := range cases {
		if err := activity.exercise(ctx, true); err != nil {
			return fmt.Errorf("Go takeover cancel=%t: %w", activity.cancel, err)
		}
	}
	return nil
}}

func (activity terminalActivity) exercise(ctx context.Context, takeover bool) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := history.NewHistoryServiceClient(conn)
	details := &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("terminal-details")}}}
	failure := &failurepb.Failure{Message: "terminal failure", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
		ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "by-id", NonRetryable: true, Details: details},
	}}
	finish := func(token []byte, cancel bool) error {
		if cancel {
			_, err := service.RespondActivityTaskCanceled(ctx, &history.RespondActivityTaskCanceledRequest{NamespaceId: activity.namespaceID, CancelRequest: &ws.RespondActivityTaskCanceledRequest{
				Namespace: activity.env.Namespace, Identity: "terminal", TaskToken: token, Details: details,
			}})
			return err
		}
		_, err := service.RespondActivityTaskFailed(ctx, &history.RespondActivityTaskFailedRequest{NamespaceId: activity.namespaceID, FailedRequest: &ws.RespondActivityTaskFailedRequest{
			Namespace: activity.env.Namespace, Identity: "terminal", TaskToken: token, Failure: failure,
		}})
		return err
	}
	if !takeover {
		if activity.cancel {
			want := serviceerror.NewInvalidArgument("unable to mark activity as canceled without activity being request canceled first")
			if err := terminalStatus(finish(activity.byID, true), want); err != nil {
				return fmt.Errorf("premature cancellation: %w", err)
			}
			if err := activity.signal(ctx, activity.runID, "cancel"); err != nil {
				return err
			}
			if err := activity.sendCommands(ctx, activity.runID, &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
				Attributes:  &commandpb.Command_RequestCancelActivityTaskCommandAttributes{RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{ScheduledEventId: activity.scheduled}},
			}); err != nil {
				return err
			}
		}
		if err := finish(activity.byID, activity.cancel); err != nil {
			return fmt.Errorf("terminal RPC: %w", err)
		}
	}
	for _, cancel := range []bool{activity.cancel, !activity.cancel} {
		if err := terminalStatus(finish(activity.byID, cancel), serviceerror.NewNotFound("cannot find pending activity with ActivityID a, check workflow execution history for more details")); err != nil {
			return fmt.Errorf("by-ID replay cancel=%t: %w", cancel, err)
		}
		if err := terminalStatus(finish(activity.polled, cancel), serviceerror.NewNotFound("invalid activityID or activity already timed out or invoking workflow is completed")); err != nil {
			return fmt.Errorf("poll token replay cancel=%t: %w", cancel, err)
		}
	}
	state, err := service.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: activity.namespaceID, Execution: activity.execution(activity.runID)})
	if err != nil {
		return err
	}
	if database := state.GetDatabaseMutableState(); database == nil || len(database.GetActivityInfos()) != 0 {
		return fmt.Errorf("expected persisted state without pending activities")
	}
	events, err := activity.history(ctx, activity.runID)
	if err != nil {
		return err
	}
	var started, requested int64
	var terminal *historypb.HistoryEvent
	for _, event := range events {
		switch event.GetEventType() {
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
			if started != 0 || event.GetActivityTaskStartedEventAttributes().GetScheduledEventId() != activity.scheduled {
				return fmt.Errorf("unexpected start: %v", event)
			}
			started = event.GetEventId()
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED:
			if requested != 0 || event.GetActivityTaskCancelRequestedEventAttributes().GetScheduledEventId() != activity.scheduled {
				return fmt.Errorf("unexpected cancel request: %v", event)
			}
			requested = event.GetEventId()
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED, enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
			if terminal != nil {
				return fmt.Errorf("duplicate terminal event: %v", event)
			}
			terminal = event
		}
	}
	if started == 0 || (requested != 0) != activity.cancel || terminal == nil || events[len(events)-2] != terminal || events[len(events)-1].GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED {
		return fmt.Errorf("unexpected terminal history: %v", events)
	}
	if activity.cancel {
		want := &historypb.ActivityTaskCanceledEventAttributes{ScheduledEventId: activity.scheduled, StartedEventId: started, LatestCancelRequestedEventId: requested, Identity: "terminal", Details: details}
		if !proto.Equal(terminal.GetActivityTaskCanceledEventAttributes(), want) {
			return fmt.Errorf("cancel event %v, want %v", terminal, want)
		}
	} else {
		want := &historypb.ActivityTaskFailedEventAttributes{ScheduledEventId: activity.scheduled, StartedEventId: started, RetryState: enumspb.RETRY_STATE_NON_RETRYABLE_FAILURE, Identity: "terminal", Failure: failure}
		if !proto.Equal(terminal.GetActivityTaskFailedEventAttributes(), want) {
			return fmt.Errorf("failure event %v, want %v", terminal, want)
		}
	}
	return nil
}

func terminalStatus(err, want error) error {
	got, expected := status.Convert(err).Proto(), serviceerror.ToStatus(want).Proto()
	if !proto.Equal(got, expected) {
		return fmt.Errorf("status %v, want %v", got, expected)
	}
	return nil
}
