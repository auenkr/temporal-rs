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
	cases, err := initialTerminalActivities(ctx, env, namespaceID, nil)
	if err != nil {
		return err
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
	conn, err := historyConn(ctx)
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

func initialTerminalActivities(ctx context.Context, env *Env, namespaceID string, capture history.HistoryServiceClient) ([]terminalActivity, error) {
	var cases []terminalActivity
	for _, cancel := range []bool{false, true} {
		queue := "terminal-" + uuid.NewString()
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "terminal")
		if err != nil {
			return nil, err
		}
		activity := terminalActivity{cancel: cancel, pausedWorkflow: pausedWorkflow{
			resetWorkflow: resetWorkflow{env: env, namespaceID: namespaceID, id: run.GetID(), queue: queue}, runID: run.GetRunID(),
		}}
		task, err := activity.startByIDActivity(ctx)
		if err != nil {
			return nil, err
		}
		activity.polled = task.GetTaskToken()
		serializer := tasktoken.NewSerializer()
		token, err := serializer.Deserialize(activity.polled)
		if err != nil {
			return nil, err
		}
		activity.scheduled = token.ScheduledEventId
		activity.byID, err = serializer.Serialize(tasktoken.NewActivityTaskToken(namespaceID, activity.id, "", common.EmptyEventID, "a", "", 1, nil, common.EmptyVersion, common.EmptyVersion, nil, 0))
		if err != nil {
			return nil, err
		}
		if capture != nil && !cancel {
			if err := activity.checkpoint(ctx, capture); err != nil {
				return nil, err
			}
		}
		if err := activity.exercise(ctx, false); err != nil {
			return nil, fmt.Errorf("initial owner cancel=%t: %w", cancel, err)
		}
		cases = append(cases, activity)
	}
	return cases, nil
}

func (a terminalActivity) checkpoint(ctx context.Context, service history.HistoryServiceClient) error {
	details := &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("before-failure")}}}
	response, err := service.RecordActivityTaskHeartbeat(ctx, &history.RecordActivityTaskHeartbeatRequest{NamespaceId: a.namespaceID, HeartbeatRequest: &ws.RecordActivityTaskHeartbeatRequest{
		Namespace: a.env.Namespace, TaskToken: a.byID, Identity: "terminal", Details: details,
	}})
	if err != nil || response.GetCancelRequested() || response.GetActivityPaused() || response.GetActivityReset() {
		return fmt.Errorf("by-ID heartbeat %v: %v", response, err)
	}
	state, err := service.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: a.namespaceID, Execution: a.execution(a.runID)})
	info := state.GetDatabaseMutableState().GetActivityInfos()[a.scheduled]
	if err != nil || info.GetActivityId() != "a" || info.GetAttempt() != 1 || info.GetLastHeartbeatUpdateTime() == nil || !proto.Equal(info.GetLastHeartbeatDetails(), details) {
		return fmt.Errorf("persisted heartbeat %v: %v", info, err)
	}
	return nil
}

// Use only the initial owner. The dedicated scenarios retain their takeover phases.
func baselineActivities(ctx context.Context, env *Env, ns string, service history.HistoryServiceClient) error {
	queue := "direct-admin-" + uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "pause")
	if err != nil {
		return err
	}
	admin := pausedWorkflow{resetWorkflow: resetWorkflow{env: env, namespaceID: ns, id: run.GetID(), queue: queue}, runID: run.GetRunID()}
	if err := admin.scheduleRetry(ctx); err != nil {
		return err
	}
	if err := admin.adminRound(ctx); err != nil {
		return err
	}
	if err := admin.resumeAndFail(ctx); err != nil {
		return err
	}
	cases, err := initialTerminalActivities(ctx, env, ns, service)
	if err != nil {
		return err
	}
	for _, w := range []pausedWorkflow{admin, cases[0].pausedWorkflow, cases[1].pausedWorkflow} {
		response, err := service.TerminateWorkflowExecution(ctx, &history.TerminateWorkflowExecutionRequest{NamespaceId: ns, TerminateRequest: &ws.TerminateWorkflowExecutionRequest{
			Namespace: env.Namespace, WorkflowExecution: w.execution(w.runID), Identity: "direct-eval", Reason: "activity fixture complete",
		}})
		if err != nil || !proto.Equal(response, &history.TerminateWorkflowExecutionResponse{}) {
			return fmt.Errorf("terminate activity fixture %v: %v", response, err)
		}
		events, err := w.history(ctx, w.runID)
		if err != nil || len(events) == 0 {
			return fmt.Errorf("terminated history: %v", err)
		}
		last := events[len(events)-1].GetWorkflowExecutionTerminatedEventAttributes()
		if last.GetIdentity() != "direct-eval" || last.GetReason() != "activity fixture complete" {
			return fmt.Errorf("unexpected termination %v", last)
		}
	}
	return nil
}
