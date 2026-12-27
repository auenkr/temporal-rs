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
	"go.temporal.io/server/common/failure"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func oversizedActivityPayload() *commonpb.Payloads {
	return &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: make([]byte, 2*1024*1024+1)}}}
}

func publicApplicationFailure(details *commonpb.Payloads) *failurepb.Failure {
	return &failurepb.Failure{Message: "oversized", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
		ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "oversized", Details: details},
	}}
}

func (w pausedWorkflow) rejectUnstartedPublicFailure(ctx context.Context, api ws.WorkflowServiceClient, runID string) error {
	_, err := api.RespondActivityTaskFailedById(ctx, &ws.RespondActivityTaskFailedByIdRequest{
		Namespace: w.env.Namespace, WorkflowId: w.id, RunId: runID, ActivityId: "a", Identity: "failure-control",
		Failure: publicApplicationFailure(oversizedActivityPayload()),
	})
	if err := terminalStatus(err, consts.ErrActivityTaskNotFound); err != nil {
		return fmt.Errorf("unstarted oversized failure: %w", err)
	}
	_, err = api.RespondActivityTaskCanceledById(ctx, &ws.RespondActivityTaskCanceledByIdRequest{
		Namespace: w.env.Namespace, WorkflowId: w.id, RunId: runID, ActivityId: "a", Identity: "failure-control", Details: oversizedActivityPayload(),
	})
	if err := terminalStatus(err, consts.ErrActivityTaskNotFound); err != nil {
		return fmt.Errorf("unstarted oversized cancellation: %w", err)
	}
	return nil
}

type pendingCancelProbe struct {
	pausedWorkflow
	requestRun string
	payload    string
}

func newPendingCancelProbe(ctx context.Context, env *Env, namespaceID string, explicit bool, payload string) (pendingCancelProbe, error) {
	queue := "pending-cancel-" + uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "pending-cancel")
	if err != nil {
		return pendingCancelProbe{}, err
	}
	probe := pendingCancelProbe{payload: payload, pausedWorkflow: pausedWorkflow{
		resetWorkflow: resetWorkflow{env: env, namespaceID: namespaceID, id: run.GetID(), queue: queue}, runID: run.GetRunID(),
	}}
	if explicit {
		probe.requestRun = probe.runID
	}
	if _, err := probe.startByIDActivity(ctx); err != nil {
		return pendingCancelProbe{}, err
	}
	if err := probe.signal(ctx, probe.runID, "cancel"); err != nil {
		return pendingCancelProbe{}, err
	}
	err = probe.sendCommands(ctx, probe.runID, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
		Attributes:  &commandpb.Command_RequestCancelActivityTaskCommandAttributes{RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{ScheduledEventId: 5}},
	})
	return probe, err
}

func (probe pendingCancelProbe) check(ctx context.Context, api ws.WorkflowServiceClient, takeover bool) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	reader := history.NewHistoryServiceClient(conn)
	request := &history.DescribeMutableStateRequest{NamespaceId: probe.namespaceID, Execution: probe.execution(probe.runID)}
	complete := func(runID string, payload *commonpb.Payloads) error {
		_, err := api.RespondActivityTaskCompletedById(ctx, &ws.RespondActivityTaskCompletedByIdRequest{
			Namespace: probe.env.Namespace, WorkflowId: probe.id, RunId: runID, ActivityId: "a", Identity: "oversize", Result: payload,
		})
		return err
	}
	cancel := func(runID string, payload *commonpb.Payloads) error {
		_, err := api.RespondActivityTaskCanceledById(ctx, &ws.RespondActivityTaskCanceledByIdRequest{
			Namespace: probe.env.Namespace, WorkflowId: probe.id, RunId: runID, ActivityId: "a", Identity: "oversize", Details: payload,
		})
		return err
	}
	replacement := failure.NewServerFailure(common.FailureReasonCompleteResultExceedsLimit, true)
	finish := complete
	switch probe.payload {
	case "cancel":
		replacement = failure.NewServerFailure(common.FailureReasonCancelDetailsExceedsLimit, true)
		finish = cancel
	case "failure":
		replacement = failure.NewServerFailure(common.FailureReasonFailureExceedsLimit, true)
		replacement.Cause = publicApplicationFailure(nil)
		finish = func(runID string, payload *commonpb.Payloads) error {
			response, err := api.RespondActivityTaskFailedById(ctx, &ws.RespondActivityTaskFailedByIdRequest{
				Namespace: probe.env.Namespace, WorkflowId: probe.id, RunId: runID, ActivityId: "a", Identity: "oversize", Failure: publicApplicationFailure(payload),
			})
			if err != nil {
				return err
			}
			if len(response.GetFailures()) != 1 || !proto.Equal(response.GetFailures()[0], replacement) {
				return fmt.Errorf("expected one truncated server failure in public response")
			}
			return nil
		}
	}
	if !takeover {
		state, err := reader.DescribeMutableState(ctx, request)
		if err != nil {
			return err
		}
		activity := state.GetDatabaseMutableState().GetActivityInfos()[5]
		if activity.GetActivityId() != "a" || activity.GetAttempt() != 1 || activity.GetStartedEventId() != common.TransientEventID || !activity.GetCancelRequested() || activity.GetCancelRequestId() != 10 {
			return fmt.Errorf("expected started activity with pending cancellation: %v", activity)
		}
		if err := finish(probe.requestRun, oversizedActivityPayload()); err != nil {
			return fmt.Errorf("oversized payload should be recorded as failure: %w", err)
		}
	}
	want := serviceerror.NewNotFound("cannot find pending activity with ActivityID a, check workflow execution history for more details")
	for _, runID := range []string{"", probe.runID} {
		if err := terminalStatus(complete(runID, nil), want); err != nil {
			return fmt.Errorf("completion after failure: %w", err)
		}
		if err := terminalStatus(cancel(runID, nil), want); err != nil {
			return fmt.Errorf("cancellation after failure: %w", err)
		}
		_, err := api.RespondActivityTaskFailedById(ctx, &ws.RespondActivityTaskFailedByIdRequest{
			Namespace: probe.env.Namespace, WorkflowId: probe.id, RunId: runID, ActivityId: "a", Identity: "replay", Failure: failure.NewServerFailure("replacement", true),
		})
		if err := terminalStatus(err, want); err != nil {
			return fmt.Errorf("failure after failure: %w", err)
		}
	}
	state, err := reader.DescribeMutableState(ctx, request)
	if err != nil {
		return err
	}
	if database := state.GetDatabaseMutableState(); database == nil || len(database.GetActivityInfos()) != 0 {
		return fmt.Errorf("activity still pending after oversized payload")
	}
	events, err := probe.history(ctx, probe.runID)
	if err != nil {
		return err
	}
	if len(events) != 13 || events[9].GetActivityTaskCancelRequestedEventAttributes().GetScheduledEventId() != 5 || events[10].GetActivityTaskStartedEventAttributes().GetScheduledEventId() != 5 || events[12].GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED {
		return fmt.Errorf("unexpected cancellation history: %v", events)
	}
	expected := &historypb.ActivityTaskFailedEventAttributes{
		ScheduledEventId: 5, StartedEventId: events[10].GetEventId(), Identity: "oversize",
		RetryState: enumspb.RETRY_STATE_CANCEL_REQUESTED, Failure: replacement,
	}
	if !proto.Equal(events[11].GetActivityTaskFailedEventAttributes(), expected) {
		return fmt.Errorf("expected cancellation to suppress retry, got %v, want %v", events[11], expected)
	}
	return nil
}
