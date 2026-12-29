package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	activitypb "go.temporal.io/api/activity/v1"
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
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

var HistoryActivityForce = Scenario{Name: "history_activity_force", Once: true, Run: func(ctx context.Context, env *Env) error {
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	queue := "force-" + uuid.NewString()
	start := func(queue string) (pausedWorkflow, error) {
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "force")
		if err != nil {
			return pausedWorkflow{}, err
		}
		return pausedWorkflow{resetWorkflow: resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue}, runID: run.GetRunID()}, nil
	}
	backoff, err := start(queue + "-backoff")
	if err != nil {
		return err
	}
	backoffErr := backoff.forceDuringBackoff(ctx)
	if backoffErr != nil {
		backoffErr = fmt.Errorf("retry backoff: %w", backoffErr)
	}
	workflow, err := start(queue)
	if err != nil {
		return errors.Join(backoffErr, err)
	}
	if err := workflow.scheduleByIDActivity(ctx); err != nil {
		return errors.Join(backoffErr, err)
	}
	return errors.Join(backoffErr, workflow.forceBeforePoll(ctx))
}}

// forceDuringBackoff completes an activity by ID while it waits an hour for its second attempt.
func (w pausedWorkflow) forceDuringBackoff(ctx context.Context) error {
	task, err := w.startByIDActivity(ctx)
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := history.NewHistoryServiceClient(conn)
	failure := &failurepb.Failure{Message: "retry", Source: "eval", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "retry"}}}
	fail := func(token []byte) error {
		_, err := service.RespondActivityTaskFailed(ctx, &history.RespondActivityTaskFailedRequest{NamespaceId: w.namespaceID, FailedRequest: &ws.RespondActivityTaskFailedRequest{
			Namespace: w.env.Namespace, TaskToken: token, Identity: "eval", Failure: failure,
		}})
		return err
	}
	if err := fail(task.GetTaskToken()); err != nil {
		return err
	}
	byID, err := tasktoken.NewSerializer().Serialize(tasktoken.NewActivityTaskToken(w.namespaceID, w.id, "", common.EmptyEventID, "a", "", 1, nil, common.EmptyVersion, common.EmptyVersion, nil, 0))
	if err != nil {
		return err
	}
	// Only a completion may bypass the started check.
	if err := terminalStatus(fail(byID), consts.ErrActivityTaskNotFound); err != nil {
		return fmt.Errorf("by-ID failure: %w", err)
	}
	_, err = service.RecordActivityTaskHeartbeat(ctx, &history.RecordActivityTaskHeartbeatRequest{NamespaceId: w.namespaceID, HeartbeatRequest: &ws.RecordActivityTaskHeartbeatRequest{Namespace: w.env.Namespace, TaskToken: byID}})
	if err := terminalStatus(err, consts.ErrActivityTaskNotFound); err != nil {
		return fmt.Errorf("by-ID heartbeat: %w", err)
	}
	state, err := service.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: w.namespaceID, Execution: w.execution(w.runID)})
	if err != nil {
		return err
	}
	activity := state.GetDatabaseMutableState().GetActivityInfos()[5]
	if activity.GetAttempt() != 2 || activity.GetStartedEventId() != common.EmptyEventID || !proto.Equal(activity.GetRetryLastFailure(), failure) {
		return fmt.Errorf("expected the second attempt in backoff: %v", activity)
	}
	_, err = service.RespondActivityTaskCompleted(ctx, &history.RespondActivityTaskCompletedRequest{NamespaceId: w.namespaceID, CompleteRequest: &ws.RespondActivityTaskCompletedRequest{
		Namespace: w.env.Namespace, Identity: "force", TaskToken: byID, Result: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("forced")}}},
	}})
	if err != nil {
		return fmt.Errorf("by-ID completion: %w", err)
	}
	return w.verifyForcedActivity(ctx, service, 2, failure)
}

func (w pausedWorkflow) forceBeforePoll(ctx context.Context) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := history.NewHistoryServiceClient(conn)
	execution := w.execution(w.runID)
	var failures []error
	check := func(name string, got, want error) {
		fmt.Printf("activity-force %s code=%s message=%q\n", name, status.Code(got), status.Convert(got).Message())
		if err := terminalStatus(got, want); err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", name, err))
		}
	}
	update := func(name string, request *ws.UpdateActivityOptionsRequest, want error) {
		request.Namespace, request.Execution = w.env.Namespace, execution
		_, err := service.UpdateActivityOptions(ctx, &history.UpdateActivityOptionsRequest{NamespaceId: w.namespaceID, UpdateRequest: request})
		check(name, err, want)
	}
	missing := &ws.UpdateActivityOptionsRequest_Id{Id: "missing"}
	options := &activitypb.ActivityOptions{StartToCloseTimeout: durationpb.New(time.Minute)}
	mask := &fieldmaskpb.FieldMask{Paths: []string{"start_to_close_timeout"}}
	update("restore-mask-conflict", &ws.UpdateActivityOptionsRequest{Activity: missing, RestoreOriginal: true, UpdateMask: mask}, serviceerror.NewInvalidArgument("Both UpdateMask and RestoreOriginal are provided"))
	update("missing-options", &ws.UpdateActivityOptionsRequest{Activity: missing}, serviceerror.NewInvalidArgument("ActivityOptions are not provided"))
	update("unknown-id-no-mask", &ws.UpdateActivityOptionsRequest{Activity: missing, ActivityOptions: options}, serviceerror.NewInvalidArgument("UpdateMask is not provided"))
	update("unknown-type-no-mask", &ws.UpdateActivityOptionsRequest{Activity: &ws.UpdateActivityOptionsRequest_Type{Type: "missing"}, ActivityOptions: options}, consts.ErrActivityNotFound)
	update("unknown-id-with-mask", &ws.UpdateActivityOptionsRequest{Activity: missing, ActivityOptions: options, UpdateMask: mask}, consts.ErrActivityNotFound)
	update("known-id-no-mask", &ws.UpdateActivityOptionsRequest{Activity: &ws.UpdateActivityOptionsRequest_Id{Id: "a"}, ActivityOptions: options}, serviceerror.NewInvalidArgument("UpdateMask is not provided"))
	serializer := tasktoken.NewSerializer()
	byID, err := serializer.Serialize(tasktoken.NewActivityTaskToken(w.namespaceID, w.id, "", common.EmptyEventID, "a", "", 1, nil, common.EmptyVersion, common.EmptyVersion, nil, 0))
	if err != nil {
		return errors.Join(append(failures, err)...)
	}
	ordinary, err := serializer.Serialize(tasktoken.NewActivityTaskToken(w.namespaceID, w.id, w.runID, 5, "a", "activity", 1, nil, common.EmptyVersion, common.EmptyVersion, nil, 0))
	if err != nil {
		return errors.Join(append(failures, err)...)
	}
	complete := func(token []byte, value string) error {
		_, err := service.RespondActivityTaskCompleted(ctx, &history.RespondActivityTaskCompletedRequest{NamespaceId: w.namespaceID, CompleteRequest: &ws.RespondActivityTaskCompletedRequest{
			Namespace: w.env.Namespace, Identity: "force", TaskToken: token, Result: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte(value)}}},
		}})
		return err
	}
	_, err = service.RecordActivityTaskHeartbeat(ctx, &history.RecordActivityTaskHeartbeatRequest{NamespaceId: w.namespaceID, HeartbeatRequest: &ws.RecordActivityTaskHeartbeatRequest{Namespace: w.env.Namespace, TaskToken: byID}})
	check("unstarted-heartbeat", err, consts.ErrActivityTaskNotFound)
	_, err = service.RespondActivityTaskCanceled(ctx, &history.RespondActivityTaskCanceledRequest{NamespaceId: w.namespaceID, CancelRequest: &ws.RespondActivityTaskCanceledRequest{Namespace: w.env.Namespace, TaskToken: byID}})
	check("unstarted-cancel", err, consts.ErrActivityTaskNotFound)
	check("unstarted-scheduled-completion", complete(ordinary, "rejected"), consts.ErrActivityTaskNotFound)
	// The next event ID is six, so this token is ahead of both the cached and the stored state.
	ahead, err := serializer.Serialize(tasktoken.NewActivityTaskToken(w.namespaceID, w.id, w.runID, 6, "a", "activity", 1, nil, common.EmptyVersion, common.EmptyVersion, nil, 0))
	if err != nil {
		return errors.Join(append(failures, err)...)
	}
	_, err = service.RecordActivityTaskHeartbeat(ctx, &history.RecordActivityTaskHeartbeatRequest{NamespaceId: w.namespaceID, HeartbeatRequest: &ws.RecordActivityTaskHeartbeatRequest{Namespace: w.env.Namespace, TaskToken: ahead}})
	check("ahead-heartbeat", err, consts.ErrStaleState)
	_, err = service.RespondActivityTaskFailed(ctx, &history.RespondActivityTaskFailedRequest{NamespaceId: w.namespaceID, FailedRequest: &ws.RespondActivityTaskFailedRequest{Namespace: w.env.Namespace, TaskToken: ahead}})
	check("ahead-failure", err, consts.ErrStaleState)
	_, err = service.RespondActivityTaskCanceled(ctx, &history.RespondActivityTaskCanceledRequest{NamespaceId: w.namespaceID, CancelRequest: &ws.RespondActivityTaskCanceledRequest{Namespace: w.env.Namespace, TaskToken: ahead}})
	check("ahead-cancel", err, consts.ErrStaleState)
	check("ahead-completion", complete(ahead, "rejected"), consts.ErrStaleState)
	state, err := service.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: w.namespaceID, Execution: execution})
	if err != nil {
		return errors.Join(append(failures, err)...)
	}
	activities := state.GetDatabaseMutableState().GetActivityInfos()
	activity := activities[5]
	if len(activities) != 1 || activity.GetActivityId() != "a" || activity.GetAttempt() != 1 || activity.GetStartedEventId() != common.EmptyEventID || activity.GetStartedTime() != nil || activity.GetStartToCloseTimeout().AsDuration() != 10*time.Minute {
		return errors.Join(append(failures, fmt.Errorf("expected unstarted activity before force: %v", activities))...)
	}
	if err := complete(byID, "forced"); err != nil {
		fmt.Printf("activity-force by-id-completion code=%s message=%q\n", status.Code(err), status.Convert(err).Message())
		return errors.Join(append(failures, fmt.Errorf("by-ID completion before poll: %w", err))...)
	}
	fmt.Println("activity-force by-id-completion code=OK")
	for _, owner := range []string{"initial", "go-takeover"} {
		if owner == "go-takeover" {
			if err := w.swapHistory(ctx, cluster.Go); err != nil {
				return errors.Join(append(failures, err)...)
			}
			fresh, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return errors.Join(append(failures, err)...)
			}
			defer fresh.Close()
			service = history.NewHistoryServiceClient(fresh)
		}
		check(owner+"-replay", complete(byID, "duplicate"), serviceerror.NewNotFound("cannot find pending activity with ActivityID a, check workflow execution history for more details"))
		if err := w.verifyForcedActivity(ctx, service, 1, nil); err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", owner, err))
		}
	}
	return errors.Join(failures...)
}

func (w pausedWorkflow) verifyForcedActivity(ctx context.Context, service history.HistoryServiceClient, attempt int32, lastFailure *failurepb.Failure) error {
	state, err := service.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: w.namespaceID, Execution: w.execution(w.runID)})
	if err != nil {
		return err
	}
	if database := state.GetDatabaseMutableState(); database == nil || len(database.GetActivityInfos()) != 0 {
		return fmt.Errorf("forced completion did not clear persisted activity")
	}
	events, err := w.history(ctx, w.runID)
	if err != nil {
		return err
	}
	if len(events) != 8 || events[4].GetActivityTaskScheduledEventAttributes().GetActivityId() != "a" || events[7].GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED {
		return fmt.Errorf("unexpected forced history: %v", events)
	}
	started := &historypb.ActivityTaskStartedEventAttributes{ScheduledEventId: 5, Attempt: attempt, Identity: "force", LastFailure: lastFailure}
	completed := &historypb.ActivityTaskCompletedEventAttributes{ScheduledEventId: 5, StartedEventId: events[5].GetEventId(), Identity: "force", Result: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("forced")}}}}
	if !proto.Equal(events[5].GetActivityTaskStartedEventAttributes(), started) || !proto.Equal(events[6].GetActivityTaskCompletedEventAttributes(), completed) {
		return fmt.Errorf("unexpected fabricated start or completion: %v %v", events[5], events[6])
	}
	return nil
}
