package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	activitypb "go.temporal.io/api/activity/v1"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

var HistoryActivityDuration = Scenario{Name: "history_activity_duration", Once: true, Run: runActivityDuration}

type durationProbe struct {
	expirationProbe
	updated time.Duration
	token   []byte
	stamp   int32
}

const durationRetryDelay = 4 * time.Minute

func runActivityDuration(ctx context.Context, env *Env) error {
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	var probes []*durationProbe
	for _, owner := range []string{"original", "takeover"} {
		for _, extend := range []bool{true, false} {
			before, after := 7*time.Minute, 150*time.Second
			if extend {
				before, after = after, before
			}
			probe := &durationProbe{updated: after}
			probe.budget, probe.maximum, probe.label = before, 3, fmt.Sprintf("%s-extend-%t", owner, extend)
			probe.resetWorkflow = resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "duration-" + uuid.NewString()}
			if err := probe.updateRunning(ctx); err != nil {
				return fmt.Errorf("%s: %w", probe.label, err)
			}
			probes = append(probes, probe)
		}
	}
	for _, takeover := range []bool{false, true} {
		pending := probes[:2]
		if takeover {
			if err := probes[2].swapHistory(ctx, cluster.Go); err != nil {
				return err
			}
			for _, probe := range probes[:2] {
				if err := probe.checkAdmission(ctx, true); err != nil {
					return err
				}
			}
			pending = probes[2:]
			for _, probe := range pending {
				if err := probe.checkDuration(ctx, "reloaded"); err != nil {
					return err
				}
			}
		}
		for _, probe := range pending {
			if err := probe.failUpdatedActivity(ctx, takeover); err != nil {
				return err
			}
		}
	}
	return nil
}

func (probe *durationProbe) failUpdatedActivity(ctx context.Context, takeover bool) error {
	probe.input = &failurepb.Failure{Message: probe.label, FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
		ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "retryable"},
	}}
	_, err := probe.env.Client.WorkflowService().RespondActivityTaskFailed(ctx, &ws.RespondActivityTaskFailedRequest{
		Namespace: probe.env.Namespace, TaskToken: probe.token, Identity: "expiry-worker", Failure: probe.input,
	})
	if err != nil {
		return fmt.Errorf("%s failure: %w", probe.label, err)
	}
	return probe.checkAdmission(ctx, takeover)
}

func (probe *durationProbe) updateRunning(ctx context.Context) error {
	run, err := probe.env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: probe.id, TaskQueue: probe.queue}, "duration-update")
	if err != nil {
		return err
	}
	probe.runID = run.GetRunID()
	schedule := &commandpb.ScheduleActivityTaskCommandAttributes{
		ActivityId: "expiry", ActivityType: &commonpb.ActivityType{Name: "expiry"}, TaskQueue: &taskqueuepb.TaskQueue{Name: probe.queue},
		ScheduleToCloseTimeout: durationpb.New(probe.budget), ScheduleToStartTimeout: durationpb.New(time.Minute), StartToCloseTimeout: durationpb.New(2 * time.Minute),
		RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(durationRetryDelay), MaximumInterval: durationpb.New(durationRetryDelay), MaximumAttempts: probe.maximum},
	}
	if probe.unpolled {
		schedule.ScheduleToStartTimeout = durationpb.New(20 * time.Second)
		schedule.StartToCloseTimeout = durationpb.New(25 * time.Second)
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
	if err := probe.checkDuration(ctx, "before"); err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	response, err := history.NewHistoryServiceClient(conn).UpdateActivityOptions(ctx, &history.UpdateActivityOptionsRequest{
		NamespaceId: probe.namespaceID, UpdateRequest: &ws.UpdateActivityOptionsRequest{
			Namespace: probe.env.Namespace, Execution: probe.execution(probe.runID), Activity: &ws.UpdateActivityOptionsRequest_Id{Id: "expiry"},
			ActivityOptions: &activitypb.ActivityOptions{ScheduleToCloseTimeout: durationpb.New(probe.updated)},
			UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"schedule_to_close_timeout"}},
		},
	})
	if err != nil || response.GetActivityOptions().GetScheduleToCloseTimeout().AsDuration() != probe.updated {
		return fmt.Errorf("unexpected update: %v, %v", response, err)
	}
	return probe.checkDuration(ctx, "updated")
}

func (probe *durationProbe) checkDuration(ctx context.Context, stage string) error {
	response, err := probe.expirationState(ctx)
	if err != nil {
		return err
	}
	state := response.GetDatabaseMutableState()
	activity := state.GetActivityInfos()[5]
	first := activity.GetFirstScheduledTime().AsTime()
	want := probe.updated
	if stage == "before" {
		probe.first, probe.stamp, want = first, activity.GetStamp()+1, probe.budget
	}
	if state.GetNextEventId() != 6 || len(state.GetActivityInfos()) != 1 || activity.GetActivityId() != "expiry" || !first.Equal(probe.first) ||
		!activity.GetRetryExpirationTime().AsTime().Equal(first.Add(probe.budget)) || activity.GetScheduleToCloseTimeout().AsDuration() != want ||
		activity.GetRetryMaximumAttempts() != probe.maximum || activity.GetRetryInitialInterval().AsDuration() != durationRetryDelay ||
		(stage != "before" && activity.GetStamp() != probe.stamp) {
		return fmt.Errorf("%s %s: unexpected duration state %v", probe.label, stage, activity)
	}
	if stage == "retry" {
		retry := activity.GetScheduledTime().AsTime()
		if activity.GetAttempt() != 2 || activity.GetStartedEventId() != common.EmptyEventID || !proto.Equal(activity.GetRetryLastFailure(), probe.input) ||
			!retry.After(first.Add(probe.updated)) || !retry.Before(first.Add(probe.budget)) || (!probe.retry.IsZero() && !retry.Equal(probe.retry)) {
			return fmt.Errorf("%s: unexpected admitted retry %v", probe.label, activity)
		}
		probe.retry = retry
	} else if activity.GetAttempt() != 1 || activity.GetStartedEventId() == common.EmptyEventID || !activity.GetScheduledTime().AsTime().Equal(first) {
		return fmt.Errorf("%s %s: expected running first attempt %v", probe.label, stage, activity)
	}
	fmt.Printf("failure limit duration=%s stage=%s current=%s expiration=%s attempt=%d\n", probe.label, stage, want, probe.budget, activity.GetAttempt())
	return nil
}

func (probe *durationProbe) checkAdmission(ctx context.Context, takeover bool) error {
	if probe.updated < probe.budget {
		return probe.checkDuration(ctx, "retry")
	}
	response, err := probe.expirationState(ctx)
	if err != nil {
		return err
	}
	if activity := response.GetDatabaseMutableState().GetActivityInfos()[5]; activity != nil {
		return fmt.Errorf("%s: extension unexpectedly admitted a retry: %v", probe.label, activity)
	}
	return probe.checkExpired(ctx, takeover)
}
