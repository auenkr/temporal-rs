package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	dep "go.temporal.io/server/api/deployment/v1"
	details "go.temporal.io/server/api/errordetails/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	queue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var HistoryActivityRouting = Scenario{Name: "history_activity_routing", Once: true, Run: historyActivityRouting}

func historyActivityRouting(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := desc.GetNamespaceInfo().GetId()
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	mc, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer mc.Close()
	modes := []string{"modern", "legacy", "equal", "ahead", "current"}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_ramp" {
		modes = []string{"ramp-zero", "ramp-half-green", "ramp-half-blue", "ramp-full"}
	}
	for _, mode := range modes {
		if err := activityRoutingRound(ctx, env, ns, mode, hs.NewHistoryServiceClient(conn), matching.NewMatchingServiceClient(mc)); err != nil {
			return fmt.Errorf("%s: %w", mode, err)
		}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_activity_ramp" {
		return nil
	}
	for _, mode := range []string{"eager-pinned-rollout", "eager-auto-rollout"} {
		if err := deploymentEager(ctx, env, mode, nil); err != nil {
			return fmt.Errorf("%s: %w", mode, err)
		}
	}
	return nil
}

func activityRoutingRound(ctx context.Context, env *Env, ns, mode string, h hs.HistoryServiceClient, m matching.MatchingServiceClient) error {
	id := uuid.NewString()
	ramp := strings.HasPrefix(mode, "ramp-")
	if ramp {
		id = activityRampID(mode)
	}
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowTaskTimeout: time.Minute}, waitWorkflow)
	if err != nil {
		return err
	}
	w := resetWorkflow{env: env, namespaceID: ns, id: id, queue: id}
	q := &tq.TaskQueue{Name: "activity-" + id, Kind: enums.TASK_QUEUE_KIND_NORMAL}
	if ramp {
		q.Name = id
	}
	attr := &cmd.ScheduleActivityTaskCommandAttributes{
		ActivityId: "a", ActivityType: &common.ActivityType{Name: "routing"}, TaskQueue: q,
		StartToCloseTimeout: durationpb.New(time.Minute), RetryPolicy: &common.RetryPolicy{MaximumAttempts: 1},
	}
	if err := w.sendCommands(ctx, run.GetRunID(), &cmd.Command{
		CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes:  &cmd.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: attr},
	}); err != nil {
		return err
	}
	ex := w.execution(run.GetRunID())
	read := func() (*pb.ActivityInfo, repairRow, error) {
		result, err := h.DescribeMutableState(ctx, &hs.DescribeMutableStateRequest{NamespaceId: ns, Execution: ex})
		ai := result.GetDatabaseMutableState().GetActivityInfos()[5]
		if err != nil || ai.GetActivityId() != "a" {
			return nil, repairRow{}, fmt.Errorf("missing scheduled activity: %v", err)
		}
		row, err := readRepair(ctx, ns, run)
		return ai, row, err
	}
	initial, before, err := read()
	if err != nil || before.next != 6 || initial.StartedEventId != 0 {
		return fmt.Errorf("bad initial state: %v", err)
	}
	opts := &deployment.WorkerDeploymentOptions{DeploymentName: "routing", BuildId: "blue", WorkerVersioningMode: enums.WORKER_VERSIONING_MODE_VERSIONED}
	if mode == "ramp-zero" || mode == "ramp-half-green" {
		opts.BuildId = "green"
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: env.Namespace, TaskQueue: q, Identity: mode, DeploymentOptions: opts}
	req := &hs.RecordActivityTaskStartedRequest{
		NamespaceId: ns, WorkflowExecution: ex, ScheduledEventId: 5, RequestId: uuid.NewString(), Stamp: initial.Stamp, PollRequest: poll, TaskDispatchRevisionNumber: 7,
	}
	const transition = "activity start attempted during deployment transition"
	reject := func(code codes.Code, msg string, changed bool) error {
		_, err := h.RecordActivityTaskStarted(ctx, req)
		s := status.Convert(err)
		if s.Code() != code || s.Message() != msg {
			return fmt.Errorf("want %s %q got %v", code, msg, err)
		}
		if code == codes.FailedPrecondition {
			if len(s.Details()) != 1 {
				return fmt.Errorf("expected typed rejection: %v", s.Details())
			}
			_, obsolete := s.Details()[0].(*details.ObsoleteMatchingTaskFailure)
			_, moving := s.Details()[0].(*details.ActivityStartDuringTransitionFailure)
			if (msg == transition && !moving) || (msg != transition && !obsolete) {
				return fmt.Errorf("unexpected detail %T", s.Details()[0])
			}
		}
		ai, row, err := read()
		if err != nil || !proto.Equal(initial, ai) {
			return fmt.Errorf("rejection changed activity: %v %v", ai, err)
		}
		if changed {
			v := row.info.GetVersioningInfo()
			target := v.GetVersionTransition().GetDeploymentVersion()
			if row.version != before.version+1 || row.next != 7 || row.info.WorkflowTaskScheduledEventId != 6 || target.GetDeploymentName() != "routing" || target.GetBuildId() != opts.BuildId || v.GetRevisionNumber() != req.TaskDispatchRevisionNumber {
				return fmt.Errorf("transition next=%d version=%d routing=%v", row.next, row.version, v)
			}
			before = row
		} else if row.version != before.version || row.next != before.next || !proto.Equal(row.info, before.info) {
			return fmt.Errorf("rejection changed execution")
		}
		return nil
	}
	if mode == "modern" {
		req.Stamp++
		if err := reject(codes.FailedPrecondition, fmt.Sprintf("Activity task rejected; stamp has changed. Id: a,: type: routing, current stamp: %d", initial.Stamp), false); err != nil {
			return err
		}
		req.Stamp = initial.Stamp
		req.VersionDirective = &queue.TaskVersionDirective{Behavior: enums.VERSIONING_BEHAVIOR_PINNED}
		opts.BuildId = ""
		if err := reject(codes.InvalidArgument, "versioned worker must have build id", false); err != nil {
			return err
		}
		opts.BuildId = "blue"
		if err := reject(codes.FailedPrecondition, "task was scheduled when workflow had versioning behavior Pinned, now it has versioning behavior Unspecified.", false); err != nil {
			return err
		}
		req.ScheduledDeployment = &deployment.Deployment{SeriesName: "routing", BuildId: "old"}
		req.VersionDirective = &queue.TaskVersionDirective{DeploymentVersion: &dep.WorkerDeploymentVersion{DeploymentName: "routing", BuildId: "red"}}
		for _, build := range []string{"red", "old"} {
			if err := reject(codes.FailedPrecondition, "task was scheduled when workflow was on build "+build+", now it is on build .", false); err != nil {
				return err
			}
			req.VersionDirective = nil
		}
		req.ScheduledDeployment = nil
	} else if mode == "legacy" {
		poll.DeploymentOptions = nil
		poll.WorkerVersionCapabilities = &common.WorkerVersionCapabilities{UseVersioning: true, DeploymentSeriesName: "routing", BuildId: "blue"}
	} else {
		build := "green"
		if mode == "current" {
			build = "blue"
		}
		now := timestamppb.Now()
		version := &deployment.WorkerDeploymentVersion{DeploymentName: "routing", BuildId: build}
		data := &dep.WorkerDeploymentVersionData{RevisionNumber: 7, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, UpdateTime: now}
		routing := &deployment.RoutingConfig{RevisionNumber: 7, CurrentDeploymentVersion: version, CurrentVersionChangedTime: now}
		versions := map[string]*dep.WorkerDeploymentVersionData{build: data}
		types := []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW}
		if ramp {
			routing.RampingDeploymentVersion = &deployment.WorkerDeploymentVersion{DeploymentName: "routing", BuildId: "blue"}
			routing.RampingVersionChangedTime = now
			routing.RampingVersionPercentageChangedTime = now
			routing.RampingVersionPercentage = 50
			if mode == "ramp-zero" {
				routing.RampingVersionPercentage = 0
			} else if mode == "ramp-full" {
				routing.RampingVersionPercentage = 100
			}
			versions["blue"] = &dep.WorkerDeploymentVersionData{RevisionNumber: 7, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING, UpdateTime: now}
			types = append(types, enums.TASK_QUEUE_TYPE_ACTIVITY)
		}
		synced, err := m.SyncDeploymentUserData(ctx, &matching.SyncDeploymentUserDataRequest{
			NamespaceId: ns, TaskQueue: id, DeploymentName: "routing", TaskQueueTypes: types,
			UpdateRoutingConfig: routing,
			UpsertVersionsData:  versions,
		})
		if err != nil || synced.GetVersion() <= 0 {
			return fmt.Errorf("workflow queue data: %v", err)
		}
		if mode == "ahead" {
			req.TaskDispatchRevisionNumber++
		}
		if mode != "equal" {
			if err := reject(codes.FailedPrecondition, transition, true); err != nil {
				return err
			}
			req.ScheduledDeployment = &deployment.Deployment{SeriesName: "routing", BuildId: opts.BuildId}
			if err := reject(codes.FailedPrecondition, transition, false); err != nil {
				return err
			}
			if ramp {
				return finishActivityRamp(ctx, env, run, h, req)
			}
			fmt.Printf("activity routing=%s transition=blue revision=%d pending=6 replay=unchanged\n", mode, req.TaskDispatchRevisionNumber)
			return nil
		}
	}
	start, err := h.RecordActivityTaskStarted(ctx, req)
	if err != nil || start.GetAttempt() != 1 || start.GetScheduledEvent().GetEventId() != 5 || start.GetClock() == nil {
		return fmt.Errorf("start: %v %v", start, err)
	}
	ai, row, err := read()
	v := ai.GetLastDeploymentVersion()
	if err != nil || ai.GetRequestId() != req.RequestId || ai.GetStartedIdentity() != mode || ai.GetStartedEventId() == 0 || v.GetDeploymentName() != "routing" || v.GetBuildId() != "blue" || ai.GetLastWorkerDeploymentVersion() != "routing.blue" || !proto.Equal(ai.GetStartedClock(), start.Clock) || row.info.GetVersioningInfo().GetVersionTransition() != nil {
		return fmt.Errorf("invalid persisted start: %v %v", ai, err)
	}
	req.Stamp++
	req.VersionDirective = &queue.TaskVersionDirective{Behavior: enums.VERSIONING_BEHAVIOR_PINNED}
	poll.Identity = "ignored"
	replay, err := h.RecordActivityTaskStarted(ctx, req)
	if err != nil || !proto.Equal(start.GetStartedTime(), replay.GetStartedTime()) || !proto.Equal(start.Clock, replay.GetClock()) || replay.GetAttempt() != 1 {
		return fmt.Errorf("replay: %v %v", replay, err)
	}
	again, after, err := read()
	fmt.Printf("activity replay=%s versions=%d/%d transitions=%d/%d activityEqual=%t next=%d/%d\n", mode, row.version, after.version, row.info.GetStateTransitionCount(), after.info.GetStateTransitionCount(), proto.Equal(again, ai), row.next, after.next)
	if err != nil || after.next != row.next || after.version != row.version+1 || after.info.GetStateTransitionCount() != row.info.GetStateTransitionCount()+1 || !proto.Equal(again, ai) || !proto.Equal(after.info.GetVersioningInfo(), row.info.GetVersioningInfo()) {
		return fmt.Errorf("replay mutated state: %v %v", again, err)
	}
	fmt.Printf("activity routing=%s worker=%s deployment=routing.blue replay=original-start versions=%d/%d\n", mode, ai.StartedIdentity, row.version, after.version)
	return nil
}
