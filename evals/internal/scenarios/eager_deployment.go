package scenarios

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	dep "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func deploymentEager(ctx context.Context, e *Env, mode string, replace func(context.Context, string) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	svc := e.Client.WorkflowService()
	ns, err := svc.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: e.Namespace})
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	q := &tq.TaskQueue{Name: mode + "-" + uuid.NewString(), Kind: enums.TASK_QUEUE_KIND_NORMAL}
	options := &deployment.WorkerDeploymentOptions{DeploymentName: mode, BuildId: "blue", WorkerVersioningMode: enums.WORKER_VERSIONING_MODE_VERSIONED}
	behavior := enums.VERSIONING_BEHAVIOR_PINNED
	if strings.HasPrefix(mode, "eager-auto") {
		behavior = enums.VERSIONING_BEHAVIOR_AUTO_UPGRADE
	}
	now := timestamppb.Now()
	version := &deployment.WorkerDeploymentVersion{DeploymentName: mode, BuildId: options.BuildId}
	routing := &deployment.RoutingConfig{RevisionNumber: 1, CurrentDeploymentVersion: version, CurrentVersionChangedTime: now}
	data := &dep.WorkerDeploymentVersionData{RevisionNumber: 1, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, UpdateTime: now}
	result, err := matching.NewMatchingServiceClient(conn).SyncDeploymentUserData(ctx, &matching.SyncDeploymentUserDataRequest{
		NamespaceId:         ns.GetNamespaceInfo().GetId(),
		TaskQueue:           q.Name,
		DeploymentName:      mode,
		TaskQueueTypes:      []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY},
		UpdateRoutingConfig: routing,
		UpsertVersionsData:  map[string]*dep.WorkerDeploymentVersionData{options.BuildId: data},
	})
	if err != nil || result.GetVersion() <= 0 {
		return fmt.Errorf("deployment routing %v: %v", result, err)
	}
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: q.Name}, mode)
	if err != nil {
		return err
	}
	identity := mode
	workflowTask := func(commands []*command.Command) (*wf.RespondWorkflowTaskCompletedResponse, error) {
		poll, err := svc.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: e.Namespace, TaskQueue: q, Identity: identity, DeploymentOptions: options})
		if err != nil {
			return nil, err
		}
		if err := e.isFirstDelivery(run, poll.GetWorkflowExecution(), poll.GetAttempt()); err != nil {
			return nil, err
		}
		return svc.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: e.Namespace, Identity: identity, TaskToken: poll.TaskToken, DeploymentOptions: options, VersioningBehavior: behavior, Commands: commands,
		})
	}
	handoff := strings.HasSuffix(mode, "-replace")
	rollout := handoff || strings.HasSuffix(mode, "-rollout")
	if rollout {
		identity = mode + "-initial"
		if _, err := workflowTask(nil); err != nil {
			return fmt.Errorf("initial blue workflow task: %w", err)
		}
		identity = mode
		changed := timestamppb.Now()
		green := &deployment.WorkerDeploymentVersion{DeploymentName: mode, BuildId: "green"}
		versions := map[string]*dep.WorkerDeploymentVersionData{
			"blue":  {RevisionNumber: 2, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, UpdateTime: changed},
			"green": {RevisionNumber: 2, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, UpdateTime: changed},
		}
		updated, err := matching.NewMatchingServiceClient(conn).SyncDeploymentUserData(ctx, &matching.SyncDeploymentUserDataRequest{
			NamespaceId:         ns.GetNamespaceInfo().GetId(),
			TaskQueue:           q.Name,
			DeploymentName:      mode,
			TaskQueueTypes:      []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY},
			UpdateRoutingConfig: &deployment.RoutingConfig{RevisionNumber: 2, CurrentDeploymentVersion: green, CurrentVersionChangedTime: changed},
			UpsertVersionsData:  versions,
		})
		if err != nil || updated.GetVersion() <= result.GetVersion() {
			return fmt.Errorf("change current to green: %v %v", updated, err)
		}
		if behavior == enums.VERSIONING_BEHAVIOR_AUTO_UPGRADE {
			options.BuildId = "green"
		}
		if handoff {
			if err := replace(ctx, mode); err != nil {
				return fmt.Errorf("replace history: %w", err)
			}
		}
		if err := e.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "after-change", nil); err != nil {
			return err
		}
		if os.Getenv("EVALS_SCENARIO") == "history_wft_routing" && behavior == enums.VERSIONING_BEHAVIOR_PINNED {
			if err := rejectPinnedMove(ctx, e, run, ns.GetNamespaceInfo().GetId(), q, mode); err != nil {
				return err
			}
		}
	}
	ids := []string{"inline", "queued"}
	var commands []*command.Command
	for _, id := range ids {
		a := &command.ScheduleActivityTaskCommandAttributes{ActivityId: id, ActivityType: &common.ActivityType{Name: mode}, TaskQueue: q, RequestEagerExecution: id == "inline" || strings.HasSuffix(mode, "-partial"), StartToCloseTimeout: durationpb.New(time.Minute)}
		commands = append(commands, &command.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}})
	}
	response, err := workflowTask(commands)
	if err != nil || len(response.GetActivityTasks()) != 1 || response.ActivityTasks[0].ActivityId != "inline" {
		return fmt.Errorf("%s grants=%d error=%v", mode, len(response.GetActivityTasks()), err)
	}
	worker := mode + "-poller"
	queued, err := svc.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: e.Namespace, TaskQueue: q, Identity: worker, DeploymentOptions: options})
	if err != nil || queued.GetActivityId() != "queued" {
		return fmt.Errorf("%s queued=%q error=%v", mode, queued.GetActivityId(), err)
	}
	for i, a := range []*wf.PollActivityTaskQueueResponse{response.ActivityTasks[0], queued} {
		if err := e.isFirstDelivery(run, a.WorkflowExecution, a.Attempt); err != nil {
			return err
		}
		if _, err := svc.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: e.Namespace, Identity: []string{mode, worker}[i], TaskToken: a.TaskToken, DeploymentOptions: options}); err != nil {
			return err
		}
	}
	finish := &command.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}}
	if _, err := workflowTask([]*command.Command{finish}); err != nil {
		return err
	}
	if err := run.Get(ctx, nil); err != nil {
		return err
	}
	if rollout {
		events, err := (resetWorkflow{env: e, id: run.GetID()}).history(ctx, run.GetRunID())
		if err != nil {
			return err
		}
		count := 0
		for _, event := range events {
			if a := event.GetWorkflowTaskCompletedEventAttributes(); a != nil {
				worker, build := mode, options.BuildId
				if count == 0 {
					worker, build = mode+"-initial", "blue"
				}
				v := a.GetDeploymentVersion()
				if a.Identity != worker || v.GetDeploymentName() != mode || v.GetBuildId() != build || a.VersioningBehavior != behavior {
					return fmt.Errorf("%s workflow event %d identity=%q deployment=%v behavior=%v", mode, event.EventId, a.Identity, v, a.VersioningBehavior)
				}
				fmt.Printf("%s workflow event=%d worker=%s build=%s\n", mode, event.EventId, worker, build)
				count++
			}
		}
		if count != 3 {
			return fmt.Errorf("%s workflow completions=%d", mode, count)
		}
	}
	return verifyEagerDestination(ctx, e, run, q.Name, mode, worker, ids)
}
