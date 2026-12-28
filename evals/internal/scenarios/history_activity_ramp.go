package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/dgryski/go-farm"
	cmd "go.temporal.io/api/command/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	hs "go.temporal.io/server/api/historyservice/v1"
	token "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var HistoryActivityRamp = Scenario{Name: "history_activity_ramp", Once: true, Run: historyActivityRouting}

// Pin both owners to identical IDs. Pick the opposite half at the endpoints
// so a mistakenly fixed 50% ramp cannot pass the zero and full controls.
func activityRampID(mode string) string {
	for n := 0; ; n++ {
		id := fmt.Sprintf("routing-%s-%d", mode, n)
		if (farm.Fingerprint32([]byte(id)) <= 1<<31) == (mode == "ramp-half-blue" || mode == "ramp-zero") {
			return id
		}
	}
}

func finishActivityRamp(ctx context.Context, env *Env, run client.WorkflowRun, h hs.HistoryServiceClient, req *hs.RecordActivityTaskStartedRequest) error {
	ctx, cancel := context.WithTimeout(ctx, 35*time.Second)
	defer cancel()
	api := env.Client.WorkflowService()
	poll := req.PollRequest
	opts := poll.DeploymentOptions
	mode := poll.Identity
	worker := mode + "-workflow"
	workflowTask := func(scheduled int64, finish bool) error {
		task, err := api.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{
			Namespace: env.Namespace, Identity: worker, DeploymentOptions: opts,
			TaskQueue: &tq.TaskQueue{Name: run.GetID(), Kind: enums.TASK_QUEUE_KIND_NORMAL},
		})
		if err != nil || task.GetStartedEventId() != scheduled+1 || task.GetWorkflowExecution().GetRunId() != run.GetRunID() || task.GetAttempt() != 1 {
			return fmt.Errorf("workflow poll schedule=%d got start=%d: %v", scheduled, task.GetStartedEventId(), err)
		}
		complete := &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace, Identity: worker, TaskToken: task.TaskToken, DeploymentOptions: opts, VersioningBehavior: enums.VERSIONING_BEHAVIOR_AUTO_UPGRADE,
		}
		if finish {
			complete.Commands = []*cmd.Command{{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}}
		}
		_, err = api.RespondWorkflowTaskCompleted(ctx, complete)
		return err
	}
	if err := workflowTask(6, false); err != nil {
		return fmt.Errorf("transition: %w", err)
	}
	read := &hs.DescribeMutableStateRequest{NamespaceId: req.NamespaceId, Execution: req.WorkflowExecution}
	state, err := h.DescribeMutableState(ctx, read)
	db := state.GetDatabaseMutableState()
	ai := db.GetActivityInfos()[5]
	v := db.GetExecutionInfo().GetVersioningInfo()
	if err != nil || db.GetNextEventId() != 9 || ai.GetActivityId() != "a" || ai.GetStamp() != req.Stamp+1 || ai.GetStartedEventId() != 0 || v.GetVersionTransition() != nil || v.GetBehavior() != enums.VERSIONING_BEHAVIOR_AUTO_UPGRADE || v.GetDeploymentVersion().GetBuildId() != opts.BuildId || v.GetDeploymentVersion().GetDeploymentName() != opts.DeploymentName {
		return fmt.Errorf("post-transition next=%d activity=%v version=%v: %v", db.GetNextEventId(), ai, v, err)
	}
	before, err := readRepair(ctx, req.NamespaceId, run)
	if err != nil {
		return err
	}
	_, err = h.RecordActivityTaskStarted(ctx, req)
	want := fmt.Sprintf("Activity task rejected; stamp has changed. Id: a,: type: routing, current stamp: %d", ai.Stamp)
	if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != want {
		return fmt.Errorf("stale stamp rejection: %v", err)
	}
	after, err := readRepair(ctx, req.NamespaceId, run)
	if err != nil || before.version != after.version || after.next != before.next || !proto.Equal(before.info, after.info) {
		return fmt.Errorf("obsolete pickup changed execution: %v", err)
	}
	pickup, err := api.PollActivityTaskQueue(ctx, poll)
	var t token.Task
	if err != nil || pickup.GetActivityId() != "a" || pickup.GetAttempt() != 1 || pickup.GetWorkflowExecution().GetRunId() != run.GetRunID() || proto.Unmarshal(pickup.GetTaskToken(), &t) != nil || t.GetScheduledEventId() != 5 || t.GetRunId() != run.GetRunID() || t.GetClock() == nil {
		return fmt.Errorf("activity poll: %v %v", pickup, err)
	}
	state, err = h.DescribeMutableState(ctx, read)
	started := state.GetDatabaseMutableState().GetActivityInfos()[5]
	if err != nil || started.GetStamp() != ai.Stamp || started.GetStartedIdentity() != mode || started.GetStartedEventId() == 0 || !proto.Equal(started.GetStartedClock(), t.GetClock()) || !proto.Equal(started.GetLastDeploymentVersion(), v.GetDeploymentVersion()) {
		return fmt.Errorf("persisted pickup: %v %v", started, err)
	}
	_, err = api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, TaskToken: pickup.TaskToken, Identity: mode, DeploymentOptions: opts})
	if err != nil {
		return err
	}
	if err := workflowTask(11, true); err != nil {
		return err
	}
	events, err := (resetWorkflow{env: env, id: run.GetID()}).history(ctx, run.GetRunID())
	if err != nil || len(events) != 14 || events[13].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 13 {
		return fmt.Errorf("terminal history count=%d: %v", len(events), err)
	}
	for _, index := range []int{7, 12} {
		a := events[index].GetWorkflowTaskCompletedEventAttributes()
		if a.GetIdentity() != worker || a.GetStartedEventId() != int64(index) || !proto.Equal(a.GetDeploymentVersion(), v.GetDeploymentVersion()) {
			return fmt.Errorf("unexpected workflow completion %v", a)
		}
	}
	start := events[8].GetActivityTaskStartedEventAttributes()
	end := events[9].GetActivityTaskCompletedEventAttributes()
	if start.GetScheduledEventId() != 5 || start.GetAttempt() != 1 || start.GetIdentity() != mode || end.GetScheduledEventId() != 5 || end.GetStartedEventId() != 9 || end.GetIdentity() != mode {
		return fmt.Errorf("unexpected activity events %v %v", start, end)
	}
	fmt.Printf("ramp mode=%s id=%s build=%s stamp=%d old=obsolete start=9 completion=10 terminal=14\n", mode, run.GetID(), opts.BuildId, ai.Stamp)
	return nil
}
