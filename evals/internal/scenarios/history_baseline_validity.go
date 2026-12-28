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
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Exercise the workflow-backed lifecycle inside the original owner's historyConn window.
func baselineActivityValidity(ctx context.Context, env *Env, nsid string, h history.HistoryServiceClient) error {
	api := env.Client.WorkflowService()
	check := func(stage string, req *history.IsActivityTaskValidRequest, valid bool, code codes.Code, message string) error {
		resp, err := h.IsActivityTaskValid(ctx, req)
		s := status.Convert(err)
		if s.Code() != code || s.Message() != message || resp.GetIsValid() != valid || (resp != nil) != (code == codes.OK) {
			return fmt.Errorf("%s response=%v error=%v, want %v %v %q", stage, resp, err, valid, code, message)
		}
		fmt.Printf("IsActivityTaskValid %s %s valid=%t\n", stage, code, resp.GetIsValid())
		return nil
	}
	stamps := func(stage string, req *history.IsActivityTaskValidRequest) error {
		stamp := req.Stamp
		for _, delta := range []int32{0, -1, 1, 0} {
			req.Stamp = stamp + delta
			if err := check(fmt.Sprintf("%s/stamp%+d", stage, delta), req, delta == 0, codes.OK, ""); err != nil {
				return err
			}
		}
		return nil
	}
	if err := check("empty-namespace", &history.IsActivityTaskValidRequest{}, false, codes.InvalidArgument, "Namespace not set on request."); err != nil {
		return err
	}
	queue := "validity-" + uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "validity")
	if err != nil {
		return err
	}
	w := pausedWorkflow{resetWorkflow: resetWorkflow{env: env, namespaceID: nsid, id: run.GetID(), queue: queue}, runID: run.GetRunID()}
	schedule := &commandpb.ScheduleActivityTaskCommandAttributes{
		ActivityId: "a", ActivityType: &commonpb.ActivityType{Name: "activity"}, TaskQueue: &taskqueuepb.TaskQueue{Name: queue},
		StartToCloseTimeout: durationpb.New(time.Minute), RetryPolicy: &commonpb.RetryPolicy{MaximumAttempts: 1},
	}
	if err := w.sendCommands(ctx, w.runID, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes:  &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: schedule},
	}); err != nil {
		return err
	}
	read := &history.DescribeMutableStateRequest{NamespaceId: nsid, Execution: w.execution(w.runID)}
	before, err := h.DescribeMutableState(ctx, read)
	ai := before.GetDatabaseMutableState().GetActivityInfos()[5]
	if err != nil || ai == nil || ai.GetActivityId() != "a" || ai.GetStartedEventId() != 0 {
		return fmt.Errorf("scheduled activity missing: %v", err)
	}
	req := &history.IsActivityTaskValidRequest{NamespaceId: nsid, Execution: read.Execution, ScheduledEventId: 5, Stamp: ai.Stamp}
	if err := stamps("workflow", req); err != nil {
		return err
	}
	req.ScheduledEventId++
	if err := check("workflow/missing", req, false, codes.OK, ""); err != nil {
		return err
	}
	req.ScheduledEventId--
	after, err := h.DescribeMutableState(ctx, read)
	if err != nil || !proto.Equal(before.GetDatabaseMutableState(), after.GetDatabaseMutableState()) {
		return fmt.Errorf("workflow state changed during validation: %v", err)
	}
	task, err := w.pollActivity(ctx)
	if err != nil {
		return err
	}
	complete := func(task *wf.PollActivityTaskQueueResponse) error {
		_, err := api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, TaskToken: task.GetTaskToken(), Identity: "validity"})
		return err
	}
	if err := check("workflow/started", req, false, codes.OK, ""); err != nil {
		return err
	}
	if err := complete(task); err != nil {
		return err
	}
	if err := check("workflow/completed", req, false, codes.OK, ""); err != nil {
		return err
	}
	if err := w.completeTask(ctx, w.runID, true); err != nil {
		return err
	}
	if err := check("workflow/closed", req, false, codes.NotFound, "workflow execution already completed"); err != nil {
		return err
	}
	return nil
}
