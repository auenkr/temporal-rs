package main

import (
	"context"
	"fmt"
	"time"

	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Use describe-populated.yaml so legacy root status and aggregate stats cover the same tasks.
func populatedQueue(ctx context.Context, ns, owner string, goAPI, rustAPI wf.WorkflowServiceClient) error {
	r := smokeStartRequest(ns)
	r.WorkflowExecutionTimeout = durationpb.New(4 * time.Minute)
	r.WorkflowTaskTimeout = durationpb.New(time.Minute)
	start, err := goAPI.StartWorkflowExecution(ctx, r)
	if err != nil {
		return err
	}
	ex := &common.WorkflowExecution{WorkflowId: r.WorkflowId, RunId: start.RunId}
	check := func(kind enums.TaskQueueType, backlog int64, identity string) error {
		limit, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		for _, peer := range []struct {
			name string
			api  wf.WorkflowServiceClient
		}{{"go", goAPI}, {"rust", rustAPI}} {
			for _, mode := range []enums.DescribeTaskQueueMode{0, 1} {
				req := &wf.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: r.TaskQueue, TaskQueueType: kind, ApiMode: mode,
					IncludeTaskQueueStatus: true, ReportStats: true, ReportPollers: true}
				if err := awaitQueueView(limit, peer.api, req, backlog, identity); err != nil {
					return fmt.Errorf("frontend=%s type=%d mode=%d expected backlog=%d identity=%q: %w", peer.name, kind, mode, backlog, identity, err)
				}
				fmt.Printf("Populated queue matching=%s frontend=%s type=%d mode=%d backlog=%d identity=%q\n", owner, peer.name, kind, mode, backlog, identity)
			}
		}
		return nil
	}
	const workflow = enums.TASK_QUEUE_TYPE_WORKFLOW
	const activity = enums.TASK_QUEUE_TYPE_ACTIVITY
	poll := &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: r.TaskQueue, Identity: "private-workflow"}
	if err := check(workflow, 1, ""); err != nil {
		return err
	}
	w, err := rustAPI.PollWorkflowTaskQueue(ctx, poll)
	if err != nil || !proto.Equal(w.GetWorkflowExecution(), ex) {
		return fmt.Errorf("workflow pickup %v: %v", w.GetWorkflowExecution(), err)
	}
	a := &cmd.ScheduleActivityTaskCommandAttributes{ActivityId: "probe", ActivityType: &common.ActivityType{Name: "probe"}, TaskQueue: r.TaskQueue, StartToCloseTimeout: durationpb.New(time.Minute)}
	_, err = rustAPI.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: w.TaskToken, Commands: []*cmd.Command{{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}}}})
	if err != nil {
		return err
	}
	if err := check(workflow, 0, poll.Identity); err != nil {
		return err
	}
	if err := check(activity, 1, ""); err != nil {
		return err
	}
	ap := &wf.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: r.TaskQueue, Identity: "private-activity"}
	task, err := goAPI.PollActivityTaskQueue(ctx, ap)
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), ex) || task.GetActivityId() != a.ActivityId || task.GetAttempt() != 1 {
		return fmt.Errorf("activity pickup %v attempt=%d: %v", task.GetWorkflowExecution(), task.GetAttempt(), err)
	}
	if err := check(activity, 0, ap.Identity); err != nil {
		return err
	}
	if _, err := goAPI.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: ns, TaskToken: task.TaskToken}); err != nil {
		return err
	}
	if err := check(workflow, 1, poll.Identity); err != nil {
		return err
	}
	last, err := rustAPI.PollWorkflowTaskQueue(ctx, poll)
	if err != nil || !proto.Equal(last.GetWorkflowExecution(), ex) || last.GetStartedEventId() <= w.GetStartedEventId() {
		return fmt.Errorf("final workflow pickup %v: %v", last.GetWorkflowExecution(), err)
	}
	_, err = rustAPI.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: last.TaskToken, Commands: []*cmd.Command{{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}}})
	if err != nil {
		return err
	}
	return check(workflow, 0, poll.Identity)
}

func awaitQueueView(ctx context.Context, api wf.WorkflowServiceClient, req *wf.DescribeTaskQueueRequest, backlog int64, identity string) error {
	for {
		res, err := api.DescribeTaskQueue(ctx, req)
		if err != nil {
			return err
		}
		stats, pollers := res.GetStats(), res.GetPollers()
		statusOK := res.GetTaskQueueStatus() != nil && res.GetTaskQueueStatus().GetBacklogCountHint() == backlog
		if req.ApiMode == 1 {
			info := res.GetVersionsInfo()[""].GetTypesInfo()[int32(req.TaskQueueType)]
			stats, pollers, statusOK = info.GetStats(), info.GetPollers(), true
		}
		pollersOK := len(pollers) == 0 && identity == "" || len(pollers) == 1 && identity != "" && pollers[0].GetIdentity() == identity
		if statusOK && stats != nil && stats.GetApproximateBacklogCount() == backlog && pollersOK {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("queue view did not converge: %v", res)
		case <-time.After(500 * time.Millisecond):
		}
	}
}
