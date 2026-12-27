package main

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	schedule "go.temporal.io/api/schedule/v1"
	queue "go.temporal.io/api/taskqueue/v1"
	worker "go.temporal.io/api/worker/v1"
	workflow "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func frontendReporting(ctx context.Context, env *scenarios.Env) error {
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := wf.NewWorkflowServiceClient(conn)
	const ns = "reporting-enabled"
	_, err = client.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	if err != nil {
		return err
	}
	record := func(label string, message proto.Message) error {
		data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(message)
		if err == nil {
			fmt.Printf("REPORT %s %x\n", label, data)
		}
		return err
	}
	var unexpected error
	reject := func(label string, err error) {
		if err == nil {
			unexpected = fmt.Errorf("unexpected success: %s", label)
			return
		}
		expected := codes.InvalidArgument
		if strings.HasPrefix(label, "disabled-") {
			expected = codes.PermissionDenied
		} else if label == "worker-missing" {
			expected = codes.NotFound
		}
		if status.Code(err) != expected {
			unexpected = fmt.Errorf("%s: expected %s: %w", label, expected, err)
		}
		detail := status.Convert(err).Proto()
		if label == "schedule-invalid-time" {
			detail.Message = strings.Join(strings.Fields(detail.Message), " ")
		}
		fmt.Printf("REPORT %s %s %q\n", label, status.Code(err), detail.Message)
		if err := record(label+"-status", detail); err != nil {
			unexpected = err
		}
	}
	_, err = client.GetWorkerTaskReachability(ctx, &wf.GetWorkerTaskReachabilityRequest{Namespace: env.Namespace, BuildIds: []string{"v1"}})
	reject("disabled-reachability", err)
	_, err = client.GetWorkerBuildIdCompatibility(ctx, &wf.GetWorkerBuildIdCompatibilityRequest{Namespace: env.Namespace, TaskQueue: "sets"})
	reject("disabled-sets", err)
	_, err = client.GetWorkerVersioningRules(ctx, &wf.GetWorkerVersioningRulesRequest{Namespace: env.Namespace, TaskQueue: "rules"})
	reject("disabled-rules", err)
	_, err = client.GetWorkerTaskReachability(ctx, &wf.GetWorkerTaskReachabilityRequest{Namespace: ns, BuildIds: []string{""}})
	reject("unversioned-without-queue", err)
	_, err = client.UpdateWorkerBuildIdCompatibility(ctx, &wf.UpdateWorkerBuildIdCompatibilityRequest{
		Namespace: ns, TaskQueue: "sets", Operation: &wf.UpdateWorkerBuildIdCompatibilityRequest_AddNewBuildIdInNewDefaultSet{AddNewBuildIdInNewDefaultSet: "v1"},
	})
	if err != nil {
		return fmt.Errorf("add build: %w", err)
	}
	sets, err := client.GetWorkerBuildIdCompatibility(ctx, &wf.GetWorkerBuildIdCompatibilityRequest{Namespace: ns, TaskQueue: "sets"})
	if err != nil || len(sets.GetMajorVersionSets()) != 1 {
		return fmt.Errorf("version sets: %v %v", sets, err)
	}
	if err := record("sets", sets); err != nil {
		return err
	}
	reachable, err := client.GetWorkerTaskReachability(ctx, &wf.GetWorkerTaskReachabilityRequest{Namespace: ns, BuildIds: []string{"v1"}, TaskQueues: []string{"sets"}})
	if err != nil || len(reachable.GetBuildIdReachability()) != 1 {
		return fmt.Errorf("reachability: %v %v", reachable, err)
	}
	if err := record("reachability", reachable); err != nil {
		return err
	}
	get := &wf.GetWorkerVersioningRulesRequest{Namespace: ns, TaskQueue: "rules"}
	initial, err := client.GetWorkerVersioningRules(ctx, get)
	if err != nil {
		return err
	}
	rule := &queue.BuildIdAssignmentRule{TargetBuildId: "v2"}
	insert := &wf.UpdateWorkerVersioningRulesRequest{Namespace: ns, TaskQueue: "rules", ConflictToken: initial.ConflictToken,
		Operation: &wf.UpdateWorkerVersioningRulesRequest_InsertAssignmentRule{InsertAssignmentRule: &wf.UpdateWorkerVersioningRulesRequest_InsertBuildIdAssignmentRule{Rule: rule}}}
	updated, err := client.UpdateWorkerVersioningRules(ctx, insert)
	if err != nil {
		return err
	}
	rules, err := client.GetWorkerVersioningRules(ctx, get)
	if err != nil || len(rules.GetAssignmentRules()) != 1 || len(updated.GetAssignmentRules()) != 1 ||
		!proto.Equal(rules.AssignmentRules[0], updated.AssignmentRules[0]) || rules.AssignmentRules[0].GetRule().GetTargetBuildId() != rule.TargetBuildId ||
		rules.AssignmentRules[0].GetRule().GetPercentageRamp().GetRampPercentage() != 100 ||
		!bytes.Equal(updated.ConflictToken, rules.ConflictToken) || bytes.Equal(initial.ConflictToken, rules.ConflictToken) {
		return fmt.Errorf("rule readback: %v %v", rules, err)
	}
	if err := record("assignment", rules.AssignmentRules[0].Rule); err != nil {
		return err
	}
	state, err := deploymentSmoke(ctx, client, ns)
	if err != nil {
		return fmt.Errorf("deployment: %w", err)
	}
	if err := record("deployment-version", state.version.WorkerDeploymentVersionInfo.DeploymentVersion); err != nil {
		return err
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		page, err := client.ListWorkerDeployments(ctx, &wf.ListWorkerDeploymentsRequest{Namespace: ns, PageSize: 10})
		if err != nil {
			return err
		}
		if len(page.WorkerDeployments) == 1 && page.WorkerDeployments[0].Name == "evals-deployment" {
			fmt.Printf("REPORT deployment-list %s\n", page.WorkerDeployments[0].Name)
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("deployment not visible: %v", page)
		}
		time.Sleep(500 * time.Millisecond)
	}
	_, err = client.SetWorkerDeploymentRampingVersion(ctx, &wf.SetWorkerDeploymentRampingVersionRequest{Namespace: ns, DeploymentName: "evals-deployment", Percentage: 101})
	reject("invalid-ramp", err)
	_, err = client.CreateWorkerDeployment(ctx, &wf.CreateWorkerDeploymentRequest{Namespace: ns})
	reject("missing-deployment-name", err)
	_, err = client.CreateSchedule(ctx, &wf.CreateScheduleRequest{
		Namespace: ns, ScheduleId: "hourly", RequestId: "create-hourly",
		Schedule: &schedule.Schedule{
			Spec:  &schedule.ScheduleSpec{Interval: []*schedule.IntervalSpec{{Interval: durationpb.New(time.Hour)}}},
			State: &schedule.ScheduleState{Paused: true, Notes: "paused"},
			Action: &schedule.ScheduleAction{Action: &schedule.ScheduleAction_StartWorkflow{StartWorkflow: &workflow.NewWorkflowExecutionInfo{
				WorkflowId: "scheduled", WorkflowType: &common.WorkflowType{Name: "hourly"}, TaskQueue: &queue.TaskQueue{Name: "reports"},
			}}},
		},
	})
	if err != nil {
		return fmt.Errorf("schedule: %w", err)
	}
	description, err := client.DescribeSchedule(ctx, &wf.DescribeScheduleRequest{Namespace: ns, ScheduleId: "hourly"})
	if err != nil || !description.GetSchedule().GetState().GetPaused() || len(description.GetConflictToken()) == 0 {
		return fmt.Errorf("schedule readback: %v %v", description, err)
	}
	if err := record("schedule", description.Schedule); err != nil {
		return err
	}
	window := &wf.ListScheduleMatchingTimesRequest{Namespace: ns, ScheduleId: "hourly", StartTime: &timestamppb.Timestamp{Seconds: 1800000001}, EndTime: &timestamppb.Timestamp{Seconds: 1800010801}}
	times, err := client.ListScheduleMatchingTimes(ctx, window)
	if err != nil || len(times.GetStartTime()) != 3 {
		return fmt.Errorf("matching times: %v %v", times, err)
	}
	if err := record("matching-times", times); err != nil {
		return err
	}
	window.StartTime.Nanos = -1
	_, err = client.ListScheduleMatchingTimes(ctx, window)
	reject("schedule-invalid-time", err)
	_, err = client.PatchSchedule(ctx, &wf.PatchScheduleRequest{Namespace: ns, ScheduleId: "hourly"})
	reject("missing-patch", err)
	_, err = client.RecordWorkerHeartbeat(ctx, &wf.RecordWorkerHeartbeatRequest{Namespace: ns, WorkerHeartbeat: []*worker.WorkerHeartbeat{
		{WorkerInstanceKey: "second", TaskQueue: "reports"}, {WorkerInstanceKey: "first", TaskQueue: "reports", TotalStickyCacheHit: 9}, {WorkerInstanceKey: "third", TaskQueue: "other"},
	}})
	if err != nil {
		return err
	}
	const query = "TaskQueue = 'reports'"
	count, err := client.CountWorkers(ctx, &wf.CountWorkersRequest{Namespace: ns, Query: query})
	if err != nil || count.GetCount() != 2 {
		return fmt.Errorf("count: %v %v", count, err)
	}
	list := &wf.ListWorkersRequest{Namespace: ns, Query: query, PageSize: 1}
	for index, key := range []string{"first", "second"} {
		page, err := client.ListWorkers(ctx, list)
		if err != nil || len(page.GetWorkers()) != 1 || page.Workers[0].WorkerInstanceKey != key || (len(page.NextPageToken) > 0) != (index == 0) {
			return fmt.Errorf("page %d: %v %v", index, page, err)
		}
		if err := record("worker-"+key, page); err != nil {
			return err
		}
		list.NextPageToken = page.NextPageToken
	}
	list.NextPageToken = []byte("bad")
	_, err = client.ListWorkers(ctx, list)
	reject("worker-token", err)
	detail, err := client.DescribeWorker(ctx, &wf.DescribeWorkerRequest{Namespace: ns, WorkerInstanceKey: "first"})
	if err != nil || detail.GetWorkerInfo().GetWorkerHeartbeat().GetTotalStickyCacheHit() != 9 {
		return fmt.Errorf("worker detail: %v %v", detail, err)
	}
	if err := record("worker-detail", detail); err != nil {
		return err
	}
	_, err = client.DescribeWorker(ctx, &wf.DescribeWorkerRequest{Namespace: ns, WorkerInstanceKey: "missing"})
	reject("worker-missing", err)
	if unexpected != nil {
		return unexpected
	}
	return reportingPolls(ctx, client, env.Namespace)
}

// Keep all three polls inside the reporting window. Require empty normal
// completions, then cancel a separate Nexus call only after registration.
func reportingPolls(ctx context.Context, client wf.WorkflowServiceClient, ns string) error {
	q := &queue.TaskQueue{Name: "reporting-empty"}
	for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY, enums.TASK_QUEUE_TYPE_NEXUS} {
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		var reply proto.Message
		var err error
		switch kind {
		case enums.TASK_QUEUE_TYPE_WORKFLOW:
			reply, err = client.PollWorkflowTaskQueue(call, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: q, Identity: q.Name})
		case enums.TASK_QUEUE_TYPE_ACTIVITY:
			reply, err = client.PollActivityTaskQueue(call, &wf.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: q, Identity: q.Name})
		case enums.TASK_QUEUE_TYPE_NEXUS:
			reply, err = client.PollNexusTaskQueue(call, &wf.PollNexusTaskQueueRequest{Namespace: ns, TaskQueue: q, Identity: q.Name})
		}
		cancel()
		if err != nil || proto.Size(reply) != 0 {
			return fmt.Errorf("empty %v poll: %v %v", kind, reply, err)
		}
		fmt.Printf("REPORT empty poll %v OK\n", kind)
	}
	q = &queue.TaskQueue{Name: "reporting-cancel"}
	call, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := client.PollNexusTaskQueue(call, &wf.PollNexusTaskQueueRequest{Namespace: ns, TaskQueue: q, Identity: q.Name})
		done <- err
	}()
	for {
		r, err := client.DescribeTaskQueue(call, &wf.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: q, TaskQueueType: enums.TASK_QUEUE_TYPE_NEXUS})
		if err != nil {
			return err
		}
		for _, p := range r.Pollers {
			if p.Identity == q.Name {
				cancel()
				if err := <-done; status.Code(err) != codes.Canceled {
					return fmt.Errorf("cancel registered Nexus poll: %v", err)
				}
				fmt.Println("REPORT registered Nexus poll Canceled")
				return nil
			}
		}
		select {
		case err := <-done:
			return fmt.Errorf("Nexus poll ended before registration: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}
