package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	common "go.temporal.io/api/common/v1"
	compute "go.temporal.io/api/compute/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	schedule "go.temporal.io/api/schedule/v1"
	sdk "go.temporal.io/api/sdk/v1"
	queue "go.temporal.io/api/taskqueue/v1"
	workflow "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func frontendConfig(ctx context.Context, env *scenarios.Env) error {
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := wf.NewWorkflowServiceClient(conn)
	ns := env.Namespace
	const identity, fleet = "config-client", "config-fleet"
	var mismatch error
	check := func(label string, want codes.Code, err error) {
		if status.Code(err) != want && mismatch == nil {
			mismatch = fmt.Errorf("%s expected %s, got %v", label, want, err)
		}
		fmt.Printf("REPORT %s %s %q\n", label, status.Code(err), status.Convert(err).Message())
	}
	_, err = service.DescribeDeployment(ctx, &wf.DescribeDeploymentRequest{Namespace: ns})
	check("deprecated-describe", codes.Unimplemented, err)
	_, err = service.GetCurrentDeployment(ctx, &wf.GetCurrentDeploymentRequest{Namespace: ns})
	check("deprecated-current", codes.Unimplemented, err)
	_, err = service.GetDeploymentReachability(ctx, &wf.GetDeploymentReachabilityRequest{Namespace: ns})
	check("deprecated-reachability", codes.Unimplemented, err)
	_, err = service.SetCurrentDeployment(ctx, &wf.SetCurrentDeploymentRequest{Namespace: ns})
	check("deprecated-set", codes.Unimplemented, err)
	_, err = service.ListDeployments(ctx, &wf.ListDeploymentsRequest{Namespace: ns})
	check("deprecated-list", codes.Unimplemented, err)
	_, err = service.FetchWorkerConfig(ctx, &wf.FetchWorkerConfigRequest{Namespace: ns})
	check("disabled-fetch", codes.Unimplemented, err)
	_, err = service.UpdateWorkerConfig(ctx, &wf.UpdateWorkerConfigRequest{Namespace: ns})
	check("missing-config", codes.InvalidArgument, err)
	_, err = service.UpdateWorkerConfig(ctx, &wf.UpdateWorkerConfigRequest{Namespace: ns, WorkerConfig: &sdk.WorkerConfig{}})
	check("disabled-update", codes.Unimplemented, err)
	_, err = service.ListTaskQueuePartitions(ctx, &wf.ListTaskQueuePartitionsRequest{Namespace: ns})
	check("missing-queue", codes.InvalidArgument, err)
	_, err = service.ResetStickyTaskQueue(ctx, &wf.ResetStickyTaskQueueRequest{Namespace: ns})
	check("missing-execution", codes.InvalidArgument, err)
	_, err = service.SetWorkerDeploymentManager(ctx, &wf.SetWorkerDeploymentManagerRequest{Namespace: ns, DeploymentName: fleet})
	check("missing-manager-identity", codes.InvalidArgument, err)
	_, err = service.CreateWorkerDeploymentVersion(ctx, &wf.CreateWorkerDeploymentVersionRequest{Namespace: ns})
	check("missing-deployment", codes.InvalidArgument, err)
	_, err = service.UpdateWorkerDeploymentVersionMetadata(ctx, &wf.UpdateWorkerDeploymentVersionMetadataRequest{Namespace: ns})
	check("missing-metadata", codes.InvalidArgument, err)
	_, err = service.ValidateWorkerDeploymentVersionComputeConfig(ctx, &wf.ValidateWorkerDeploymentVersionComputeConfigRequest{Namespace: ns})
	check("empty-compute", codes.InvalidArgument, err)
	_, err = service.UpdateWorkerDeploymentVersionComputeConfig(ctx, &wf.UpdateWorkerDeploymentVersionComputeConfigRequest{Namespace: ns, DeploymentVersion: &deployment.WorkerDeploymentVersion{DeploymentName: fleet}})
	check("missing-build", codes.InvalidArgument, err)
	_, err = service.UpdateSchedule(ctx, &wf.UpdateScheduleRequest{Namespace: ns, ScheduleId: "bad", Schedule: &schedule.Schedule{Action: &schedule.ScheduleAction{Action: &schedule.ScheduleAction_StartWorkflow{StartWorkflow: &workflow.NewWorkflowExecutionInfo{WorkflowId: "bad"}}}}})
	check("missing-type", codes.InvalidArgument, err)
	queueRef := &queue.TaskQueue{Name: "config-queue"}
	update := &wf.UpdateTaskQueueConfigRequest{Namespace: ns, Identity: identity, TaskQueue: queueRef.Name, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW,
		UpdateQueueRateLimit: &wf.UpdateTaskQueueConfigRequest_RateLimitUpdate{RateLimit: &queue.RateLimit{RequestsPerSecond: 17}, Reason: "config-proof"}}
	_, err = service.UpdateTaskQueueConfig(ctx, update)
	check("workflow-rate", codes.InvalidArgument, err)
	update.TaskQueueType = enums.TASK_QUEUE_TYPE_ACTIVITY
	updated, err := service.UpdateTaskQueueConfig(ctx, update)
	limit := updated.GetConfig().GetQueueRateLimit()
	if err != nil || limit.GetRateLimit().GetRequestsPerSecond() != 17 || limit.GetMetadata().GetReason() != "config-proof" || limit.GetMetadata().GetUpdateIdentity() != identity {
		return fmt.Errorf("activity rate: %v %v", updated, err)
	}
	parts, err := service.ListTaskQueuePartitions(ctx, &wf.ListTaskQueuePartitionsRequest{Namespace: ns, TaskQueue: queueRef})
	if err != nil || len(parts.GetActivityTaskQueuePartitions()) != 1 || len(parts.GetWorkflowTaskQueuePartitions()) != 1 {
		return fmt.Errorf("partitions: %v %v", parts, err)
	}
	kind := &common.WorkflowType{Name: "ConfigProof"}
	start, err := service.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{Namespace: ns, WorkflowId: "sticky-proof", TaskQueue: queueRef, WorkflowType: kind, RequestId: "start-proof"})
	if err != nil {
		return err
	}
	execution := &common.WorkflowExecution{WorkflowId: "sticky-proof", RunId: start.RunId}
	if _, err := service.ResetStickyTaskQueue(ctx, &wf.ResetStickyTaskQueueRequest{Namespace: ns, Execution: execution}); err != nil {
		return err
	}
	if _, err := service.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: execution}); err != nil {
		return err
	}
	fmt.Println("REPORT activity-rate=17 partitions=1/1 reset=OK")
	const sid = "config-schedule"
	spec := &schedule.Schedule{
		Spec:  &schedule.ScheduleSpec{Interval: []*schedule.IntervalSpec{{Interval: durationpb.New(time.Hour)}}},
		State: &schedule.ScheduleState{Paused: true, Notes: "initial"},
		Action: &schedule.ScheduleAction{Action: &schedule.ScheduleAction_StartWorkflow{StartWorkflow: &workflow.NewWorkflowExecutionInfo{
			WorkflowId: "config-action", WorkflowType: kind, TaskQueue: queueRef,
		}}},
	}
	created, err := service.CreateSchedule(ctx, &wf.CreateScheduleRequest{Namespace: ns, ScheduleId: sid, Schedule: spec, RequestId: "create-proof"})
	if err != nil {
		return err
	}
	spec.State.Notes = "updated"
	_, err = service.UpdateSchedule(ctx, &wf.UpdateScheduleRequest{Namespace: ns, ScheduleId: sid, Schedule: spec, ConflictToken: created.ConflictToken, RequestId: "update-proof"})
	if err != nil {
		return err
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		desc, err := service.DescribeSchedule(ctx, &wf.DescribeScheduleRequest{Namespace: ns, ScheduleId: sid})
		if err != nil {
			return err
		}
		list, err := service.ListSchedules(ctx, &wf.ListSchedulesRequest{Namespace: ns})
		if err != nil {
			return err
		}
		count, err := service.CountSchedules(ctx, &wf.CountSchedulesRequest{Namespace: ns})
		if err != nil {
			return err
		}
		if desc.GetSchedule().GetState().GetNotes() == "updated" && count.Count == 1 && len(list.Schedules) == 1 && list.Schedules[0].ScheduleId == sid {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("schedule readback: %v %v %v", desc, list, count)
		}
		time.Sleep(500 * time.Millisecond)
	}
	if _, err := service.DeleteSchedule(ctx, &wf.DeleteScheduleRequest{Namespace: ns, ScheduleId: sid}); err != nil {
		return err
	}
	fmt.Println("REPORT schedule=updated listed=1 counted=1 deleted=OK")
	_, err = service.CreateWorkerDeployment(ctx, &wf.CreateWorkerDeploymentRequest{Namespace: ns, DeploymentName: fleet, Identity: identity, RequestId: "create-fleet"})
	if err != nil {
		return err
	}
	_, err = service.SetWorkerDeploymentManager(ctx, &wf.SetWorkerDeploymentManagerRequest{Namespace: ns, DeploymentName: fleet, Identity: identity, NewManagerIdentity: &wf.SetWorkerDeploymentManagerRequest_Self{Self: true}})
	if err != nil {
		return fmt.Errorf("manager: %w", err)
	}
	info, err := service.DescribeWorkerDeployment(ctx, &wf.DescribeWorkerDeploymentRequest{Namespace: ns, DeploymentName: fleet})
	if err != nil || info.GetWorkerDeploymentInfo().GetManagerIdentity() != identity {
		return fmt.Errorf("manager readback: %v %v", info, err)
	}
	version := &deployment.WorkerDeploymentVersion{DeploymentName: fleet, BuildId: "v1"}
	data, err := os.ReadFile(os.Getenv("CONFIG_PROVIDER"))
	if err != nil {
		return err
	}
	provider := &compute.ComputeProvider{}
	if err := proto.Unmarshal(data, provider); err != nil {
		return err
	}
	initial := &compute.ComputeConfig{ScalingGroups: map[string]*compute.ComputeConfigScalingGroup{"proof": {
		Provider: provider, Scaler: &compute.ComputeScaler{Type: "no-sync"}, TaskQueueTypes: []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW},
	}}}
	proposal := &wf.ValidateWorkerDeploymentVersionComputeConfigRequest{Namespace: ns, DeploymentVersion: version, Identity: identity,
		ComputeConfigScalingGroups: map[string]*compute.ComputeConfigScalingGroupUpdate{"proof": {ScalingGroup: initial.ScalingGroups["proof"]}}}
	_, err = service.ValidateWorkerDeploymentVersionComputeConfig(ctx, proposal)
	if err != nil {
		list, listErr := service.ListWorkflowExecutions(ctx, &wf.ListWorkflowExecutionsRequest{Namespace: ns, Query: "TemporalNamespaceDivision = 'TemporalWorkerControllerInstance'"})
		fmt.Printf("controller list: %v %v\n", list, listErr)
		for _, item := range list.GetExecutions() {
			page, historyErr := service.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: item.Execution})
			fmt.Printf("controller history: %v\n", historyErr)
			for _, event := range page.GetHistory().GetEvents() {
				fmt.Printf("controller event: %v\n", event)
			}
		}
		return fmt.Errorf("new controller: %w", err)
	}
	fmt.Println("REPORT new-controller=validated")
	_, err = service.CreateWorkerDeploymentVersion(ctx, &wf.CreateWorkerDeploymentVersionRequest{Namespace: ns, DeploymentVersion: version, Identity: identity, RequestId: "create-version", ComputeConfig: initial})
	if err != nil {
		return fmt.Errorf("version: %w", err)
	}
	_, err = service.UpdateWorkerDeploymentVersionMetadata(ctx, &wf.UpdateWorkerDeploymentVersionMetadataRequest{Namespace: ns, DeploymentVersion: version, UpsertEntries: map[string]*common.Payload{"proof": {Data: []byte("value")}}})
	if err != nil {
		return fmt.Errorf("metadata: %w", err)
	}
	desc, err := service.DescribeWorkerDeploymentVersion(ctx, &wf.DescribeWorkerDeploymentVersionRequest{Namespace: ns, DeploymentVersion: version})
	if err != nil || string(desc.GetWorkerDeploymentVersionInfo().GetMetadata().GetEntries()["proof"].GetData()) != "value" {
		return fmt.Errorf("metadata readback: %v %v", desc, err)
	}
	group := &compute.ComputeConfigScalingGroup{Provider: provider, Scaler: &compute.ComputeScaler{Type: "no-sync"}, TaskQueueTypes: []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_ACTIVITY}}
	groups := map[string]*compute.ComputeConfigScalingGroupUpdate{"proof": {
		ScalingGroup: &compute.ComputeConfigScalingGroup{TaskQueueTypes: group.TaskQueueTypes},
		UpdateMask:   &fieldmaskpb.FieldMask{Paths: []string{"task_queue_types"}},
	}}
	_, err = service.ValidateWorkerDeploymentVersionComputeConfig(ctx, &wf.ValidateWorkerDeploymentVersionComputeConfigRequest{Namespace: ns, DeploymentVersion: version, Identity: identity, ComputeConfigScalingGroups: groups})
	if err != nil {
		return fmt.Errorf("validate compute: %w", err)
	}
	getVersion := &wf.DescribeWorkerDeploymentVersionRequest{Namespace: ns, DeploymentVersion: version}
	desc, err = service.DescribeWorkerDeploymentVersion(ctx, getVersion)
	if err != nil || !proto.Equal(desc.GetWorkerDeploymentVersionInfo().GetComputeConfig(), initial) {
		return fmt.Errorf("validation side effect: %v %v", desc, err)
	}
	_, err = service.UpdateWorkerDeploymentVersionComputeConfig(ctx, &wf.UpdateWorkerDeploymentVersionComputeConfigRequest{Namespace: ns, DeploymentVersion: version, Identity: identity, RequestId: "compute-proof", ComputeConfigScalingGroups: groups})
	if err != nil {
		return fmt.Errorf("update compute: %w", err)
	}
	deadline = time.Now().Add(15 * time.Second)
	for {
		desc, err = service.DescribeWorkerDeploymentVersion(ctx, getVersion)
		if err != nil {
			return err
		}
		config := desc.GetWorkerDeploymentVersionInfo().GetComputeConfig()
		if proto.Equal(config, &compute.ComputeConfig{ScalingGroups: map[string]*compute.ComputeConfigScalingGroup{"proof": group}}) {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("compute readback: %v", config)
		}
		time.Sleep(500 * time.Millisecond)
	}
	fmt.Printf("REPORT compute=%s validated=clean applied=activity\n", provider.GetType())
	_, err = service.DeleteWorkerDeploymentVersion(ctx, &wf.DeleteWorkerDeploymentVersionRequest{Namespace: ns, DeploymentVersion: version, SkipDrainage: true, Identity: identity})
	if err != nil {
		return fmt.Errorf("delete version: %w", err)
	}
	_, err = service.DeleteWorkerDeployment(ctx, &wf.DeleteWorkerDeploymentRequest{Namespace: ns, DeploymentName: fleet, Identity: identity})
	if err != nil {
		return fmt.Errorf("delete deployment: %w", err)
	}
	fmt.Println("REPORT manager=config-client metadata=value deleted=version,fleet")
	return mismatch
}
