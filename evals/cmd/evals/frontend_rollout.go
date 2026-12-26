package main

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	schedule "go.temporal.io/api/schedule/v1"
	queue "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func frontendRollout(ctx context.Context, env *scenarios.Env) error {
	const fleet, taskQueue, workflowType, sid = "report-fleet", "report-traffic", "ReportTraffic", "report-trigger"
	service := env.Client.WorkflowService()
	ns := env.Namespace
	wait := func(label string, probe func() error) error {
		deadline := time.Now().Add(30 * time.Second)
		for {
			err := probe()
			if err == nil {
				return nil
			}
			if ctx.Err() != nil || time.Now().After(deadline) {
				return fmt.Errorf("%s: %w", label, err)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	for _, build := range []string{"blue", "green"} {
		identity := "report-sdk-" + build
		poller := worker.New(env.Client, taskQueue, worker.Options{
			Identity: identity,
			DeploymentOptions: worker.DeploymentOptions{
				UseVersioning: true, Version: worker.WorkerDeploymentVersion{DeploymentName: fleet, BuildID: build},
				DefaultVersioningBehavior: workflow.VersioningBehaviorPinned,
			},
		})
		poller.RegisterWorkflowWithOptions(func(workflow.Context) (string, error) { return identity, nil }, workflow.RegisterOptions{Name: workflowType})
		if err := poller.Start(); err != nil {
			return err
		}
		defer poller.Stop()
		if err := wait("register "+build, func() error {
			response, err := service.DescribeWorkerDeploymentVersion(ctx, &wf.DescribeWorkerDeploymentVersionRequest{
				Namespace: ns, DeploymentVersion: &deployment.WorkerDeploymentVersion{DeploymentName: fleet, BuildId: build},
			})
			if err != nil {
				return err
			}
			if len(response.GetWorkerDeploymentVersionInfo().GetTaskQueueInfos()) == 0 {
				return fmt.Errorf("no queues for %s", build)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	describe := func() (*wf.DescribeWorkerDeploymentResponse, error) {
		return service.DescribeWorkerDeployment(ctx, &wf.DescribeWorkerDeploymentRequest{Namespace: ns, DeploymentName: fleet})
	}
	route := func(current, ramp string) error {
		before, err := describe()
		if err != nil {
			return err
		}
		var token []byte
		var percentage float32
		if ramp == "" {
			updated, err := service.SetWorkerDeploymentCurrentVersion(ctx, &wf.SetWorkerDeploymentCurrentVersionRequest{
				Namespace: ns, DeploymentName: fleet, BuildId: current, ConflictToken: before.ConflictToken, Identity: "report-control",
			})
			if err != nil {
				return fmt.Errorf("promote %s: %w", current, err)
			}
			token = updated.ConflictToken
		} else {
			percentage = 100
			updated, err := service.SetWorkerDeploymentRampingVersion(ctx, &wf.SetWorkerDeploymentRampingVersionRequest{
				Namespace: ns, DeploymentName: fleet, BuildId: ramp, Percentage: percentage, ConflictToken: before.ConflictToken, Identity: "report-control",
			})
			if err != nil {
				return fmt.Errorf("ramp %s: %w", ramp, err)
			}
			token = updated.ConflictToken
		}
		if len(token) == 0 || bytes.Equal(token, before.ConflictToken) {
			return fmt.Errorf("routing did not advance conflict token")
		}
		return wait("route readback", func() error {
			after, err := describe()
			if err != nil {
				return err
			}
			config := after.GetWorkerDeploymentInfo().GetRoutingConfig()
			if config.GetCurrentDeploymentVersion().GetBuildId() != current || config.GetRampingDeploymentVersion().GetBuildId() != ramp || config.GetRampingVersionPercentage() != percentage || !bytes.Equal(token, after.ConflictToken) {
				return fmt.Errorf("unexpected routing %v", config)
			}
			fmt.Printf("REPORT current=%s ramp=%q percentage=%.0f\n", current, ramp, percentage)
			return nil
		})
	}
	if err := route("blue", ""); err != nil {
		return err
	}
	_, err := service.CreateSchedule(ctx, &wf.CreateScheduleRequest{
		Namespace: ns, ScheduleId: sid, RequestId: uuid.NewString(),
		Schedule: &schedule.Schedule{
			Spec:  &schedule.ScheduleSpec{Interval: []*schedule.IntervalSpec{{Interval: durationpb.New(time.Hour)}}, StartTime: timestamppb.New(time.Now().Add(24 * time.Hour))},
			State: &schedule.ScheduleState{Paused: true, Notes: "ready"},
			Action: &schedule.ScheduleAction{Action: &schedule.ScheduleAction_StartWorkflow{StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
				WorkflowId: "report-run", WorkflowType: &common.WorkflowType{Name: workflowType}, TaskQueue: &queue.TaskQueue{Name: taskQueue},
			}}},
		},
	})
	if err != nil {
		return fmt.Errorf("create schedule: %w", err)
	}
	patch := func(change *schedule.SchedulePatch) error {
		_, err := service.PatchSchedule(ctx, &wf.PatchScheduleRequest{Namespace: ns, ScheduleId: sid, RequestId: uuid.NewString(), Patch: change})
		return err
	}
	read := func() (*wf.DescribeScheduleResponse, error) {
		return service.DescribeSchedule(ctx, &wf.DescribeScheduleRequest{Namespace: ns, ScheduleId: sid})
	}
	pause := func(paused bool, note string) error {
		change := &schedule.SchedulePatch{Unpause: note}
		if paused {
			change = &schedule.SchedulePatch{Pause: note}
		}
		if err := patch(change); err != nil {
			return err
		}
		return wait(note, func() error {
			response, err := read()
			if err != nil {
				return err
			}
			state := response.GetSchedule().GetState()
			if state.GetPaused() != paused || state.GetNotes() != note {
				return fmt.Errorf("state %v", state)
			}
			fmt.Printf("REPORT paused=%t note=%s\n", paused, note)
			return nil
		})
	}
	verify := func(execution *common.WorkflowExecution, build string) error {
		var result string
		if err := env.Client.GetWorkflow(ctx, execution.WorkflowId, execution.RunId).Get(ctx, &result); err != nil {
			return err
		}
		desc, err := service.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: execution})
		if err != nil {
			return err
		}
		info := desc.GetWorkflowExecutionInfo()
		version := info.GetVersioningInfo().GetDeploymentVersion()
		if info.GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED || version.GetDeploymentName() != fleet || version.GetBuildId() != build || result != "report-sdk-"+build {
			return fmt.Errorf("expected %s, got %s version=%v status=%v", build, result, version, info.GetStatus())
		}
		history, err := service.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution})
		if err != nil {
			return err
		}
		events := history.GetHistory().GetEvents()
		if len(events) != 5 || events[3].GetWorkflowTaskCompletedEventAttributes().GetIdentity() != result || events[4].GetWorkflowExecutionCompletedEventAttributes() == nil {
			return fmt.Errorf("unexpected task completion for %s: %v", result, events)
		}
		fmt.Printf("REPORT completed=%s identity=%s events=%d\n", build, result, len(events))
		return nil
	}
	seen := map[string]bool{}
	trigger := func(build string) error {
		if err := patch(&schedule.SchedulePatch{TriggerImmediately: &schedule.TriggerImmediatelyRequest{}}); err != nil {
			return err
		}
		var execution *common.WorkflowExecution
		if err := wait("trigger "+build, func() error {
			response, err := read()
			if err != nil {
				return err
			}
			for _, action := range response.GetInfo().GetRecentActions() {
				run := action.GetStartWorkflowResult()
				if run.GetRunId() != "" && !seen[run.RunId] {
					execution = run
					return nil
				}
			}
			return fmt.Errorf("missing scheduled run")
		}); err != nil {
			return err
		}
		seen[execution.RunId] = true
		return verify(execution, build)
	}
	if err := pause(false, "blue-live"); err != nil {
		return err
	}
	if err := trigger("blue"); err != nil {
		return err
	}
	if err := pause(true, "hold"); err != nil {
		return err
	}
	if err := route("blue", "green"); err != nil {
		return err
	}
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "report-ramp", TaskQueue: taskQueue}, workflowType)
	if err != nil {
		return err
	}
	if err := verify(&common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}, "green"); err != nil {
		return err
	}
	if err := route("green", ""); err != nil {
		return err
	}
	if err := pause(false, "green-live"); err != nil {
		return err
	}
	if err := trigger("green"); err != nil {
		return err
	}
	if err := pause(true, "done"); err != nil {
		return err
	}
	final, err := read()
	if err != nil || len(final.GetInfo().GetRecentActions()) != 2 || final.GetInfo().GetActionCount() != 2 {
		return fmt.Errorf("expected two schedule actions: %v %v", final, err)
	}
	_, err = service.DeleteSchedule(ctx, &wf.DeleteScheduleRequest{Namespace: ns, ScheduleId: sid})
	return err
}
