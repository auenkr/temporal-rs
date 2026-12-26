package main

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/dgryski/go-farm"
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
		hold := func(ctx workflow.Context) (string, error) {
			var release bool
			workflow.GetSignalChannel(ctx, "release").Receive(ctx, &release)
			return identity, nil
		}
		poller.RegisterWorkflowWithOptions(hold, workflow.RegisterOptions{Name: "HoldPinned", VersioningBehavior: workflow.VersioningBehaviorPinned})
		poller.RegisterWorkflowWithOptions(hold, workflow.RegisterOptions{Name: "HoldAuto", VersioningBehavior: workflow.VersioningBehaviorAutoUpgrade})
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
	route := func(current, ramp string, percentage float32) error {
		before, err := describe()
		if err != nil {
			return err
		}
		var token []byte
		if ramp == "" {
			updated, err := service.SetWorkerDeploymentCurrentVersion(ctx, &wf.SetWorkerDeploymentCurrentVersionRequest{
				Namespace: ns, DeploymentName: fleet, BuildId: current, ConflictToken: before.ConflictToken, Identity: "report-control",
			})
			if err != nil {
				return fmt.Errorf("promote %s: %w", current, err)
			}
			token = updated.ConflictToken
		} else {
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
			fmt.Printf("REPORT current=%s ramp=%q percentage=%g\n", current, ramp, percentage)
			return nil
		})
	}
	if err := route("blue", "", 0); err != nil {
		return err
	}
	_, err := service.CreateSchedule(ctx, &wf.CreateScheduleRequest{
		Namespace: ns, ScheduleId: sid, RequestId: uuid.NewString(),
		Schedule: &schedule.Schedule{
			Spec:  &schedule.ScheduleSpec{Interval: []*schedule.IntervalSpec{{Interval: durationpb.New(3 * time.Second)}}},
			State: &schedule.ScheduleState{Paused: true, Notes: "ready", LimitedActions: true, RemainingActions: 1},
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
	checkAction := func(build string) error {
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
	if err := checkAction("blue"); err != nil {
		return err
	}
	automatic, err := read()
	if err != nil || automatic.GetSchedule().GetState().GetRemainingActions() != 0 || automatic.GetInfo().GetActionCount() != 1 {
		return fmt.Errorf("automatic schedule budget: %v %v", automatic, err)
	}
	fmt.Println("REPORT automatic=blue remaining=0")
	if err := pause(true, "hold"); err != nil {
		return err
	}
	type heldRun struct {
		name     string
		behavior enums.VersioningBehavior
		final    string
		run      client.WorkflowRun
	}
	held := []heldRun{
		{name: "HoldPinned", behavior: enums.VERSIONING_BEHAVIOR_PINNED, final: "blue"},
		{name: "HoldAuto", behavior: enums.VERSIONING_BEHAVIOR_AUTO_UPGRADE, final: "green"},
	}
	for index := range held {
		item := &held[index]
		item.run, err = env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "report-" + item.name, TaskQueue: taskQueue}, item.name)
		if err != nil {
			return err
		}
		if err := wait(item.name, func() error {
			desc, err := service.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: &common.WorkflowExecution{WorkflowId: item.run.GetID(), RunId: item.run.GetRunID()}})
			if err != nil {
				return err
			}
			info := desc.GetWorkflowExecutionInfo()
			version := info.GetVersioningInfo()
			if info.GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING || version.GetBehavior() != item.behavior || version.GetDeploymentVersion().GetBuildId() != "blue" {
				return fmt.Errorf("waiting for blue: %v", version)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	const fraction = 37.5
	if err := route("blue", "green", fraction); err != nil {
		return err
	}
	buckets := map[string]int{}
	for index := range 8 {
		id := fmt.Sprintf("report-fraction-%d", index)
		build := "blue"
		if 100*float64(farm.Fingerprint32([]byte(id)))/(1<<32) <= fraction {
			build = "green"
		}
		probe, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: taskQueue}, workflowType)
		if err != nil {
			return err
		}
		if err := verify(&common.WorkflowExecution{WorkflowId: id, RunId: probe.GetRunID()}, build); err != nil {
			return fmt.Errorf("%s: %w", id, err)
		}
		buckets[build]++
	}
	if len(buckets) != 2 {
		return fmt.Errorf("fractional fixtures missed a route: %v", buckets)
	}
	fmt.Printf("REPORT fraction=37.5 blue=%d green=%d\n", buckets["blue"], buckets["green"])
	if err := route("blue", "green", 100); err != nil {
		return err
	}
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "report-ramp", TaskQueue: taskQueue}, workflowType)
	if err != nil {
		return err
	}
	if err := verify(&common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}, "green"); err != nil {
		return err
	}
	if err := route("green", "", 0); err != nil {
		return err
	}
	for _, item := range held {
		if err := env.Client.SignalWorkflow(ctx, item.run.GetID(), item.run.GetRunID(), "release", true); err != nil {
			return err
		}
		var result string
		if err := item.run.Get(ctx, &result); err != nil {
			return err
		}
		execution := &common.WorkflowExecution{WorkflowId: item.run.GetID(), RunId: item.run.GetRunID()}
		history, err := service.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution})
		if err != nil {
			return err
		}
		var identities []string
		for _, event := range history.GetHistory().GetEvents() {
			if task := event.GetWorkflowTaskCompletedEventAttributes(); task != nil {
				identities = append(identities, task.GetIdentity())
			}
		}
		if len(identities) < 2 || identities[0] != "report-sdk-blue" || identities[len(identities)-1] != result || result != "report-sdk-"+item.final {
			return fmt.Errorf("%s: identities=%v result=%s", item.name, identities, result)
		}
		fmt.Printf("REPORT %s initial=%s final=%s\n", item.name, identities[0], result)
	}
	if err := pause(false, "green-live"); err != nil {
		return err
	}
	if err := patch(&schedule.SchedulePatch{TriggerImmediately: &schedule.TriggerImmediatelyRequest{}}); err != nil {
		return err
	}
	if err := checkAction("green"); err != nil {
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
