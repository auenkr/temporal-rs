// Overlaid into the eval command to reuse its server configuration.
package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/service/worker/scheduler"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const scheduleOnWorkflow = "history.enableCHASMSchedulerCreation:\n  - value: false\n"

// A schedule made through the public API runs on the worker service: first the Rust one, then the
// Go one, then the Rust one again, which is killed and started anew.
func TestWorkerServiceSchedule(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	namespace := "evals-" + uuid.NewString()
	serverEnv, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	// Only schedules of the first version are workflows.
	settings := filepath.Join(t.TempDir(), "dynamicconfig.yaml")
	if err := os.WriteFile(settings, []byte(scheduleOnWorkflow), 0o644); err != nil {
		t.Fatal(err)
	}
	for i, entry := range serverEnv {
		if strings.HasPrefix(entry, "DYNAMIC_CONFIG_FILE_PATH=") {
			serverEnv[i] = "DYNAMIC_CONFIG_FILE_PATH=" + settings
		}
	}
	serverEnv = append(serverEnv, "TEMPORAL_WORKER_BATCH_NAMESPACE="+namespace)
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	services := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": cluster.Rust}
	c, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: services, Env: serverEnv, LogDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Kill()
	workerProcess(t, c, binaries[cluster.Rust])
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: namespace})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	svc := cli.WorkflowService()
	if _, err := svc.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
		Namespace: namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	awaitFor := func(limit time.Duration, what string, ready func(context.Context) (bool, error)) {
		t.Helper()
		deadline := time.Now().Add(limit)
		for {
			try, cancel := context.WithTimeout(ctx, 10*time.Second)
			done, err := ready(try)
			cancel()
			if err == nil && done {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("no %s: %v", what, err)
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	await := func(what string, ready func(context.Context) (bool, error)) {
		t.Helper()
		awaitFor(75*time.Second, what, ready)
	}
	await("namespace", func(ctx context.Context) (bool, error) {
		_, err := cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: namespace})
		return err == nil, err
	})

	const targets, id = "service-schedule-targets", "service-schedule"
	target := worker.New(cli, targets, worker.Options{})
	target.RegisterWorkflow(takeoverTarget)
	if err := target.Start(); err != nil {
		t.Fatal(err)
	}
	defer target.Stop()

	handle, err := cli.ScheduleClient().Create(ctx, client.ScheduleOptions{
		ID:      id,
		Spec:    client.ScheduleSpec{Intervals: []client.ScheduleIntervalSpec{{Every: 3 * time.Second}}},
		Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
		Note:    "first",
		Action:  &client.ScheduleWorkflowAction{ID: "service-target", Workflow: takeoverTarget, TaskQueue: targets},
	})
	if err != nil {
		t.Fatal(err)
	}
	var info *schedulepb.ScheduleInfo
	describe := func(limit time.Duration, what string, done func(*workflowservice.DescribeScheduleResponse) bool) {
		t.Helper()
		awaitFor(limit, what, func(ctx context.Context) (bool, error) {
			schedule, err := svc.DescribeSchedule(ctx, &workflowservice.DescribeScheduleRequest{Namespace: namespace, ScheduleId: id})
			if err != nil {
				return false, err
			}
			info = schedule.Info
			return done(schedule), nil
		})
	}
	actions := func(more int64) {
		t.Helper()
		before := int64(-1)
		describe(75*time.Second, "more actions", func(s *workflowservice.DescribeScheduleResponse) bool {
			if before < 0 {
				before = s.Info.ActionCount
			}
			return s.Info.ActionCount >= before+more
		})
	}
	swap := func(impl string, crash bool) {
		t.Helper()
		stop := c.StopService
		if crash {
			stop = c.CrashService
		}
		if err := stop("worker"); err != nil {
			t.Fatal(err)
		}
		services["worker"] = impl
		if err := c.StartService(ctx, "worker"); err != nil {
			t.Fatal(err)
		}
		workerProcess(t, c, binaries[impl])
	}

	actions(2)
	// The list shows what the workflow writes into its memo.
	await("schedule in the list", func(ctx context.Context) (bool, error) {
		list, err := svc.ListSchedules(ctx, &workflowservice.ListSchedulesRequest{Namespace: namespace, MaximumPageSize: 10})
		if err != nil || len(list.Schedules) != 1 {
			return false, err
		}
		entry := list.Schedules[0]
		return entry.ScheduleId == id && entry.Info.GetNotes() == "first" &&
			entry.Info.GetWorkflowType().GetName() == "takeoverTarget" && len(entry.Info.GetRecentActions()) > 0, nil
	})
	swap(cluster.Go, false)
	actions(2)
	if err := handle.Update(ctx, client.ScheduleUpdateOptions{DoUpdate: func(in client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
		in.Description.Schedule.State.Note = "second"
		return &client.ScheduleUpdate{Schedule: &in.Description.Schedule}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	swap(cluster.Rust, false)
	actions(2)
	describe(time.Minute, "update", func(s *workflowservice.DescribeScheduleResponse) bool { return s.Schedule.State.Notes == "second" })
	swap(cluster.Rust, true)
	actions(2)
	if _, err := svc.PatchSchedule(ctx, &workflowservice.PatchScheduleRequest{
		Namespace: namespace, ScheduleId: id, RequestId: uuid.NewString(), Patch: &schedulepb.SchedulePatch{Pause: "enough"},
	}); err != nil {
		t.Fatal(err)
	}
	// The starts that waited until now go one after the other.
	describe(2*time.Minute, "end of all actions", func(s *workflowservice.DescribeScheduleResponse) bool {
		return s.Schedule.State.Paused && s.Info.BufferSize == 0 && len(s.Info.RunningWorkflows) == 0
	})
	if info.MissedCatchupWindow != 0 || info.OverlapSkipped != 0 || info.BufferDropped != 0 {
		t.Errorf("the schedule lost actions: %v", info)
	}

	// Every start left one workflow, and no other.
	await("all targets", func(ctx context.Context) (bool, error) {
		n, err := cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
			Namespace: namespace, Query: "WorkflowType = 'takeoverTarget' AND ExecutionStatus = 'Completed'",
		})
		return err == nil && n.Count == info.ActionCount, err
	})

	history := &historypb.History{}
	byRust, byGo := 0, 0
	var order []string
	events := cli.GetWorkflowHistory(ctx, scheduler.WorkflowIDPrefix+id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		history.Events = append(history.Events, event)
		if failed := event.GetWorkflowTaskFailedEventAttributes(); failed != nil {
			t.Errorf("a workflow task failed: %v", failed)
		}
		if completed := event.GetWorkflowTaskCompletedEventAttributes(); completed != nil {
			if strings.HasPrefix(completed.Identity, "temporal-system@rust-worker-") {
				byRust++
			} else {
				byGo++
			}
			if len(order) == 0 || order[len(order)-1] != completed.Identity {
				order = append(order, completed.Identity)
			}
		}
	}
	t.Logf("%d events, workflow tasks: Rust %d, Go %d, workers %v", len(history.Events), byRust, byGo, order)
	if byRust == 0 || byGo == 0 || len(order) != 4 {
		t.Errorf("expected one run on four workers: %v", order)
	}
	encoded, err := proto.Marshal(history)
	if err != nil {
		t.Fatal(err)
	}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(scheduler.SchedulerWorkflow, workflow.RegisterOptions{Name: scheduler.WorkflowType})
	if err := replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), history); err != nil {
		t.Errorf("Go cannot replay it: %v", err)
	}
	cmd := exec.CommandContext(ctx, os.Getenv("SCHEDULER_WORKER"), "--replay")
	cmd.Env = append(os.Environ(), "TEMPORAL_NAMESPACE="+namespace)
	cmd.Stdin = bytes.NewReader(encoded)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Errorf("Rust cannot replay it: %v: %s", err, output)
	}

	if err := handle.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	closed, err := svc.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: scheduler.WorkflowIDPrefix + id},
	})
	if err != nil || closed.WorkflowExecutionInfo.Status != enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED {
		t.Errorf("schedule after its deletion: %v %v", closed, err)
	}
}
