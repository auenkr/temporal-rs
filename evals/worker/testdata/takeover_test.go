// Overlaid into the eval command to reuse its server configuration.
package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/historyservice/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/service/worker/scheduler"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const goScheduler = "go-scheduler"
const rustScheduler = "rust-scheduler"

// Runs longer than the interval of the schedule, so that starts wait in the buffer.
func takeoverTarget(ctx workflow.Context) (string, error) {
	return workflow.GetInfo(ctx).WorkflowExecution.ID, workflow.Sleep(ctx, 2500*time.Millisecond)
}

// A schedule that never rests goes back and forth between Go and Rust workers, also in the middle
// of runs and across continue-as-new. Then both sides replay every run.
func TestScheduleTakeover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	serverEnv, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER")},
		Impl:     impl, Env: serverEnv, LogDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Kill()
	env, err := scenarios.Setup(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	cli, err := client.DialContext(ctx, client.Options{
		HostPort: cluster.FrontendAddress, Namespace: env.Namespace, Identity: goScheduler, DataConverter: sdk.PreferProtoDataConverter,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	ns, err := cli.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	namespaceID := ns.NamespaceInfo.Id
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	const queue, targets, id = "takeover", "takeover-targets", "takeover-schedule"
	target := worker.New(cli, targets, worker.Options{})
	target.RegisterWorkflow(takeoverTarget)
	if err := target.Start(); err != nil {
		t.Fatal(err)
	}
	defer target.Stop()

	activities := scheduler.ActivitiesForEval(env.Namespace, namespaceID, cli.WorkflowService(), historyservice.NewHistoryServiceClient(conn))
	startGo := func() func() {
		w := worker.New(cli, queue, worker.Options{Identity: goScheduler})
		w.RegisterWorkflowWithOptions(scheduler.SchedulerWorkflow, workflow.RegisterOptions{Name: scheduler.WorkflowType})
		w.RegisterActivityWithOptions(func(ctx context.Context, input *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			if activity.GetInfo(ctx).Attempt == 1 {
				return nil, errors.New("every first start fails")
			}
			return activities.StartWorkflow(ctx, input)
		}, activity.RegisterOptions{Name: "StartWorkflow"})
		w.RegisterActivity(activities.WatchWorkflow)
		w.RegisterActivity(activities.CancelWorkflow)
		w.RegisterActivity(activities.TerminateWorkflow)
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		return w.Stop
	}
	rustCommand := func(args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, os.Getenv("SCHEDULER_WORKER"), args...)
		cmd.Env = append(os.Environ(), "TEMPORAL_ADDRESS=http://"+cluster.FrontendAddress, "HISTORY_ADDRESS=http://127.0.0.1:7234",
			"TEMPORAL_NAMESPACE="+env.Namespace, "TEMPORAL_NAMESPACE_ID="+namespaceID, "TASK_QUEUE="+queue, "TEMPORAL_IDENTITY="+rustScheduler)
		return cmd
	}
	startRust := func(kill bool) func() {
		cmd := rustCommand()
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return func() {
			if kill {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				return
			}
			if err := cmd.Process.Signal(os.Interrupt); err != nil {
				t.Error(err)
			}
			if err := cmd.Wait(); err != nil {
				t.Errorf("Rust worker: %v", err)
			}
		}
	}

	schedule := func(interval time.Duration, notes string) *schedulepb.Schedule {
		return &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(interval)}},
				Jitter:   durationpb.New(300 * time.Millisecond),
			},
			Policies: &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL},
			State:    &schedulepb.ScheduleState{Notes: notes},
			Action: &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{
				StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
					WorkflowId: "takeover-target", WorkflowType: &commonpb.WorkflowType{Name: "takeoverTarget"},
					TaskQueue: &taskqueuepb.TaskQueue{Name: targets},
				},
			}},
		}
	}
	first, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue}, scheduler.WorkflowType, &schedulespb.StartScheduleArgs{
		State:    &schedulespb.InternalState{Namespace: env.Namespace, NamespaceId: namespaceID, ScheduleId: id},
		Schedule: schedule(2*time.Second, "first"),
	})
	if err != nil {
		t.Fatal(err)
	}
	describe := func() *schedulespb.DescribeResponse {
		t.Helper()
		value, err := cli.QueryWorkflow(ctx, id, "", scheduler.QueryNameDescribe)
		if err != nil {
			t.Fatal(err)
		}
		var state schedulespb.DescribeResponse
		if err := value.Get(&state); err != nil {
			t.Fatal(err)
		}
		return &state
	}
	awaitFor := func(limit time.Duration, what string, done func(*schedulespb.DescribeResponse) bool) *schedulespb.DescribeResponse {
		t.Helper()
		deadline := time.Now().Add(limit)
		for {
			state := describe()
			if done(state) {
				return state
			}
			if time.Now().After(deadline) {
				execution, err := cli.DescribeWorkflowExecution(ctx, id, "")
				t.Fatalf("no %s: %v\npending activities: %v %v", what, state, execution.GetPendingActivities(), err)
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	await := func(what string, done func(*schedulespb.DescribeResponse) bool) *schedulespb.DescribeResponse {
		t.Helper()
		return awaitFor(50*time.Second, what, done)
	}
	signal := func(name string, arg any) {
		t.Helper()
		if err := cli.SignalWorkflow(ctx, id, "", name, arg); err != nil {
			t.Fatal(err)
		}
	}
	// The next worker has to go on with the schedule: two more actions are enough to have started,
	// watched and finished one under it.
	actions := func(more int64) {
		t.Helper()
		before := describe().Info.ActionCount
		await("more actions", func(s *schedulespb.DescribeResponse) bool { return s.Info.ActionCount >= before+more })
	}

	stop := startGo()
	defer func() { stop() }()
	next := func(start func() func()) {
		stop()
		stop = func() {}
		stop = start()
	}
	rust := func() func() { return startRust(false) }
	rustKilled := func() func() { return startRust(true) }

	actions(2)
	next(rustKilled)
	actions(3)
	signal(scheduler.SignalNamePatch, &schedulepb.SchedulePatch{
		TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL},
	})
	actions(2)
	next(startGo)
	actions(2)
	signal(scheduler.SignalNameForceCAN, nil)
	actions(2)
	next(rust)
	actions(2)
	token := describe().ConflictToken
	signal(scheduler.SignalNameUpdate, &schedulespb.FullUpdateRequest{
		Schedule: schedule(3*time.Second, "second"), ConflictToken: token, SearchAttributes: &commonpb.SearchAttributes{},
	})
	await("update", func(s *schedulespb.DescribeResponse) bool { return s.Schedule.State.Notes == "second" })
	signal(scheduler.SignalNameForceCAN, nil)
	actions(2)
	next(startGo)
	actions(2)
	signal(scheduler.SignalNamePatch, &schedulepb.SchedulePatch{Pause: "enough"})
	await("pause", func(s *schedulespb.DescribeResponse) bool { return s.Schedule.State.Paused })
	next(rust)
	// The starts that waited until now go one after the other.
	last := awaitFor(2*time.Minute, "end of all actions", func(s *schedulespb.DescribeResponse) bool {
		return s.Info.BufferSize == 0 && len(s.Info.RunningWorkflows) == 0
	})
	if last.Info.BufferDropped != 0 || last.Info.OverlapSkipped != 0 || last.Info.MissedCatchupWindow != 0 || last.Info.InvalidScheduleError != "" {
		t.Errorf("the schedule lost actions: %v", last.Info)
	}
	for _, action := range last.Info.RecentActions {
		if action.StartWorkflowStatus != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
			t.Errorf("unexpected action: %v", action)
		}
	}
	stop()
	stop = func() {}

	started := map[string]bool{}
	mixed, runs, timeouts := 0, 0, 0
	retries := map[string]int{}
	for run := first.GetRunID(); run != ""; runs++ {
		history := &historypb.History{}
		events := cli.GetWorkflowHistory(ctx, id, run, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		tasks := map[string]int{}
		completedBy := ""
		run = ""
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			history.Events = append(history.Events, event)
			if failed := event.GetWorkflowTaskFailedEventAttributes(); failed != nil {
				t.Errorf("run %d: a workflow task failed: %v", runs, failed)
			}
			if event.GetActivityTaskStartedEventAttributes().GetLastFailure().GetTimeoutFailureInfo() != nil ||
				event.GetActivityTaskTimedOutEventAttributes() != nil {
				timeouts++
			}
			if completed := event.GetWorkflowTaskCompletedEventAttributes(); completed != nil {
				completedBy = completed.Identity
				tasks[completedBy]++
			}
			if marker := event.GetMarkerRecordedEventAttributes(); marker.GetMarkerName() == "LocalActivity" {
				var data struct {
					ActivityType string
					Attempt      int32
				}
				if err := sdk.PreferProtoDataConverter.FromPayloads(marker.Details["data"], &data); err != nil {
					t.Fatal(err)
				}
				if data.Attempt > 1 {
					retries[completedBy]++
				}
				var result schedulespb.StartWorkflowResponse
				if data.ActivityType == "StartWorkflow" && marker.Failure == nil {
					if err := sdk.PreferProtoDataConverter.FromPayloads(marker.Details["result"], &result); err != nil || started[result.RunId] {
						t.Errorf("run %d: bad or repeated start %v: %v", runs, &result, err)
					}
					started[result.RunId] = true
				}
			}
			if a := event.GetWorkflowExecutionContinuedAsNewEventAttributes(); a != nil {
				run = a.NewExecutionRunId
			}
		}
		if len(tasks) > 1 {
			mixed++
		}
		t.Logf("run %d: %d events, workflow tasks %v", runs, len(history.Events), tasks)
		replayer := worker.NewWorkflowReplayer()
		replayer.RegisterWorkflowWithOptions(scheduler.SchedulerWorkflow, workflow.RegisterOptions{Name: scheduler.WorkflowType})
		encoded, err := proto.Marshal(history)
		if err != nil {
			t.Fatal(err)
		}
		if err := replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), history); err != nil {
			t.Errorf("run %d: Go cannot replay it: %v", runs, err)
		}
		cmd := rustCommand("--replay")
		cmd.Stdin = bytes.NewReader(encoded)
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("run %d: Rust cannot replay it: %v: %s", runs, err, output)
		}
	}
	if runs != 3 || mixed != 3 {
		t.Errorf("%d of %d runs went from one side to the other, instead of all 3", mixed, runs)
	}
	// Only the killed worker may leave a watch behind.
	if timeouts > 1 {
		t.Errorf("%d activities timed out, because no worker ran them", timeouts)
	}
	if retries[goScheduler] == 0 || retries[rustScheduler] == 0 {
		t.Errorf("local activities with several attempts: %v", retries)
	}
	if int64(len(started)) != last.Info.ActionCount {
		t.Errorf("%d workflows were started, but the schedule counts %d", len(started), last.Info.ActionCount)
	}
}
