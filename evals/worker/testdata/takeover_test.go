// Overlaid into the eval command to reuse its server configuration.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	commonpb "go.temporal.io/api/common/v1"
	computepb "go.temporal.io/api/compute/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	controller "go.temporal.io/auto-scaled-workers/wci/workflow"
	wci "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/service/worker/restorenamespace"
	"go.temporal.io/server/service/worker/scheduler"
	"go.temporal.io/server/service/worker/workerdeployment"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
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
	runTakeover(t, nil)
}

type deploymentProbe struct {
	namespace, namespaceID, queue string
	client                        client.Client
	matching                      matchingservice.MatchingServiceClient
	startGo, startRust            func() func()
	command                       func(...string) *exec.Cmd
}

func runTakeover(t *testing.T, probe func(context.Context, deploymentProbe)) {
	auto := probe != nil && os.Getenv("DEPLOYMENT_AUTO_OWNER") != ""
	if auto && (os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || !strings.HasPrefix(os.Getenv("DBNAME"), "temporal_auto_") || os.Getenv("DEPLOYMENT_FROM_POLL") != "1") {
		t.Fatal("automatic deployment requires isolated Actions databases and poll registration")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	serverEnv, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER")}
	if probe != nil {
		switch os.Getenv("DEPLOYMENT_MATCHING") {
		case "", cluster.Go:
		case cluster.Rust:
			impl["matching"] = cluster.Rust
			binaries[cluster.Rust] = os.Getenv("RUST_SERVER")
		default:
			t.Fatal("unknown deployment Matching implementation")
		}
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: binaries,
		Impl:     impl, Env: serverEnv, LogDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Kill()
	if probe != nil {
		for _, service := range cluster.Services {
			binary := binaries[impl[service]]
			pid := serviceProcess(t, c, service, binary)
			if auto && service == "worker" {
				// Stop the stock consumer before the namespace exists. Only the
				// selected fixture worker may take its first registration.
				if err := c.StopService(service); err != nil {
					t.Fatal(err)
				}
				continue
			}
			defer func() {
				if serviceProcess(t, c, service, binary) != pid {
					t.Fatalf("%s was replaced during handoff", service)
				}
			}()
		}
	}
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

	const targets, id = "takeover-targets", "takeover-schedule"
	queue := "takeover"
	if auto {
		if !strings.HasPrefix(env.Namespace, "evals-") || c.PIDs()["worker"] != 0 {
			t.Fatal("expected private namespace without a background worker")
		}
		queue = primitives.PerNSWorkerTaskQueue
	}
	target := worker.New(cli, targets, worker.Options{})
	target.RegisterWorkflow(takeoverTarget)
	if err := target.Start(); err != nil {
		t.Fatal(err)
	}
	defer target.Stop()

	matchingConn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer matchingConn.Close()
	matching := matchingservice.NewMatchingServiceClient(matchingConn)
	versions, _ := workerdeployment.DrainageForEval(env.Namespace, namespaceID, cli, matching)
	activities := scheduler.ActivitiesForEval(env.Namespace, namespaceID, cli.WorkflowService(), historyservice.NewHistoryServiceClient(conn))
	chasmScheduler := scheduler.SchedulerForEval(conn)
	activities.SchedulerClient = chasmScheduler
	startGo := func() func() {
		w := worker.New(cli, queue, worker.Options{Identity: goScheduler})
		w.RegisterWorkflowWithOptions(scheduler.SchedulerWorkflow, workflow.RegisterOptions{Name: scheduler.WorkflowType})
		w.RegisterWorkflowWithOptions(evalDeployment, workflow.RegisterOptions{Name: workerdeployment.WorkerDeploymentWorkflowType})
		w.RegisterWorkflowWithOptions(evalDeploymentVersion, workflow.RegisterOptions{Name: workerdeployment.WorkerDeploymentVersionWorkflowType})
		parent := workerdeployment.ParentForEval(env.Namespace, namespaceID, historyservice.NewHistoryServiceClient(conn))
		w.RegisterActivity(parent.SyncWorkerDeploymentVersion)
		if auto {
			w.RegisterActivity(parent.RegisterWorkerInVersion)
		}
		w.RegisterActivity(versions.GetVersionDrainageStatus)
		w.RegisterActivity(versions.CheckIfTaskQueuesHavePollers)
		w.RegisterActivity(versions.SyncDeploymentVersionUserData)
		w.RegisterActivity(versions.CheckWorkerDeploymentUserDataPropagation)
		w.RegisterActivityWithOptions(func(ctx context.Context, input *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			if activity.GetInfo(ctx).Attempt == 1 {
				return nil, errors.New("every first start fails")
			}
			return activities.StartWorkflow(ctx, input)
		}, activity.RegisterOptions{Name: "StartWorkflow"})
		w.RegisterActivity(activities.MigrateScheduleToChasm)
		w.RegisterActivity(activities.WatchWorkflow)
		w.RegisterActivity(activities.CancelWorkflow)
		w.RegisterActivity(activities.TerminateWorkflow)
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		return w.Stop
	}
	signalMode := false
	rustCommand := func(args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, os.Getenv("SCHEDULER_WORKER"), args...)
		cmd.Env = append(os.Environ(), "TEMPORAL_ADDRESS=http://"+cluster.FrontendAddress, "HISTORY_ADDRESS=http://127.0.0.1:7234",
			"TEMPORAL_NAMESPACE="+env.Namespace, "TEMPORAL_NAMESPACE_ID="+namespaceID, "TASK_QUEUE="+queue, "TEMPORAL_IDENTITY="+rustScheduler)
		if signalMode && len(args) == 0 {
			cmd.Env = append(cmd.Env, "EVAL_SIGNAL_DEMOTION=1")
		}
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

	if probe != nil {
		signalMode = true
		probe(ctx, deploymentProbe{env.Namespace, namespaceID, queue, cli, matching, startGo, func() func() { return startRust(false) }, rustCommand})
		return
	}
	t.Run("namespace-restore", func(t *testing.T) { verifyRestore(t, ctx, cli, env.Namespace, namespaceID, rustCommand) })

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
	queryAfterHandoff := func(ctx context.Context, id, name string) (converter.EncodedValue, error) {
		t.Helper()
		began := time.Now()
		value, err := cli.QueryWorkflow(ctx, id, "", name)
		// A stopped sticky worker can consume the first query RPC deadline. Retry
		// only that read, once, while the test context remains live.
		if err != nil && ctx.Err() == nil && (errors.Is(err, context.DeadlineExceeded) ||
			err.Error() == context.DeadlineExceeded.Error() || strings.Contains(err.Error(), "RST_STREAM with error code: CANCEL")) {
			t.Logf("retrying workflow %s query %s after %v: %v", id, name, time.Since(began), err)
			value, err = cli.QueryWorkflow(ctx, id, "", name)
		}
		if err != nil {
			t.Logf("workflow %s query %s failed after %v: %v", id, name, time.Since(began), err)
		}
		return value, err
	}
	describe := func() *schedulespb.DescribeResponse {
		t.Helper()
		value, err := queryAfterHandoff(ctx, id, scheduler.QueryNameDescribe)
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

	t.Run("chasm-migration", func(t *testing.T) {
		for _, owner := range []string{goScheduler, rustScheduler} {
			t.Run(owner, func(t *testing.T) {
				t.Setenv("EVAL_SCHEDULE_MIGRATION", "1")
				scheduleID := "migrate-" + owner
				expected := schedule(time.Hour, "original-"+owner)
				expected.State.Paused = true
				// The second V1 execution represents a retry after the first
				// CreateFromMigrationState committed but its reply was lost.
				for _, attempt := range []string{"initial", "duplicate"} {
					next(startGo)
					workflowID := scheduleID + "-" + attempt
					spec := proto.Clone(expected).(*schedulepb.Schedule)
					if attempt == "duplicate" {
						spec.State.Notes = "must not overwrite"
					}
					legacy, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflowID, TaskQueue: queue}, scheduler.WorkflowType, &schedulespb.StartScheduleArgs{
						State:    &schedulespb.InternalState{Namespace: env.Namespace, NamespaceId: namespaceID, ScheduleId: scheduleID},
						Schedule: spec,
					})
					if err != nil {
						t.Fatal(err)
					}
					before, err := cli.QueryWorkflow(ctx, workflowID, legacy.GetRunID(), scheduler.QueryNameDescribe)
					if err != nil {
						t.Fatal(err)
					}
					var desc schedulespb.DescribeResponse
					if err := before.Get(&desc); err != nil || desc.GetSchedule().GetState().GetNotes() != spec.State.Notes {
						t.Fatalf("legacy schedule: %v %v", err, &desc)
					}
					next(func() func() { return func() {} })
					cmd := rustCommand("--migrate", workflowID, legacy.GetRunID())
					if output, err := cmd.CombinedOutput(); err != nil {
						t.Fatalf("SDK signal: %v %s", err, output)
					}
					if owner == rustScheduler {
						next(rust)
					} else {
						next(startGo)
					}
					wait, cancel := context.WithTimeout(ctx, 35*time.Second)
					err = legacy.Get(wait, nil)
					cancel()
					if err != nil {
						t.Fatalf("%s migration did not finish: %v", attempt, err)
					}
					events := cli.GetWorkflowHistory(ctx, workflowID, legacy.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
					completedBy := ""
					markers := 0
					for events.HasNext() {
						e, err := events.Next()
						if err != nil {
							t.Fatal(err)
						}
						if failed := e.GetWorkflowTaskFailedEventAttributes(); failed != nil {
							t.Fatalf("failed migration task: %v", failed)
						}
						if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
							completedBy = a.Identity
						}
						if marker := e.GetMarkerRecordedEventAttributes(); marker.GetMarkerName() == "LocalActivity" {
							var data struct{ ActivityType string }
							if err := sdk.PreferProtoDataConverter.FromPayloads(marker.Details["data"], &data); err != nil {
								t.Fatal(err)
							}
							if data.ActivityType == "MigrateScheduleToChasm" {
								if completedBy != owner || marker.Failure != nil {
									t.Fatalf("migration owner %s: %v", completedBy, marker.Failure)
								}
								markers++
							}
						}
					}
					if markers != 1 {
						t.Fatalf("got %d migration markers", markers)
					}
					result, err := chasmScheduler.DescribeSchedule(ctx, &schedulerpb.DescribeScheduleRequest{
						NamespaceId: namespaceID, FrontendRequest: &workflowservice.DescribeScheduleRequest{Namespace: env.Namespace, ScheduleId: scheduleID},
					})
					if err != nil {
						t.Fatal(err)
					}
					got := result.GetFrontendResponse().GetSchedule()
					if !got.GetState().GetPaused() || got.GetState().GetNotes() != expected.State.Notes || !proto.Equal(got.GetAction(), expected.Action) || got.GetPolicies().GetOverlapPolicy() != expected.Policies.OverlapPolicy {
						t.Fatalf("%s migrated schedule: %v", attempt, got)
					}
					t.Logf("%s %s migration preserved paused schedule %s", owner, attempt, scheduleID)
				}
			})
		}
	})
	t.Run("deployment-manager", func(t *testing.T) {
		const deploymentID = "deployment-takeover"
		next(rust)
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: deploymentID, TaskQueue: queue},
			workerdeployment.WorkerDeploymentWorkflowType, &deploymentspb.WorkerDeploymentWorkflowArgs{
				NamespaceName: env.Namespace, NamespaceId: namespaceID, DeploymentName: "takeover",
				State: &deploymentspb.WorkerDeploymentLocalState{CreateRequestId: "original"},
			})
		if err != nil {
			t.Fatal(err)
		}
		query := func(name string, out any) {
			t.Helper()
			v, err := queryAfterHandoff(ctx, deploymentID, name)
			if err != nil {
				t.Fatal(err)
			}
			if err := v.Get(out); err != nil {
				t.Fatal(err)
			}
		}
		describe := func() *deploymentspb.WorkerDeploymentLocalState {
			t.Helper()
			var d deploymentspb.QueryDescribeWorkerDeploymentResponse
			query(workerdeployment.QueryDescribeDeployment, &d)
			if d.State == nil || d.State.CreateTime == nil || d.State.RoutingConfig == nil || len(d.State.ConflictToken) != 15 {
				t.Fatalf("incomplete deployment: %v", &d)
			}
			return d.State
		}
		update := func(name string, out any, args ...any) error {
			t.Helper()
			handle, err := cli.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
				WorkflowID: deploymentID, UpdateName: name, Args: args, WaitForStage: client.WorkflowUpdateStageCompleted,
			})
			if err != nil {
				return err
			}
			return handle.Get(ctx, out)
		}
		firstRunID := run.GetRunID()
		original := describe()
		details, err := cli.DescribeWorkflowExecution(ctx, deploymentID, firstRunID)
		if err != nil {
			t.Fatal(err)
		}
		memo, err := workerdeployment.DecodeWorkerDeploymentMemo(details.WorkflowExecutionInfo.Memo)
		if err != nil || memo.DeploymentName != "takeover" || !proto.Equal(memo.CreateTime, original.CreateTime) ||
			!proto.Equal(memo.RoutingConfig, original.RoutingConfig) || memo.RoutingConfig.GetCurrentVersion() != "__unversioned__" {
			t.Fatalf("Go cannot read the initial Rust deployment memo: %v, %v", memo, err)
		}
		override := proto.Clone(original).(*deploymentspb.WorkerDeploymentLocalState)
		override.ManagerIdentity = "bootstrap"
		if err := cli.SignalWorkflow(ctx, deploymentID, firstRunID, workerdeployment.ForceCANSignalName,
			&deploymentspb.ForceCANDeploymentSignalArgs{OverrideState: override}); err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(30 * time.Second); ; {
			current, err := cli.DescribeWorkflowExecution(ctx, deploymentID, "")
			if err != nil {
				t.Fatal(err)
			}
			if current.WorkflowExecutionInfo.Execution.RunId != firstRunID {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("deployment did not continue as new")
			}
			time.Sleep(100 * time.Millisecond)
		}
		next(startGo)
		if !proto.Equal(override, describe()) {
			t.Fatal("Go lost the Rust force-continue state override")
		}
		next(rustKilled)
		var request deploymentspb.CreateRequestIDQueryResponse
		query(workerdeployment.QueryCreateRequestID, &request)
		if request.RequestId != "original" || !bytes.Equal(original.ConflictToken, request.ConflictToken) {
			t.Fatalf("Rust lost creation state: %v", &request)
		}
		var created deploymentspb.CreateWorkerDeploymentResponse
		if err := update(workerdeployment.CreateWorkerDeployment, &created, &deploymentspb.CreateWorkerDeploymentArgs{RequestId: "original"}); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(created.ConflictToken, original.ConflictToken) {
			t.Fatal("duplicate creation changed the token")
		}
		before := describe()
		for i, manager := range []string{"alpha", "beta"} {
			if i == 1 {
				next(startGo)
			}
			var changed deploymentspb.SetManagerIdentityResponse
			args := &deploymentspb.SetManagerIdentityArgs{ManagerIdentity: manager, Identity: "operator", ConflictToken: before.ConflictToken}
			if err := update(workerdeployment.SetManagerIdentity, &changed, args); err != nil {
				t.Fatal(err)
			}
			after := describe()
			var when time.Time
			if err := when.UnmarshalBinary(changed.ConflictToken); err != nil || when.Before(original.CreateTime.AsTime()) ||
				changed.PreviousManagerIdentity != before.ManagerIdentity || after.ManagerIdentity != manager ||
				after.LastModifierIdentity != "operator" || !bytes.Equal(changed.ConflictToken, after.ConflictToken) ||
				bytes.Equal(before.ConflictToken, after.ConflictToken) || !proto.Equal(original.CreateTime, after.CreateTime) {
				t.Fatalf("manager transition %d: %v -> %v, response %v", i, before, after, &changed)
			}
			before = after
		}
		next(rust)
		if err := update(workerdeployment.SetManagerIdentity, nil, &deploymentspb.SetManagerIdentityArgs{
			ManagerIdentity: "stale", ConflictToken: original.ConflictToken,
		}); err == nil || !strings.Contains(err.Error(), "conflict token mismatch") {
			t.Fatalf("wrong stale token outcome: %v", err)
		}
		if !proto.Equal(before, describe()) {
			t.Fatal("rejected update changed state")
		}
		if err := update(workerdeployment.DeleteDeployment, nil); err != nil {
			t.Fatal(err)
		}
		if err := run.Get(ctx, nil); err != nil {
			t.Fatal(err)
		}
		stop()
		stop = func() {}

		count := 0
		for runID := firstRunID; runID != ""; {
			history := &historypb.History{}
			events := cli.GetWorkflowHistory(ctx, deploymentID, runID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			runID = ""
			var owner string
			for events.HasNext() {
				event, err := events.Next()
				if err != nil {
					t.Fatal(err)
				}
				history.Events = append(history.Events, event)
				if failed := event.GetWorkflowTaskFailedEventAttributes(); failed != nil {
					t.Fatalf("deployment task failed: %v", failed)
				}
				if task := event.GetWorkflowTaskCompletedEventAttributes(); task != nil {
					owner = task.Identity
				}
				if continued := event.GetWorkflowExecutionContinuedAsNewEventAttributes(); continued != nil {
					runID = continued.NewExecutionRunId
				}
			}
			want := []string{rustScheduler, rustScheduler, rustScheduler, goScheduler, rustScheduler}
			if count >= len(want) || owner != want[count] {
				t.Fatalf("unexpected worker %q on deployment run %d", owner, count)
			}
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(evalDeployment, workflow.RegisterOptions{Name: workerdeployment.WorkerDeploymentWorkflowType})
			if err := replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), history); err != nil {
				t.Fatalf("Go replay %d: %v", count, err)
			}
			encoded, err := proto.Marshal(history)
			if err != nil {
				t.Fatal(err)
			}
			cmd := rustCommand("--replay")
			cmd.Stdin = bytes.NewReader(encoded)
			if output, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("Rust replay %d: %v: %s", count, err, output)
			}
			count++
		}
		if count != 5 {
			t.Fatalf("got %d deployment runs, want 5", count)
		}
	})

	deploymentCase := func(t *testing.T, automatic bool) {
		ctx, cancel := context.WithTimeout(ctx, 100*time.Second)
		defer cancel()
		name, build := "rollout", "build-1"
		if automatic {
			name = "poller"
			if signalMode {
				name = "signalpoller"
			}
		}
		key := name + "." + build
		parent := workerdeployment.GenerateDeploymentWorkflowID(name)
		version := workerdeployment.GenerateVersionWorkflowID(name, build)
		next(startGo)
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: parent, TaskQueue: queue},
			workerdeployment.WorkerDeploymentWorkflowType, &deploymentspb.WorkerDeploymentWorkflowArgs{
				NamespaceName: env.Namespace, NamespaceId: namespaceID, DeploymentName: name,
			})
		if err != nil {
			t.Fatal(err)
		}
		first := run.GetRunID()
		query := func(id, name string, out any) {
			t.Helper()
			value, err := queryAfterHandoff(ctx, id, name)
			if err != nil {
				t.Fatal(err)
			}
			if err := value.Get(out); err != nil {
				t.Fatal(err)
			}
		}
		deployment := func() *deploymentspb.WorkerDeploymentLocalState {
			t.Helper()
			var d deploymentspb.QueryDescribeWorkerDeploymentResponse
			query(parent, workerdeployment.QueryDescribeDeployment, &d)
			return d.State
		}
		describe := func() *deploymentspb.VersionLocalState {
			t.Helper()
			var v deploymentspb.QueryDescribeVersionResponse
			query(version, workerdeployment.QueryDescribeVersion, &v)
			return v.VersionState
		}
		current := func(id string) string {
			t.Helper()
			d, err := cli.DescribeWorkflowExecution(ctx, id, "")
			if err != nil {
				t.Fatal(err)
			}
			return d.WorkflowExecutionInfo.Execution.RunId
		}
		update := func(id, name string, arg, out any) error {
			t.Helper()
			var args []any
			if arg != nil {
				args = []any{arg}
			}
			handle, err := cli.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
				WorkflowID: id, UpdateName: name, Args: args, WaitForStage: client.WorkflowUpdateStageCompleted,
			})
			if err != nil {
				return err
			}
			return handle.Get(ctx, out)
		}
		rawFailure := func(id, operation, updateID string, args any, kind, message string) *commonpb.Payloads {
			t.Helper()
			// Inspect the actual reply before SDK failure decoding can normalize it.
			input, err := sdk.PreferProtoDataConverter.ToPayloads(args)
			if err != nil {
				t.Fatal(err)
			}
			response, err := cli.WorkflowService().UpdateWorkflowExecution(ctx, &workflowservice.UpdateWorkflowExecutionRequest{
				Namespace:         env.Namespace,
				WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: current(id)},
				WaitPolicy:        &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED},
				Request: &updatepb.Request{
					Meta:  &updatepb.Meta{UpdateId: updateID, Identity: "deployment-eval"},
					Input: &updatepb.Input{Name: operation, Args: input},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			failure := response.GetOutcome().GetFailure()
			info := failure.GetApplicationFailureInfo()
			if info.GetType() != kind || failure.GetMessage() != message || info.GetNonRetryable() {
				t.Fatalf("%s unexpected rejection: %v", updateID, failure)
			}
			return info.GetDetails()
		}
		checkToken := func(operation, label string, args any, token []byte, message string) {
			t.Helper()
			actual := rawFailure(parent, operation, label, args, "errNoChange", message)
			expected, err := converter.GetDefaultDataConverter().ToPayloads(token)
			if err != nil || !proto.Equal(actual, expected) || !bytes.Equal(deployment().ConflictToken, token) {
				t.Fatalf("%s token details: got %v, want %v, %v", label, actual, expected, err)
			}
		}
		checkLimit := func(owner string, count int) {
			t.Helper()
			before := describe()
			if len(before.TaskQueueFamilies) != count {
				t.Fatalf("%s expected %d families, got %v", owner, count, before.TaskQueueFamilies)
			}
			args := &deploymentspb.RegisterWorkerInVersionArgs{
				TaskQueueName: "over-limit", TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, MaxTaskQueues: int32(count), Version: key,
			}
			err := update(version, workerdeployment.RegisterWorkerInDeploymentVersion, args, nil)
			var failure *temporal.ApplicationError
			want := fmt.Sprintf("maximum number of task queues (%d) have been registered in deployment", count)
			if !errors.As(err, &failure) || failure.Type() != "errMaxTaskQueuesInVersion" || failure.Message() != want || failure.NonRetryable() {
				t.Fatalf("%s wrong registration limit failure: %v", owner, err)
			}
			var details deploymentspb.MaxTaskQueuesInVersionFailureDetails
			if err := failure.Details(&details); err != nil || !proto.Equal(details.TaskQueueFamilySummary, workerdeployment.FamilySummaryForEval(before)) {
				t.Fatalf("%s family summary mismatch: %v, %v", owner, &details, err)
			}
			actual := rawFailure(version, workerdeployment.RegisterWorkerInDeploymentVersion, fmt.Sprintf("limit-%s-%d", owner, count), args, "errMaxTaskQueuesInVersion", want)
			expected, err := converter.GetDefaultDataConverter().ToPayloads(&deploymentspb.MaxTaskQueuesInVersionFailureDetails{
				TaskQueueFamilySummary: workerdeployment.FamilySummaryForEval(before),
			})
			if err != nil {
				t.Fatal(err)
			}
			// Go protojson can add spaces after commas based on the test binary.
			// Keep Go's exact output for Go. For Rust compact only the oracle,
			// never the reply. This preserves field order and integer spelling.
			if owner == "Rust" {
				var compact bytes.Buffer
				if err := json.Compact(&compact, expected.Payloads[0].Data); err != nil {
					t.Fatal(err)
				}
				expected.Payloads[0].Data = compact.Bytes()
			}
			if !proto.Equal(actual, expected) {
				t.Fatalf("%s raw details at %d: got %v, want %v", owner, count, actual, expected)
			}
			var wire deploymentspb.MaxTaskQueuesInVersionFailureDetails
			if err := converter.GetDefaultDataConverter().FromPayloads(actual, &wire); err != nil {
				t.Fatal(err)
			}
			gotBytes, err := proto.Marshal(&wire)
			if err != nil {
				t.Fatal(err)
			}
			wantBytes, err := proto.Marshal(&deploymentspb.MaxTaskQueuesInVersionFailureDetails{TaskQueueFamilySummary: workerdeployment.FamilySummaryForEval(before)})
			if err != nil || !bytes.Equal(gotBytes, wantBytes) {
				t.Fatalf("%s protobuf details at %d: got %x, want %x, %v", owner, count, gotBytes, wantBytes, err)
			}
			if !proto.Equal(before, describe()) {
				t.Fatalf("%s rejection changed version state", owner)
			}
			t.Logf("%s rejected registration with Go family summary %v", owner, &details)
		}
		var firstVersion, deletedID, deletedStart string
		if automatic {
			family := "automatic-registration-" + name
			before := deployment()
			next(rust)
			reject := func(method string, args any, reason string) {
				t.Helper()
				snapshot := deployment()
				if err := update(parent, method, args, nil); err == nil || !strings.Contains(err.Error(), reason) {
					t.Fatalf("expected %s: %v", reason, err)
				}
				if after := deployment(); !proto.Equal(snapshot, after) {
					t.Fatalf("rejected %s (%s) mutated deployment: before %v after %v", method, reason, snapshot, after)
				}
			}
			reject(workerdeployment.SetCurrentVersion, &deploymentspb.SetCurrentVersionArgs{Version: key, Identity: "operator"}, "not found in deployment")
			pinned := worker.New(cli, family, worker.Options{DeploymentOptions: worker.DeploymentOptions{
				UseVersioning: true, Version: worker.WorkerDeploymentVersion{DeploymentName: name, BuildID: build}, DefaultVersioningBehavior: workflow.VersioningBehaviorPinned,
			}})
			pinned.RegisterWorkflow(pinnedExecution)
			if err := pinned.Start(); err != nil {
				t.Fatal(err)
			}
			defer pinned.Stop()
			wait := func(revision int64, status enumspb.WorkerDeploymentVersionStatus) {
				t.Helper()
				for deadline := time.Now().Add(35 * time.Second); ; {
					d := deployment()
					response, err := matching.GetTaskQueueUserData(ctx, &matchingservice.GetTaskQueueUserDataRequest{NamespaceId: namespaceID, TaskQueue: family, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW})
					if err != nil {
						t.Fatal(err)
					}
					stored := response.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[name]
					if d.GetVersions()[key].GetStatus() == status && len(d.PropagatingRevisions) == 0 && d.GetRoutingConfig().GetRevisionNumber() == revision && stored.GetVersions()[build].GetStatus() == status && stored.GetRoutingConfig().GetRevisionNumber() == revision {
						return
					}
					if time.Now().After(deadline) {
						t.Fatalf("revision %d deployment %v matching %v", revision, d, stored)
					}
					time.Sleep(200 * time.Millisecond)
				}
			}
			wait(0, enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE)
			if describe().TaskQueueFamilies[family] == nil {
				t.Fatal("missing poller family")
			}
			info, err := cli.DescribeWorkflowExecution(ctx, version, "")
			if err != nil {
				t.Fatal(err)
			}
			firstVersion = info.WorkflowExecutionInfo.FirstRunId
			if firstVersion == "" {
				t.Fatal("missing first version run")
			}
			var manager deploymentspb.SetManagerIdentityResponse
			if err := update(parent, workerdeployment.SetManagerIdentity, &deploymentspb.SetManagerIdentityArgs{Identity: "operator", ManagerIdentity: "operator", ConflictToken: before.ConflictToken}, &manager); err != nil {
				t.Fatal(err)
			}
			reject(workerdeployment.SetRampingVersion, &deploymentspb.SetRampingVersionArgs{Version: key, Percentage: 25, Identity: "other"}, "ManagerIdentity")
			reject(workerdeployment.SetRampingVersion, &deploymentspb.SetRampingVersionArgs{Version: key, Percentage: 25, Identity: "operator", ConflictToken: before.ConflictToken}, "conflict token mismatch")
			checkManager := func(owner string) {
				t.Helper()
				checkToken(workerdeployment.SetManagerIdentity, "manager-"+owner, &deploymentspb.SetManagerIdentityArgs{Identity: "operator", ManagerIdentity: "operator"}, deployment().ConflictToken, "no change")
			}
			token := manager.ConflictToken
			for i, percent := range []float32{25, 50} {
				if i == 1 {
					next(startGo)
				}
				checkManager([]string{"Rust", "Go"}[i])
				var response deploymentspb.SetRampingVersionResponse
				args := &deploymentspb.SetRampingVersionArgs{Identity: "operator", Version: key, Percentage: percent, ConflictToken: token}
				if err := update(parent, workerdeployment.SetRampingVersion, args, &response); err != nil {
					t.Fatal(err)
				}
				if len(response.ConflictToken) == 0 || bytes.Equal(response.ConflictToken, token) || response.PreviousPercentage != float32(i*25) || (i == 1 && response.PreviousVersion != key) {
					t.Fatalf("ramp response %v", &response)
				}
				token = response.ConflictToken
				wait(int64(i+1), enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING)
				if got := deployment().RoutingConfig; got.RampingVersion != key || got.RampingVersionPercentage != percent {
					t.Fatalf("ramp %v", got)
				}
				reject(workerdeployment.SetRampingVersion, args, "no change")
				checkToken(workerdeployment.SetRampingVersion, fmt.Sprintf("ramp-%d", i), args, token, "version already ramping, no change")
			}
			next(rust)
			var promoted deploymentspb.SetCurrentVersionResponse
			if err := update(parent, workerdeployment.SetCurrentVersion, &deploymentspb.SetCurrentVersionArgs{Identity: "operator", Version: key, ConflictToken: token}, &promoted); err != nil {
				t.Fatal(err)
			}
			if promoted.PreviousVersion != "__unversioned__" || len(promoted.ConflictToken) == 0 || bytes.Equal(promoted.ConflictToken, token) {
				t.Fatalf("promotion %v", &promoted)
			}
			wait(3, enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT)
			checkCurrent := func(owner string) {
				t.Helper()
				checkToken(workerdeployment.SetCurrentVersion, "current-"+owner, &deploymentspb.SetCurrentVersionArgs{Identity: "operator", Version: key}, promoted.ConflictToken, "no change")
			}
			checkCurrent("Rust")
			reject(workerdeployment.SetRampingVersion, &deploymentspb.SetRampingVersionArgs{Version: key, Percentage: 10, Identity: "operator"}, "already current")
			next(startGo)
			checkCurrent("Go")
			final := deployment()
			if !bytes.Equal(final.ConflictToken, promoted.ConflictToken) || final.RoutingConfig.CurrentVersion != key || final.RoutingConfig.RampingVersion != "" || describe().Status != enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT {
				t.Fatalf("Go takeover %v", final)
			}
			target, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "deployment-pinned-" + name, TaskQueue: family, VersioningOverride: &client.PinnedVersioningOverride{Version: worker.WorkerDeploymentVersion{DeploymentName: name, BuildID: build}}}, pinnedExecution)
			if err != nil {
				t.Fatal(err)
			}
			visible := func(expected int64) {
				t.Helper()
				for {
					result, err := cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: env.Namespace, Query: "TemporalWorkerDeploymentVersion = '" + name + ":" + build + "' AND TemporalWorkflowVersioningBehavior = 'Pinned' AND ExecutionStatus = 'Running'"})
					if err != nil {
						t.Fatal(err)
					}
					if result.Count == expected {
						return
					}
					time.Sleep(200 * time.Millisecond)
				}
			}
			visible(1)
			next(rust)
			remove := &deploymentspb.DeleteVersionArgs{Identity: "operator", Version: key}
			reject(workerdeployment.DeleteVersion, remove, "current or ramping")
			var demoted deploymentspb.SetCurrentVersionResponse
			if err := update(parent, workerdeployment.SetCurrentVersion, &deploymentspb.SetCurrentVersionArgs{Identity: "operator", Version: "__unversioned__", ConflictToken: promoted.ConflictToken}, &demoted); err != nil {
				t.Fatal(err)
			}
			if demoted.PreviousVersion != key || len(demoted.ConflictToken) == 0 || bytes.Equal(demoted.ConflictToken, promoted.ConflictToken) {
				t.Fatalf("demotion %v", &demoted)
			}
			wait(4, enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING)
			if v := describe(); v.LastDeactivationTime == nil || v.CurrentSinceTime != nil || deployment().RoutingConfig.CurrentVersion != "__unversioned__" {
				t.Fatalf("demoted version %v", v)
			}
			// The first visibility check sends sync-version-summary even when
			// the status stays draining. Observe it on both workflows before
			// taking the immutable snapshots around rejected updates.
			initial := deployment().GetVersions()[key].GetDrainageInfo()
			for {
				v := describe()
				if v.Status != enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING {
					t.Fatalf("premature drainage %v", v)
				}
				published := deployment().GetVersions()[key].GetDrainageInfo()
				if !proto.Equal(v.DrainageInfo.LastCheckedTime, v.DrainageInfo.LastChangedTime) && proto.Equal(published, v.DrainageInfo) {
					t.Logf("draining %s before visibility sync %v published %v", key, initial, published)
					break
				}
				time.Sleep(200 * time.Millisecond)
			}
			reject(workerdeployment.DeleteVersion, remove, "it is draining")
			remove.SkipDrainage = true
			reject(workerdeployment.DeleteVersion, remove, "active pollers")
			next(startGo)
			if describe().Status != enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING {
				t.Fatal("Go lost drainage")
			}
			if err := cli.CancelWorkflow(ctx, target.GetID(), target.GetRunID()); err != nil {
				t.Fatal(err)
			}
			visible(0)
			wait(4, enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED)
			next(rust)
			if describe().Status != enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED {
				t.Fatal("Rust lost drained status")
			}
			// Use a separate, never-polled family. A stopped worker remains in Matching's poller cache.
			const spare = "build-spare"
			unused := "deployment-unused-" + name
			spareKey := name + "." + spare
			deletedID = workerdeployment.GenerateVersionWorkflowID(name, spare)
			var created deploymentspb.CreateWorkerDeploymentVersionResponse
			if err := update(parent, workerdeployment.CreateWorkerDeploymentVersion, &deploymentspb.CreateWorkerDeploymentVersionArgs{Identity: "operator", Version: spareKey, RequestId: "cbcdf778-8ca4-4b70-a504-ec95a1cbcc44"}, &created); err != nil {
				t.Fatal(err)
			}
			deletedStart = current(deletedID)
			if err := update(deletedID, workerdeployment.RegisterWorkerInDeploymentVersion, &deploymentspb.RegisterWorkerInVersionArgs{TaskQueueName: unused, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, MaxTaskQueues: 10, Version: spareKey, RoutingConfig: deployment().RoutingConfig}, nil); err != nil {
				t.Fatal(err)
			}
			present := func() bool {
				t.Helper()
				response, err := matching.GetTaskQueueUserData(ctx, &matchingservice.GetTaskQueueUserDataRequest{NamespaceId: namespaceID, TaskQueue: unused, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW})
				if err != nil {
					t.Fatal(err)
				}
				data := response.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData()
				return data.GetDeploymentsData()[name].GetVersions()[spare] != nil
			}
			// Revisioned registration schedules its Matching write asynchronously.
			// Continuation waits for that write, so check the exact stored version afterwards.
			for current(deletedID) == deletedStart {
				time.Sleep(200 * time.Millisecond)
			}
			if !present() {
				t.Fatal("missing revisioned spare registration after continuation")
			}
			var controllerRun client.WorkflowRun
			if signalMode {
				// Restore a version with an existing controller. The Go controller
				// runs on a separate queue and serves its production query and delete update.
				controllerQueue := "eval-controller"
				cw := worker.New(cli, controllerQueue, worker.Options{})
				cw.RegisterWorkflowWithOptions(evalController, workflow.RegisterOptions{Name: wci.WorkerControllerInstanceWorkflowType})
				if err := cw.Start(); err != nil {
					t.Fatal(err)
				}
				defer cw.Stop()
				controllerID := wciclient.GenerateWorkerControllerInstanceWorkflowID(&deploymentpb.WorkerDeploymentVersion{DeploymentName: name, BuildId: spare})
				checked := time.Now().UTC().Truncate(time.Millisecond)
				types := []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW}
				spec := &wci.WorkerControllerInstanceSpec{ScalingGroupSpecs: map[string]wci.ScalingGroupSpec{"primary": {TaskTypes: types, Compute: wci.ComputeProviderSpec{ProviderType: wci.ComputeProviderTypeTestInvoke}}}}
				controllerRun, err = cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: controllerID, TaskQueue: controllerQueue}, wci.WorkerControllerInstanceWorkflowType, &wci.WorkerControllerInstanceWorkflowArgs{
					NamespaceName: env.Namespace, NamespaceId: namespaceID, DeploymentName: name, BuildId: spare, State: &wci.WorkerControllerInstanceLocalState{Spec: spec, ValidationStatus: wci.NewValidationStatusFailed(checked, "provider unavailable")},
				})
				if err != nil {
					t.Fatal(err)
				}
				var live wci.QueryDescribeWorkerControllerInstanceResponse
				query(controllerID, wci.QueryDescribeWorkerControllerInstance, &live)
				if live.ValidationStatus == nil || live.ValidationStatus.ErrMessage != "provider unavailable" {
					t.Fatalf("controller state %+v", live)
				}
				spareState := func() *deploymentspb.VersionLocalState {
					var v deploymentspb.QueryDescribeVersionResponse
					query(deletedID, workerdeployment.QueryDescribeVersion, &v)
					return v.VersionState
				}
				configured := spareState()
				configured.ComputeConfig = &computepb.ComputeConfigSummary{ScalingGroups: map[string]*computepb.ComputeConfigScalingGroupSummary{"primary": {TaskQueueTypes: types, ProviderType: string(wci.ComputeProviderTypeTestInvoke)}}}
				if err := cli.SignalWorkflow(ctx, deletedID, "", workerdeployment.ForceCANSignalName, &deploymentspb.ForceCANVersionSignalArgs{OverrideState: configured}); err != nil {
					t.Fatal(err)
				}
				checkStatus := func(at time.Time, reason string) {
					t.Helper()
					for deadline := time.Now().Add(15 * time.Second); ; {
						v := spareState()
						summary := deployment().Versions[spareKey]
						pv := v.GetComputeStatus().GetProviderValidation()
						if pv != nil && pv.GetLastCheckTime().AsTime().Equal(at) && pv.ErrorMessage == reason && proto.Equal(v.ComputeStatus, summary.GetComputeStatus()) && proto.Equal(configured.ComputeConfig, summary.GetComputeConfig()) {
							return
						}
						if time.Now().After(deadline) {
							t.Fatalf("controller projection version %v parent %v", v, summary)
						}
						time.Sleep(150 * time.Millisecond)
					}
				}
				checkStatus(checked, "provider unavailable")
				next(startGo)
				checkStatus(checked, "provider unavailable")
				recovered := checked.Add(time.Second)
				if err := cli.SignalWorkflow(ctx, deletedID, "", "sync-validation-status", wci.NewValidationStatusSuccess(recovered)); err != nil {
					t.Fatal(err)
				}
				checkStatus(recovered, "")
				next(rust)
				checkStatus(recovered, "")
				failed := recovered.Add(time.Second)
				if err := cli.SignalWorkflow(ctx, deletedID, "", "sync-validation-status", wci.NewValidationStatusFailed(failed, "provider rejected")); err != nil {
					t.Fatal(err)
				}
				checkStatus(failed, "provider rejected")
			}
			deletion := &deploymentspb.DeleteVersionArgs{Identity: "operator", Version: spareKey}
			if err := update(parent, workerdeployment.DeleteVersion, deletion, nil); err != nil {
				t.Fatal(err)
			}
			for {
				d, err := cli.DescribeWorkflowExecution(ctx, deletedID, "")
				if err != nil {
					t.Fatal(err)
				}
				if d.WorkflowExecutionInfo.Status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
					break
				}
				time.Sleep(200 * time.Millisecond)
			}
			if controllerRun != nil {
				if err := controllerRun.Get(ctx, nil); err != nil {
					t.Fatalf("controller did not complete: %v", err)
				}
			}
			if present() {
				t.Fatal("Matching retained deleted version")
			}
			reject(workerdeployment.DeleteVersion, deletion, "not found in deployment")
			next(startGo)
			if got := deployment(); got.Versions[spareKey] != nil || got.Versions[key].GetStatus() != enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED || !bytes.Equal(got.ConflictToken, demoted.ConflictToken) {
				t.Fatalf("Go deletion takeover %v", got)
			}

		} else {
			before := deployment()
			next(rustKilled)
			create := &deploymentspb.CreateWorkerDeploymentVersionArgs{
				Version: key, Identity: "creator", RequestId: "fd2a823d-90c1-47ed-88ad-f697290a426c",
			}
			var created deploymentspb.CreateWorkerDeploymentVersionResponse
			if err := update(parent, workerdeployment.CreateWorkerDeploymentVersion, create, &created); err != nil {
				t.Fatal(err)
			}
			firstVersion = current(version)
			if got := describe(); got.GetVersion().GetBuildId() != build || got.GetLastModifierIdentity() != "creator" ||
				got.GetStatus() != enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CREATED {
				t.Fatalf("version start: %v", got)
			}
			next(startGo)
			after := deployment()
			if after.GetVersions()[key].GetCreateRequestId() != create.RequestId || !bytes.Equal(before.ConflictToken, after.ConflictToken) {
				t.Fatalf("Go lost deployment state: %v", after)
			}
			if err := update(parent, workerdeployment.CreateWorkerDeploymentVersion, create, &created); err != nil {
				t.Fatal(err)
			}
			payload := &commonpb.Payload{Metadata: map[string][]byte{"encoding": []byte("binary/plain")}, Data: []byte{0, 255, 42}}
			var meta deploymentspb.UpdateVersionMetadataResponse
			if err := update(version, workerdeployment.UpdateVersionMetadata, &deploymentspb.UpdateVersionMetadataArgs{
				Identity: "go", UpsertEntries: map[string]*commonpb.Payload{"keep": payload, "drop": payload},
			}, &meta); err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(describe().Metadata, meta.Metadata) {
				t.Fatal("Go metadata mismatch")
			}
			next(rust)
			if got := describe(); !proto.Equal(got.Metadata, meta.Metadata) || got.LastModifierIdentity != "go" {
				t.Fatalf("Rust lost Go metadata: %v", got)
			}
			if err := update(version, workerdeployment.UpdateVersionMetadata, &deploymentspb.UpdateVersionMetadataArgs{
				Identity: "rust", RemoveEntries: []string{"drop", "missing"},
			}, &meta); err != nil {
				t.Fatal(err)
			}
			if len(meta.Metadata.GetEntries()) != 1 || !proto.Equal(meta.Metadata.GetEntries()["keep"], payload) {
				t.Fatalf("metadata removal: %v", &meta)
			}
			if err := update(parent, workerdeployment.DeleteDeployment, nil, nil); err == nil || !strings.Contains(err.Error(), "deployment has versions") {
				t.Fatalf("nonempty deletion: %v", err)
			}
			checkLimit("Rust", 0)
			const applicationQueue = "deployment-routing-target"
			register := &deploymentspb.RegisterWorkerInVersionArgs{
				TaskQueueName: applicationQueue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, MaxTaskQueues: 10, Version: key,
			}
			if err := update(version, workerdeployment.RegisterWorkerInDeploymentVersion, register, nil); err != nil {
				t.Fatal(err)
			}
			if got := describe(); got.GetStatus() != enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE || len(got.TaskQueueFamilies) != 1 {
				t.Fatalf("registration: %v", got)
			}
			checkLimit("Rust", 1)
			checkRouting := func(status enumspb.WorkerDeploymentVersionStatus, percentage float32) {
				t.Helper()
				userData, err := matching.GetTaskQueueUserData(ctx, &matchingservice.GetTaskQueueUserDataRequest{
					NamespaceId: namespaceID, TaskQueue: applicationQueue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				})
				if err != nil {
					t.Fatal(err)
				}
				data := userData.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData()
				for _, item := range data.GetVersions() {
					if item.GetVersion().GetBuildId() == build && item.GetVersion().GetDeploymentName() == name && item.Status == status && item.RampPercentage == percentage {
						return
					}
				}
				t.Fatalf("matching has no version with status %v at %v: %v", status, percentage, data)
			}
			ramp := timestamppb.Now()
			var routed deploymentspb.SyncVersionStateResponse
			if err := update(version, workerdeployment.SyncVersionState, &deploymentspb.SyncVersionStateUpdateArgs{
				RoutingUpdateTime: ramp, RampingSinceTime: ramp, RampPercentage: 25,
			}, &routed); err != nil {
				t.Fatal(err)
			}
			if routed.GetSummary().GetStatus() != enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING {
				t.Fatalf("missing ramp: %v", &routed)
			}
			checkRouting(enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING, 25)
			checkSync := func(owner string) {
				t.Helper()
				before := describe()
				args := &deploymentspb.SyncVersionStateUpdateArgs{RoutingUpdateTime: ramp, RampingSinceTime: ramp, RampPercentage: 25}
				actual := rawFailure(version, workerdeployment.SyncVersionState, "sync-"+owner, args, "errNoChange", "no change")
				want := &deploymentspb.SyncVersionStateResponse{VersionState: before}
				dc := converter.GetDefaultDataConverter()
				expected, err := dc.ToPayloads(want)
				if err != nil || len(actual.GetPayloads()) != 1 {
					t.Fatalf("%s malformed sync details: %v, %v", owner, actual, err)
				}
				// Compare metadata exactly and decode the entire state independently of JSON map order.
				expected.Payloads[0].Data = actual.Payloads[0].Data
				var got deploymentspb.SyncVersionStateResponse
				if err := dc.FromPayloads(actual, &got); err != nil || !proto.Equal(actual, expected) || !proto.Equal(&got, want) || !proto.Equal(before, describe()) {
					t.Fatalf("%s sync rejection: got %v, want %v, %v", owner, actual, want, err)
				}
			}
			checkSync("Rust")
			next(startGo)
			if got := describe(); got.RampPercentage != 25 || !proto.Equal(got.FirstActivationTime, ramp) || got.LastModifierIdentity != "rust" ||
				!proto.Equal(got.Metadata, meta.Metadata) {
				t.Fatalf("Go lost Rust ramp or metadata: %v", got)
			}
			checkLimit("Go", 1)
			checkSync("Go")
			promoted := timestamppb.Now()
			if err := update(version, workerdeployment.SyncVersionState, &deploymentspb.SyncVersionStateUpdateArgs{
				RoutingUpdateTime: promoted, CurrentSinceTime: promoted,
			}, &routed); err != nil {
				t.Fatal(err)
			}
			next(rust)
			checkRouting(enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, 0)
			got := describe()
			if got.Status != enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT || got.RampingSinceTime != nil ||
				!proto.Equal(got.LastCurrentTime, promoted) || !proto.Equal(got.FirstActivationTime, ramp) {
				t.Fatalf("Rust lost Go promotion: %v", got)
			}
			if err := cli.SignalWorkflow(ctx, parent, "", workerdeployment.SyncVersionSummarySignal, routed.Summary); err != nil {
				t.Fatal(err)
			}
			for deadline := time.Now().Add(30 * time.Second); ; {
				summary := deployment().GetVersions()[key]
				if summary.GetStatus() == enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT && summary.GetCreateRequestId() == create.RequestId {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("missing summary: %v", summary)
				}
				time.Sleep(200 * time.Millisecond)
			}
			next(startGo)
			// Run the revision-based path on both workers. Neither update waits for propagation.
			if !proto.Equal(got, describe()) || deployment().GetVersions()[key].GetCreateRequestId() != create.RequestId {
				t.Fatal("state changed across final Go takeover")
			}
			// Register another family with revisioned data, then propagate to both families.
			next(rust)
			secondQueue := applicationQueue + "-async"
			external := &deploymentpb.WorkerDeploymentVersion{DeploymentName: name, BuildId: build}
			initial := &deploymentpb.RoutingConfig{
				CurrentDeploymentVersion: external, CurrentVersion: key, CurrentVersionChangedTime: promoted, RevisionNumber: 10,
			}
			waitForRun := func(id, previous string) {
				t.Helper()
				for deadline := time.Now().Add(30 * time.Second); current(id) == previous; {
					if time.Now().After(deadline) {
						t.Fatalf("%s did not continue after propagation", id)
					}
					time.Sleep(200 * time.Millisecond)
				}
			}
			prior := current(version)
			if err := update(version, workerdeployment.RegisterWorkerInDeploymentVersion, &deploymentspb.RegisterWorkerInVersionArgs{
				TaskQueueName: secondQueue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, MaxTaskQueues: 10, Version: key, RoutingConfig: initial,
			}, nil); err != nil {
				t.Fatal(err)
			}
			waitForRun(version, prior)
			for i, status := range []enumspb.WorkerDeploymentVersionStatus{
				enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING, enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT,
			} {
				if i == 1 {
					next(startGo)
				}
				checkLimit([]string{"Rust", "Go"}[i], 2)
				changed := timestamppb.Now()
				routing := &deploymentpb.RoutingConfig{
					RevisionNumber: int64(11 + i), CurrentVersionChangedTime: changed,
					RampingVersionChangedTime: changed, RampingVersionPercentageChangedTime: changed,
				}
				args := &deploymentspb.SyncVersionStateUpdateArgs{RoutingUpdateTime: changed, RoutingConfig: routing}
				if i == 0 {
					routing.RampingDeploymentVersion, routing.RampingVersion, routing.RampingVersionPercentage = external, key, 30
					routing.CurrentVersion = "__unversioned__"
					args.RampingSinceTime, args.RampPercentage = changed, 30
				} else {
					routing.CurrentDeploymentVersion, routing.CurrentVersion = external, key
					args.CurrentSinceTime = changed
				}
				oldParent, oldVersion := current(parent), current(version)
				if err := update(version, workerdeployment.SyncVersionState, args, &routed); err != nil {
					t.Fatal(err)
				}
				waitForRun(version, oldVersion)
				waitForRun(parent, oldParent)
				for _, family := range []string{applicationQueue, secondQueue} {
					response, err := matching.GetTaskQueueUserData(ctx, &matchingservice.GetTaskQueueUserDataRequest{
						NamespaceId: namespaceID, TaskQueue: family, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
					})
					if err != nil {
						t.Fatal(err)
					}
					stored := response.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[name]
					entry := stored.GetVersions()[build]
					if entry.GetStatus() != status || entry.GetRevisionNumber() != int64(i+1) || stored.GetRoutingConfig().GetRevisionNumber() != routing.RevisionNumber {
						t.Fatalf("wrong propagated revision for %s: %v", family, stored)
					}
				}
			}
			next(rust)
			if v := describe(); v.RevisionNumber != 2 || v.Status != enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT || len(v.TaskQueueFamilies) != 2 {
				t.Fatalf("wrong final revision: %v", v)
			}
			// Register through the real version workflow. Each write closes a
			// run that both replay engines must accept below.
			for count := 3; count <= 14; count++ {
				family := fmt.Sprintf("limit-family-%02d", count)
				if count == 7 || count == 14 {
					// Force both sides of the 63/64 and 127/128 boundaries.
					state := describe()
					word := count / 7
					for trial := 0; ; trial++ {
						if trial == 10000 {
							t.Fatalf("no boundary fixture for %d families", count)
						}
						family = fmt.Sprintf("limit-%d-界-%d", count, trial)
						state.TaskQueueFamilies[family] = state.TaskQueueFamilies[applicationQueue]
						words := workerdeployment.FamilySummaryForEval(state).BloomFilterWords
						delete(state.TaskQueueFamilies, family)
						if len(words) == word+1 && words[word-1] < 0 && words[word]&1 != 0 {
							break
						}
					}
				}
				previous := current(version)
				if err := update(version, workerdeployment.RegisterWorkerInDeploymentVersion, &deploymentspb.RegisterWorkerInVersionArgs{
					TaskQueueName: family, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, MaxTaskQueues: 14, Version: key,
					RoutingConfig: deployment().RoutingConfig,
				}, nil); err != nil {
					t.Fatal(err)
				}
				waitForRun(version, previous)
				if count == 6 || count == 7 || count == 13 || count == 14 {
					checkLimit("Rust", count)
					snapshot := describe()
					next(startGo)
					checkLimit("Go", count)
					next(rust)
					if !proto.Equal(snapshot, describe()) {
						t.Fatalf("%d families changed across Rust-Go-Rust handoff", count)
					}
				}
			}
		}
		stop()
		stop = func() {}
		chains := map[string]string{parent: first, version: firstVersion}
		if deletedID != "" {
			chains[deletedID] = deletedStart
		}
		sawDemotion := false
		sawDescribe := false
		for id, start := range chains {
			last := current(id)
			if id == deletedID {
				last = ""
			}
			count := 0
			for runID := start; runID != last; {
				if runID == "" || count > 20 {
					t.Fatalf("broken continuation chain for %s", id)
				}
				events := cli.GetWorkflowHistory(ctx, id, runID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				history := &historypb.History{}
				runID = ""
				for events.HasNext() {
					event, err := events.Next()
					if err != nil {
						t.Fatal(err)
					}
					history.Events = append(history.Events, event)
					if event.GetSignalExternalWorkflowExecutionInitiatedEventAttributes().GetSignalName() == "demote-version" {
						sawDemotion = true
					}
					if event.GetActivityTaskScheduledEventAttributes().GetActivityType().GetName() == "DescribeWorkerControllerInstanceStatus" {
						sawDescribe = true
					}
					if failed := event.GetWorkflowTaskFailedEventAttributes(); failed != nil {
						t.Fatalf("%s failed task: %v", id, failed)
					}
					if next := event.GetWorkflowExecutionContinuedAsNewEventAttributes(); next != nil {
						runID = next.NewExecutionRunId
					}
				}
				replayer := worker.NewWorkflowReplayer()
				replayer.RegisterWorkflowWithOptions(evalDeployment, workflow.RegisterOptions{Name: workerdeployment.WorkerDeploymentWorkflowType})
				replayer.RegisterWorkflowWithOptions(evalDeploymentVersion, workflow.RegisterOptions{Name: workerdeployment.WorkerDeploymentVersionWorkflowType})
				if err := replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), history); err != nil {
					t.Fatalf("Go replay %s run %d: %v", id, count, err)
				}
				data, err := proto.Marshal(history)
				if err != nil {
					t.Fatal(err)
				}
				cmd := rustCommand("--replay")
				cmd.Stdin = bytes.NewReader(data)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("Rust replay %s run %d: %v: %s", id, count, err, out)
				}
				count++
			}
			if id == deletedID && count < 2 || automatic && id != deletedID && count < 4 || !automatic && ((id == parent && count != 5) || (id == version && count != 20)) {
				t.Fatalf("unexpected closed runs for %s: %d", id, count)
			}
		}
		if sawDemotion != signalMode || sawDescribe != signalMode {
			t.Fatalf("wrong history mode signal=%v describe=%v", sawDemotion, sawDescribe)
		}

	}
	t.Run("deployment-version", func(t *testing.T) { deploymentCase(t, false) })
	t.Run("deployment-parent", func(t *testing.T) { deploymentCase(t, true) })
	t.Run("deployment-controller", func(t *testing.T) { signalMode = true; deploymentCase(t, true) })
}

func evalDeploymentVersion(ctx workflow.Context, args *deploymentspb.WorkerDeploymentVersionWorkflowArgs) error {
	return workerdeployment.VersionWorkflow(ctx, func() workerdeployment.DeploymentWorkflowVersion {
		return workerdeployment.VersionDataRevisionNumber
	}, func() time.Duration { return 3 * time.Second }, func() time.Duration { return 4 * time.Second }, args)
}

func evalDeployment(ctx workflow.Context, args *deploymentspb.WorkerDeploymentWorkflowArgs) error {
	return workerdeployment.Workflow(ctx, func() workerdeployment.DeploymentWorkflowVersion {
		return workerdeployment.VersionDataRevisionNumber
	}, func() int { return 100 }, func() bool { return false }, args)
}

func evalController(ctx workflow.Context, args *wci.WorkerControllerInstanceWorkflowArgs) error {
	return controller.Workflow(ctx, func() controller.WorkerControllerInstanceWorkflowVersion {
		return controller.CheckWorkerControllerEnabledVersion
	}, func() bool { return false }, func() int { return 100 }, func() time.Duration { return time.Hour }, args, &controller.Activities{})
}

// Hold each activity token outside the workflow workers. This proves a new
// owner can consume the previous owner's commands without touching a namespace.
func verifyRestore(t *testing.T, ctx context.Context, cli client.Client, namespace, namespaceID string, rustCommand func(...string) *exec.Cmd) {
	for _, first := range []string{goScheduler, rustScheduler} {
		for _, outcome := range []string{"success", "refresh-stopped", "complete-stopped"} {
			t.Run(first+"-"+outcome, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(ctx, time.Minute)
				defer cancel()
				queue := "restore-" + first + "-" + outcome
				start := func(owner string) func() {
					t.Helper()
					if owner == goScheduler {
						w := worker.New(cli, queue, worker.Options{Identity: owner, LocalActivityWorkerOnly: true})
						w.RegisterWorkflowWithOptions(restorenamespace.RestoreNamespaceWorkflow, workflow.RegisterOptions{Name: restorenamespace.WorkflowName})
						if err := w.Start(); err != nil {
							t.Fatal(err)
						}
						return w.Stop
					}
					cmd := rustCommand("--restore-only")
					cmd.Env = append(cmd.Env, "TASK_QUEUE="+queue)
					cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
					if err := cmd.Start(); err != nil {
						t.Fatal(err)
					}
					return func() {
						_ = cmd.Process.Kill()
						_ = cmd.Wait()
					}
				}
				second := rustScheduler
				if first == rustScheduler {
					second = goScheduler
				}
				stop := start(first)
				defer func() { stop() }()
				job := restorenamespace.RestoreJobInput{NamespaceID: namespaceID, RestoreID: queue, RestoreVersion: 9007199254740993}
				id := restorenamespace.WorkflowID(namespaceID, queue)
				run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue}, restorenamespace.WorkflowName, job)
				if err != nil {
					t.Fatal(err)
				}
				input, err := sdk.PreferProtoDataConverter.ToPayloads(job)
				if err != nil {
					t.Fatal(err)
				}
				poll := func(name string) []byte {
					t.Helper()
					task, err := cli.WorkflowService().PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
						Namespace: namespace, TaskQueue: &taskqueuepb.TaskQueue{Name: queue}, Identity: "restore-probe",
					})
					if err != nil || task.GetActivityType().GetName() != name || task.GetWorkflowExecution().GetRunId() != run.GetRunID() || !proto.Equal(task.GetInput(), input) || task.GetAttempt() != 1 {
						t.Fatalf("expected %s: %v %v", name, task, err)
					}
					return task.TaskToken
				}
				token := poll(restorenamespace.RefreshExecutionsActivityName)
				stop()
				stop = func() {}
				stop = start(second)
				stats := restorenamespace.RefreshStats{TotalEstimate: 23, ProcessedCount: 21, SkippedCount: 3, RefreshStartTime: time.Unix(1700000000, 123456789).UTC()}
				var got restorenamespace.RefreshStats
				if outcome != "refresh-stopped" {
					if err := cli.CompleteActivity(ctx, token, stats, nil); err != nil {
						t.Fatal(err)
					}
					token = poll(restorenamespace.CompleteRestoreActivityName)
					stop()
					stop = func() {}
					stop = start(first)
				}
				var cause error
				if outcome != "success" {
					cause = temporal.NewNonRetryableApplicationError("superseded", "NamespaceRestoreStopped", nil)
				}
				if err := cli.CompleteActivity(ctx, token, nil, cause); err != nil {
					t.Fatal(err)
				}
				err = run.Get(ctx, &got)
				if cause != nil {
					var app *temporal.ApplicationError
					if !errors.As(err, &app) || app.Type() != "NamespaceRestoreStopped" || !app.NonRetryable() || app.Message() != "superseded" {
						t.Fatalf("restore failure: %v", err)
					}
				} else if err != nil || got != stats {
					t.Fatalf("restore result: %+v %v", got, err)
				}
				history := &historypb.History{}
				events := cli.GetWorkflowHistory(ctx, id, run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				var owners []string
				activities, memos := 0, 0
				wantStats, err := sdk.PreferProtoDataConverter.ToPayload(stats)
				if err != nil {
					t.Fatal(err)
				}
				for events.HasNext() {
					e, err := events.Next()
					if err != nil {
						t.Fatal(err)
					}
					history.Events = append(history.Events, e)
					if e.GetWorkflowTaskFailedEventAttributes() != nil {
						t.Fatal(e)
					}
					if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
						owners = append(owners, a.Identity)
					}
					if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
						activities++
						r := a.RetryPolicy
						if activities == 1 {
							if a.StartToCloseTimeout.AsDuration() != 20*365*24*time.Hour || a.HeartbeatTimeout.AsDuration() != time.Minute || r.InitialInterval.AsDuration() != 10*time.Second || r.BackoffCoefficient != 1.7 || r.MaximumInterval.AsDuration() != 5*time.Minute {
								t.Fatal(a)
							}
						} else if memos != 1 || a.StartToCloseTimeout.AsDuration() != time.Minute || a.HeartbeatTimeout.AsDuration() != 0 || r.InitialInterval.AsDuration() != time.Second || r.BackoffCoefficient != 2 || r.MaximumInterval.AsDuration() != time.Minute {
							t.Fatal(a)
						}
					}
					if a := e.GetWorkflowPropertiesModifiedEventAttributes(); a != nil {
						memos++
						if !proto.Equal(a.UpsertedMemo.Fields[restorenamespace.StatsMemoKey], wantStats) {
							t.Fatal(a)
						}
					}
				}
				want := []string{first, second}
				if outcome != "refresh-stopped" {
					want = append(want, first)
				}
				if strings.Join(owners, ",") != strings.Join(want, ",") || activities != len(want)-1 || memos != len(want)-2 {
					t.Fatalf("owners %v, activities %d, memos %d", owners, activities, memos)
				}
				replayer := worker.NewWorkflowReplayer()
				replayer.RegisterWorkflowWithOptions(restorenamespace.RestoreNamespaceWorkflow, workflow.RegisterOptions{Name: restorenamespace.WorkflowName})
				if err := replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), history); err != nil {
					t.Fatal(err)
				}
				encoded, err := proto.Marshal(history)
				if err != nil {
					t.Fatal(err)
				}
				cmd := rustCommand("--replay")
				cmd.Stdin = bytes.NewReader(encoded)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("Rust restore replay: %v %s", err, out)
				}
			})
		}
	}
}
