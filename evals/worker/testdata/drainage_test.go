// Overlaid into the eval command to reuse its server configuration.
package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	batchpb "go.temporal.io/api/batch/v1"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	batchspb "go.temporal.io/server/api/batch/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/chasm/lib/scheduler/migration"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service/worker/batcher"
	"go.temporal.io/server/service/worker/dummy"
	"go.temporal.io/server/service/worker/scheduler"
	"go.temporal.io/server/service/worker/workerdeployment"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const goQueue = "eval-go-drainage"
const rustQueue = "eval-rust-drainage"
const identity = "temporal-system@eval@worker"

// A real frontend job must keep its original system queue, input and memo.
// Only the complete Go service polls that queue. Both SDKs replay its history.
func TestRustFrontendBatchReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	serverEnv, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	impl["frontend"] = cluster.Rust
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")},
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
	cli := env.Client
	if err := c.StopService("worker"); err != nil {
		t.Fatal(err)
	}
	job := "eval-rust-frontend-" + env.Namespace
	target, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: job + "-target", TaskQueue: "batch-replay-target"}, pinnedExecution)
	if err != nil {
		t.Fatal(err)
	}
	svc := cli.WorkflowService()
	_, err = svc.StartBatchOperation(ctx, &workflowservice.StartBatchOperationRequest{
		Namespace: env.Namespace, JobId: job, Reason: "test worker recovery",
		TargetExecutions: []*commonpb.Execution{{BusinessId: target.GetID(), RunId: target.GetRunID(), Type: enumspb.EXECUTION_TYPE_WORKFLOW}},
		Operation: &workflowservice.StartBatchOperationRequest_TerminationOperation{
			TerminationOperation: &batchpb.BatchOperationTermination{Identity: identity},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.StartService(ctx, "worker"); err != nil {
		t.Fatal(err)
	}
	if err := target.Get(ctx, nil); !temporal.IsTerminatedError(err) {
		t.Fatalf("target outcome: %v", err)
	}
	run := cli.GetWorkflow(ctx, job, "")
	if err := run.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	desc, err := svc.DescribeBatchOperation(ctx, &workflowservice.DescribeBatchOperationRequest{Namespace: env.Namespace, JobId: job})
	if err != nil {
		t.Fatal(err)
	}
	if desc.State != enumspb.BATCH_OPERATION_STATE_COMPLETED || desc.CompleteOperationCount != 1 || desc.TotalOperationCount != 1 || desc.FailureOperationCount != 0 {
		t.Fatalf("batch after restart: %v", desc)
	}
	full := &historypb.History{}
	events := cli.GetWorkflowHistory(ctx, job, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		full.Events = append(full.Events, event)
	}
	start := full.Events[0].GetWorkflowExecutionStartedEventAttributes()
	if start.GetTaskQueue().GetName() != "temporal-sys-per-ns-tq" || start.GetWorkflowType().GetName() != batcher.BatchWFTypeProtobufName || string(start.Input.Payloads[0].Metadata["encoding"]) != "json/protobuf" {
		t.Fatalf("unexpected frontend start: %v", start)
	}
	replayHistory(t, ctx, full, "rust-frontend-go-worker")
}

// Exercise the SDK activity registration independently of the workflow's local marker path.
func migrationErrors(ctx workflow.Context, queue, namespaceID, scheduleID string) error {
	act := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{TaskQueue: queue, StartToCloseTimeout: 10 * time.Second, ScheduleToCloseTimeout: 25 * time.Second, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}})
	// History constructs the new scheduler before resolving a sentinel conflict.
	// Give both workers a complete V1 conversion, including invoker and generator.
	now := workflow.Now(ctx)
	req := migration.LegacyToCreateFromMigrationStateRequest(
		&schedulepb.Schedule{
			Spec:     &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}}},
			Policies: &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP},
			State:    &schedulepb.ScheduleState{Paused: true},
			Action: &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{
				StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
					WorkflowId: scheduleID + "-target", WorkflowType: &commonpb.WorkflowType{Name: "waiting"},
					TaskQueue: &taskqueuepb.TaskQueue{Name: queue},
				},
			}},
		},
		&schedulepb.ScheduleInfo{CreateTime: timestamppb.New(now)},
		&schedulespb.InternalState{
			Namespace: workflow.GetInfo(ctx).Namespace, NamespaceId: namespaceID, ScheduleId: scheduleID,
			LastProcessedTime: timestamppb.New(now),
		},
		nil, nil, now,
	)
	req.NamespaceId = "wrong-namespace"
	check := func(want string, permanent bool, reason string) error {
		err := workflow.ExecuteActivity(act, "MigrateScheduleToChasm", req).Get(ctx, nil)
		var failure *temporal.ApplicationError
		if !errors.As(err, &failure) || failure.Type() != want || failure.NonRetryable() != permanent || !strings.Contains(failure.Message(), reason) {
			return temporal.NewNonRetryableApplicationError("unexpected "+want+" response", "migration-check", err)
		}
		return nil
	}
	if err := check("namespace_mismatch", true, "does not match activity namespace ID"); err != nil {
		return err
	}
	req.NamespaceId = namespaceID
	req.State.Backfillers = map[string]*schedulerpb.BackfillerState{"busy": {BackfillId: "busy"}}
	if err := check("migration_deferred_backfill", true, "backfill is in progress"); err != nil {
		return err
	}
	req.State.Backfillers = nil
	return check("serviceerror.Unavailable", false, "blocked by sentinel, will retry")
}

func exerciseSchedule(ctx workflow.Context, queue string) (*commonpb.WorkflowExecution, error) {
	act := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue: queue, StartToCloseTimeout: 20 * time.Second, ScheduleToCloseTimeout: 45 * time.Second, HeartbeatTimeout: 15 * time.Second,
	})
	id := "scheduler-target-" + queue
	start := &schedulespb.StartWorkflowRequest{Request: &workflowservice.StartWorkflowExecutionRequest{
		Namespace: "must-be-overridden", WorkflowId: id, WorkflowType: &commonpb.WorkflowType{Name: "waiting"},
		TaskQueue: &taskqueuepb.TaskQueue{Name: "no-target-worker"}, Identity: identity, RequestId: "start-" + id,
	}}
	var started schedulespb.StartWorkflowResponse
	if err := workflow.ExecuteActivity(act, "StartWorkflow", start).Get(ctx, &started); err != nil {
		return nil, err
	}
	if started.RunId == "" || !started.RealStartTime.IsValid() {
		return nil, temporal.NewNonRetryableApplicationError("missing schedule start information", "invalid", nil)
	}
	target := &commonpb.WorkflowExecution{WorkflowId: id, RunId: started.RunId}
	watch := &schedulespb.WatchWorkflowRequest{Execution: &commonpb.WorkflowExecution{WorkflowId: id}, FirstExecutionRunId: started.RunId}
	var running schedulespb.WatchWorkflowResponse
	if err := workflow.ExecuteActivity(act, "WatchWorkflow", watch).Get(ctx, &running); err != nil {
		return nil, err
	}
	if running.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING || running.CloseTime != nil {
		return nil, temporal.NewNonRetryableApplicationError("not running", "invalid", nil)
	}
	cancel := &schedulespb.CancelWorkflowRequest{Execution: target, RequestId: "cancel-" + id, Identity: identity, Reason: "cancel from schedule"}
	if err := workflow.ExecuteActivity(act, "CancelWorkflow", cancel).Get(ctx, nil); err != nil {
		return nil, err
	}
	watch.LongPoll = true
	done := workflow.ExecuteActivity(act, "WatchWorkflow", watch)
	terminate := &schedulespb.TerminateWorkflowRequest{Execution: target, Identity: identity, Reason: "terminate from schedule"}
	if err := workflow.ExecuteActivity(act, "TerminateWorkflow", terminate).Get(ctx, nil); err != nil {
		return nil, err
	}
	var closed schedulespb.WatchWorkflowResponse
	if err := done.Get(ctx, &closed); err != nil {
		return nil, err
	}
	if closed.Status != enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED || !closed.CloseTime.IsValid() {
		return nil, temporal.NewNonRetryableApplicationError("not terminated", "invalid", nil)
	}
	return target, nil
}

func compareMatching(ctx workflow.Context, name string) ([]bool, error) {
	var results []bool
	for _, queue := range []string{goQueue, rustQueue} {
		act := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			TaskQueue: queue, StartToCloseTimeout: 10 * time.Second, ScheduleToCloseTimeout: 45 * time.Second,
		})
		version := &deploymentspb.WorkerDeploymentVersion{DeploymentName: "eval-sync", BuildId: "build"}
		target := "sync-" + queue
		sync := &deploymentspb.SyncDeploymentVersionUserDataRequest{DeploymentName: version.DeploymentName, Version: version}
		for _, typ := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
			sync.Sync = append(sync.Sync, &deploymentspb.SyncDeploymentVersionUserDataRequest_SyncUserData{
				Name: target, Types: []enumspb.TaskQueueType{typ},
				Data: &deploymentspb.DeploymentVersionData{Version: version, RoutingUpdateTime: timestamppb.New(workflow.Now(ctx))},
			})
		}
		for i, activity := range []string{"SyncDeploymentVersionUserData", "SyncDeploymentVersionUserDataFromWorkerDeployment"} {
			sync.ForgetVersion = i == 1
			var out deploymentspb.SyncDeploymentVersionUserDataResponse
			if err := workflow.ExecuteActivity(act, activity, sync).Get(ctx, &out); err != nil {
				return nil, err
			}
			if len(out.TaskQueueMaxVersions) != 1 || out.TaskQueueMaxVersions[target] != int64(2*(i+1)) {
				return nil, temporal.NewNonRetryableApplicationError("wrong max version", activity, nil, out.TaskQueueMaxVersions)
			}
			if err := workflow.ExecuteActivity(act, "CheckWorkerDeploymentUserDataPropagation", &deploymentspb.CheckWorkerDeploymentUserDataPropagationRequest{TaskQueueMaxVersions: out.TaskQueueMaxVersions}).Get(ctx, nil); err != nil {
				return nil, err
			}
		}
		for _, activity := range []string{"CheckWorkerDeploymentUserDataPropagation", "CheckUnversionedRampUserDataPropagation"} {
			input := &deploymentspb.CheckWorkerDeploymentUserDataPropagationRequest{TaskQueueMaxVersions: map[string]int64{name: 1}}
			if err := workflow.ExecuteActivity(act, activity, input).Get(ctx, nil); err != nil {
				return nil, err
			}
		}
		for _, taskQueue := range []string{name, "absent-queue"} {
			input := &deploymentspb.CheckTaskQueuesHavePollersActivityArgs{
				WorkerDeploymentVersion: &deploymentspb.WorkerDeploymentVersion{DeploymentName: "demo", BuildId: "1.2.3"},
				TaskQueuesAndTypes: map[string]*deploymentspb.CheckTaskQueuesHavePollersActivityArgs_TaskQueueTypes{
					taskQueue: {Types: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW}},
				},
			}
			var found bool
			if err := workflow.ExecuteActivity(act, "CheckIfTaskQueuesHavePollers", input).Get(ctx, &found); err != nil {
				return nil, err
			}
			results = append(results, found)
		}
	}
	return results, nil
}

func compareDrainage(ctx workflow.Context, version *deploymentspb.WorkerDeploymentVersion) ([]*deploymentpb.VersionDrainageInfo, error) {
	var results []*deploymentpb.VersionDrainageInfo
	for _, queue := range []string{goQueue, rustQueue} {
		act := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			TaskQueue: queue, StartToCloseTimeout: 10 * time.Second, ScheduleToCloseTimeout: 45 * time.Second,
		})
		var info deploymentpb.VersionDrainageInfo
		if err := workflow.ExecuteActivity(act, "GetVersionDrainageStatus", version).Get(ctx, &info); err != nil {
			return nil, err
		}
		results = append(results, &info)
	}
	return results, nil
}

func pinnedExecution(ctx workflow.Context) error {
	return workflow.Sleep(ctx, time.Hour)
}

func awaitVisibleCount(t *testing.T, ctx context.Context, cli client.Client, namespace string, expected int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	const query = "TemporalWorkerDeploymentVersion = 'demo:1.2.3' AND TemporalWorkflowVersioningBehavior = 'Pinned' AND ExecutionStatus = 'Running'"
	for {
		response, err := cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: namespace, Query: query})
		if err != nil {
			t.Fatal(err)
		}
		if response.Count == expected {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("visibility count %d, wanted %d", response.Count, expected)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func TestDeploymentDrainage(t *testing.T) {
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
		HostPort: cluster.FrontendAddress, Namespace: env.Namespace, Identity: identity, DataConverter: sdk.PreferProtoDataConverter,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	ns, err := cli.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	versions, deployments := workerdeployment.DrainageForEval(env.Namespace, ns.NamespaceInfo.Id, cli, matchingservice.NewMatchingServiceClient(conn))
	historyConn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer historyConn.Close()
	schedule := scheduler.ActivitiesForEval(env.Namespace, ns.NamespaceInfo.Id, cli.WorkflowService(), historyservice.NewHistoryServiceClient(historyConn))
	schedule.SchedulerClient = scheduler.SchedulerForEval(historyConn)
	t.Run("standalone", func(t *testing.T) { verifyStandalone(t, ctx, cli, env.Namespace, ns.NamespaceInfo.Id) })
	for _, owners := range []string{"go-go", "go-rust", "rust-go"} {
		t.Run("batch-restart-"+owners, func(t *testing.T) {
			verifyBatchRestart(t, ctx, cli, env.Namespace, ns.NamespaceInfo.Id, owners, 1, false)
		})
	}
	for _, owners := range []string{"go-go", "go-rust", "rust-go", "rust-rust"} {
		t.Run("batch-concurrent-"+owners, func(t *testing.T) {
			verifyBatchRestart(t, ctx, cli, env.Namespace, ns.NamespaceInfo.Id, owners, 2, false)
		})
		t.Run("batch-cross-page-"+owners, func(t *testing.T) {
			verifyBatchRestart(t, ctx, cli, env.Namespace, ns.NamespaceInfo.Id, owners, 2, true)
		})
	}
	startGo := func(t *testing.T) func() {
		w := worker.New(cli, goQueue, worker.Options{Identity: identity})
		w.RegisterWorkflow(compareDrainage)
		w.RegisterWorkflowWithOptions(dummy.DummyWorkflow, workflow.RegisterOptions{Name: dummy.DummyWFTypeName})
		w.RegisterWorkflow(compareMatching)
		w.RegisterWorkflow(exerciseSchedule)
		w.RegisterWorkflow(migrationErrors)
		w.RegisterActivity(schedule.MigrateScheduleToChasm)
		w.RegisterWorkflowWithOptions(scheduler.SchedulerWorkflow, workflow.RegisterOptions{Name: scheduler.WorkflowType})
		w.RegisterActivityWithOptions(func(ctx context.Context, input *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			info := activity.GetInfo(ctx)
			if strings.HasPrefix(info.WorkflowExecution.ID, "schedule-state-") && info.Attempt == 1 {
				return nil, errors.New("retry the local start once")
			}
			return schedule.StartWorkflow(ctx, input)
		}, activity.RegisterOptions{Name: "StartWorkflow"})
		w.RegisterActivity(schedule.WatchWorkflow)
		w.RegisterActivity(schedule.CancelWorkflow)
		w.RegisterActivity(schedule.TerminateWorkflow)
		w.RegisterWorkflow(pinnedExecution)
		for _, name := range []string{batcher.BatchWFTypeName, batcher.BatchWFTypeProtobufName} {
			w.RegisterWorkflowWithOptions(batcher.BatchWorkflowProtobuf, workflow.RegisterOptions{Name: name})
		}
		w.RegisterActivity(batcher.BatchForEval(env.Namespace, ns.NamespaceInfo.Id, cli).BatchActivityWithProtobuf)
		w.RegisterActivity(versions.GetVersionDrainageStatus)
		w.RegisterActivity(versions.CheckIfTaskQueuesHavePollers)
		w.RegisterActivity(versions.CheckWorkerDeploymentUserDataPropagation)
		w.RegisterActivity(versions.SyncDeploymentVersionUserData)
		w.RegisterActivity(deployments.SyncDeploymentVersionUserDataFromWorkerDeployment)
		w.RegisterActivity(deployments.CheckUnversionedRampUserDataPropagation)
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		return w.Stop
	}
	startRust := func(t *testing.T) func() {
		rust := exec.CommandContext(ctx, os.Getenv("DRAINAGE_WORKER"))
		rust.Env = append(os.Environ(), "TEMPORAL_ADDRESS=http://"+cluster.FrontendAddress, "TEMPORAL_NAMESPACE="+env.Namespace, "DRAINAGE_QUEUE="+rustQueue, "TEMPORAL_IDENTITY="+identity)
		rust.Env = append(rust.Env, "TEMPORAL_NAMESPACE_ID="+ns.NamespaceInfo.Id, "EVAL_SCHEDULE_MIGRATION=1")
		rust.Stdout, rust.Stderr = os.Stdout, os.Stderr
		if err := rust.Start(); err != nil {
			t.Fatal(err)
		}
		return func() {
			if err := rust.Process.Signal(os.Interrupt); err != nil {
				t.Error(err)
			}
			if err := rust.Wait(); err != nil {
				t.Error(err)
			}
		}
	}
	t.Run("batch-empty-handoff", func(t *testing.T) {
		verifyEmptyBatchHandoff(t, ctx, cli, env.Namespace, ns.NamespaceInfo.Id, startGo, startRust)
	})
	start := map[string]func(*testing.T) func(){goQueue: startGo, rustQueue: startRust}
	stop := make(map[string]func())
	for _, queue := range []string{goQueue, rustQueue} {
		stop[queue] = start[queue](t)
		defer func() {
			if stop[queue] != nil {
				stop[queue]()
			}
		}()
	}
	for _, queue := range []string{goQueue, rustQueue} {
		t.Run("migration-errors-"+queue, func(t *testing.T) {
			id := "migration-sentinel-" + queue
			if _, err := schedule.SchedulerClient.CreateSentinel(ctx, &schedulerpb.CreateSentinelRequest{Namespace: env.Namespace, NamespaceId: ns.NamespaceInfo.Id, ScheduleId: id, RequestId: id}); err != nil {
				t.Fatal(err)
			}
			run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "control-" + id, TaskQueue: goQueue}, migrationErrors, queue, ns.NamespaceInfo.Id, id)
			if err != nil {
				t.Fatal(err)
			}
			if err = run.Get(ctx, nil); err != nil {
				t.Fatal(err)
			}
		})
		t.Run("schedule-"+queue, func(t *testing.T) {
			run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "schedule-control-" + queue, TaskQueue: goQueue}, exerciseSchedule, queue)
			if err != nil {
				t.Fatal(err)
			}
			var target commonpb.WorkflowExecution
			if err := run.Get(ctx, &target); err != nil {
				t.Fatal(err)
			}
			events := cli.GetWorkflowHistory(ctx, target.WorkflowId, target.RunId, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			cancelled, terminated := 0, 0
			for events.HasNext() {
				event, err := events.Next()
				if err != nil {
					t.Fatal(err)
				}
				if a := event.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
					if a.Identity != identity || a.Cause != "cancel from schedule" {
						t.Fatalf("cancel attributes: %v", a)
					}
					cancelled++
				}
				if a := event.GetWorkflowExecutionTerminatedEventAttributes(); a != nil {
					if a.Identity != identity || a.Reason != "terminate from schedule" || cancelled != 1 {
						t.Fatalf("termination attributes: %v", a)
					}
					terminated++
				}
			}
			if cancelled != 1 || terminated != 1 {
				t.Fatalf("cancel %d terminated %d", cancelled, terminated)
			}
		})
	}
	for _, queue := range []string{goQueue, rustQueue} {
		t.Run("schedule-state-"+queue, func(t *testing.T) {
			verifyScheduleState(t, ctx, cli, env.Namespace, ns.NamespaceInfo.Id, queue, func() {
				stop[queue]()
				stop[queue] = nil
				stop[queue] = start[queue](t)
			})
		})
	}
	t.Run("schedule-live-handoff", func(t *testing.T) {
		verifyLiveScheduleHandoff(t, ctx, cli, env.Namespace, ns.NamespaceInfo.Id)
	})
	t.Run("visibility", func(t *testing.T) {
		version := worker.WorkerDeploymentVersion{DeploymentName: "demo", BuildID: "1.2.3"}
		const queue = "eval-versioned-worker"
		pinned := worker.New(cli, queue, worker.Options{DeploymentOptions: worker.DeploymentOptions{
			UseVersioning: true, Version: version, DefaultVersioningBehavior: workflow.VersioningBehaviorPinned,
		}})
		pinned.RegisterWorkflow(pinnedExecution)
		if err := pinned.Start(); err != nil {
			t.Fatal(err)
		}
		defer pinned.Stop()
		// Worker.Start returns before matching processes its first versioned poll.
		// Retry only that specific registration race, always with the same workflow ID.
		startCtx, stopStart := context.WithTimeout(ctx, time.Minute)
		defer stopStart()
		var target client.WorkflowRun
		for {
			var startErr error
			target, startErr = cli.ExecuteWorkflow(startCtx, client.StartWorkflowOptions{
				ID: "pinned-execution", TaskQueue: queue, VersioningOverride: &client.PinnedVersioningOverride{Version: version},
			}, pinnedExecution)
			if startErr == nil {
				break
			}
			if !strings.Contains(startErr.Error(), worker_versioning.ErrPinnedVersionNotInTaskQueueSubstring) {
				t.Fatal(startErr)
			}
			select {
			case <-startCtx.Done():
				t.Fatalf("versioned worker did not register: %v", startErr)
			case <-time.After(200 * time.Millisecond):
			}
		}
		awaitVisibleCount(t, ctx, cli, env.Namespace, 1)
		check, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "matching-activities", TaskQueue: goQueue}, compareMatching, queue)
		if err != nil {
			t.Fatal(err)
		}
		var pollers []bool
		if err := check.Get(ctx, &pollers); err != nil {
			t.Fatal(err)
		}
		if len(pollers) != 4 || !pollers[0] || pollers[1] || !pollers[2] || pollers[3] {
			t.Fatalf("Go and Rust versioned and absent pollers: %v", pollers)
		}
		verifyDrainage(t, ctx, cli, "active", "demo", enumspb.VERSION_DRAINAGE_STATUS_DRAINING)
		verifyDrainage(t, ctx, cli, "absent", "missing", enumspb.VERSION_DRAINAGE_STATUS_DRAINED)
		if err := cli.CancelWorkflow(ctx, target.GetID(), target.GetRunID()); err != nil {
			t.Fatal(err)
		}
		if err := target.Get(ctx, nil); !temporal.IsCanceledError(err) {
			t.Fatalf("expected canceled pinned workflow, got %v", err)
		}
		awaitVisibleCount(t, ctx, cli, env.Namespace, 0)
		verifyDrainage(t, ctx, cli, "closed", "demo", enumspb.VERSION_DRAINAGE_STATUS_DRAINED)
	})
	for _, name := range []string{batcher.BatchWFTypeName, batcher.BatchWFTypeProtobufName} {
		for _, queue := range []string{goQueue, rustQueue} {
			t.Run(name+"-"+queue, func(t *testing.T) {
				verifyBatch(t, ctx, cli, env.Namespace, ns.NamespaceInfo.Id, queue, name)
			})
		}
	}
	for _, queue := range []string{goQueue, rustQueue} {
		t.Run("signal-query-"+queue, func(t *testing.T) {
			verifySignalBatch(t, ctx, cli, env.Namespace, ns.NamespaceInfo.Id, queue)
		})
		for _, typ := range []enumspb.ResetType{enumspb.RESET_TYPE_FIRST_WORKFLOW_TASK, enumspb.RESET_TYPE_LAST_WORKFLOW_TASK} {
			t.Run("reset-"+queue+"-"+typ.String(), func(t *testing.T) {
				verifyResetBatch(t, ctx, cli, env.Namespace, ns.NamespaceInfo.Id, queue, typ)
			})
		}
	}
	for _, suffix := range []string{"", "-restart", "-retry"} {
		timers := make(map[string]timerEvents)
		for _, queue := range []string{goQueue, rustQueue} {
			t.Run(queue+suffix, func(t *testing.T) {
				pause := func() {
					stop[queue]()
					stop[queue] = nil
				}
				resume := func() {
					stop[queue] = start[queue](t)
				}
				timers[queue] = verifyReservation(t, ctx, cli, env.Namespace, queue, suffix, pause, resume)
			})
		}
		goEvents, rustEvents := timers[goQueue], timers[rustQueue]
		if !proto.Equal(goEvents.started, rustEvents.started) || !proto.Equal(goEvents.canceled, rustEvents.canceled) {
			t.Errorf("timer attributes%s differ: Go started=%v canceled=%v, Rust started=%v canceled=%v", suffix, goEvents.started, goEvents.canceled, rustEvents.started, rustEvents.canceled)
		}
	}
}

func verifyDrainage(t *testing.T, ctx context.Context, cli client.Client, label, name string, expected enumspb.VersionDrainageStatus) {
	t.Helper()
	started := time.Now()
	version := &deploymentspb.WorkerDeploymentVersion{DeploymentName: name, BuildId: "1.2.3"}
	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: goQueue, ID: "eval-drainage-" + label}, compareDrainage, version)
	if err != nil {
		t.Fatal(err)
	}
	var results []*deploymentpb.VersionDrainageInfo
	if err := run.Get(ctx, &results); err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 {
		t.Fatalf("expected two activity results, got %d", len(results))
	}
	for i, info := range results {
		if info.GetStatus() != expected || info.GetLastChangedTime() != nil || !info.GetLastCheckedTime().IsValid() || info.GetLastCheckedTime().AsTime().Before(started) || info.GetLastCheckedTime().AsTime().After(time.Now()) {
			t.Fatalf("%s result %d: %v, wanted %v", label, i, info, expected)
		}
	}
	t.Logf("%s Go and Rust both reported %v", label, expected)
}

// Observe the timer in real server history. Cancel after it is committed so we can
// compare the full cancellation path without sleeping for the reservation interval.
type timerEvents struct {
	started  *historypb.TimerStartedEventAttributes
	canceled *historypb.TimerCanceledEventAttributes
}

func verifyReservation(t *testing.T, ctx context.Context, cli client.Client, namespace, queue, suffix string, pause, resume func()) timerEvents {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if suffix == "-retry" {
		pause()
	}
	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: "reservation-" + queue + suffix, TaskQueue: queue,
	}, dummy.DummyWFTypeName)
	if err != nil {
		t.Fatal(err)
	}
	if suffix == "-retry" {
		task, err := cli.WorkflowService().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: namespace, TaskQueue: &taskqueuepb.TaskQueue{Name: queue}, Identity: identity,
		})
		if err != nil {
			t.Fatal(err)
		}
		if task.GetWorkflowExecution().GetRunId() != run.GetRunID() {
			t.Fatal("failed task belonged to another run")
		}
		_, err = cli.WorkflowService().RespondWorkflowTaskFailed(ctx, &workflowservice.RespondWorkflowTaskFailedRequest{
			Namespace: namespace, Identity: identity, TaskToken: task.TaskToken,
			Cause: enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
		})
		if err != nil {
			t.Fatal(err)
		}
		resume()
	}
	history := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	expectedFailure := suffix == "-retry"
	started := false
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			t.Fatal(err)
		}
		if timer := event.GetTimerStartedEventAttributes(); timer != nil {
			if expectedFailure || timer.TimerId != strconv.FormatInt(event.EventId, 10) {
				t.Errorf("Go timer ID must equal timer event ID %d after retry=%v, got %v", event.EventId, suffix == "-retry", timer)
			}
			if timer.StartToFireTimeout.AsDuration() != 15*time.Minute {
				t.Fatalf("timer: %v", timer)
			}
			started = true
			break
		}
		if failed := event.GetWorkflowTaskFailedEventAttributes(); failed != nil {
			if expectedFailure && failed.Cause == enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE {
				expectedFailure = false
				continue
			}
			t.Fatalf("workflow task failed: %v", failed)
		}
	}
	if !started {
		t.Fatal("missing schedule reservation timer")
	}
	if suffix == "-retry" {
		// While no worker can close the execution, redeliver exactly the same cancel
		// request. The server must persist one request and the replacement one cancel.
		pause()
		request := &workflowservice.RequestCancelWorkflowExecutionRequest{
			Namespace: namespace, Identity: identity, RequestId: "cancel-" + queue,
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
		}
		for range 2 {
			if _, err := cli.WorkflowService().RequestCancelWorkflowExecution(ctx, request); err != nil {
				t.Fatal(err)
			}
		}
		resume()
	} else {
		if suffix == "-restart" {
			pause()
			resume()
		}
		if err := cli.CancelWorkflow(ctx, run.GetID(), run.GetRunID()); err != nil {
			t.Fatal(err)
		}
	}
	if err := run.Get(ctx, nil); !temporal.IsCanceledError(err) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	events := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	full := &historypb.History{}
	var timers timerEvents
	var startedID, requestedID, canceledID int64
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		if event.EventId != int64(len(full.Events)+1) {
			t.Fatalf("history event out of order: %v", event)
		}
		full.Events = append(full.Events, event)
		if timer := event.GetTimerStartedEventAttributes(); timer != nil {
			if startedID != 0 {
				t.Fatal("duplicate timer start")
			}
			startedID = event.EventId
			t.Logf("TimerStarted event %d: %v", event.EventId, timer)
			timers.started = timer
		}
		if event.GetWorkflowExecutionCancelRequestedEventAttributes() != nil {
			if requestedID != 0 || startedID == 0 {
				t.Fatal("duplicate or premature cancellation request")
			}
			requestedID = event.EventId
		}
		if timer := event.GetTimerCanceledEventAttributes(); timer != nil {
			if canceledID != 0 || requestedID == 0 || timer.StartedEventId != startedID || timer.TimerId != timers.started.GetTimerId() {
				t.Errorf("timer cancellation out of order or mismatched: %v", timer)
			}
			canceledID = event.EventId
			t.Logf("TimerCanceled event %d: %v", event.EventId, timer)
			timers.canceled = timer
		}
	}
	if timers.started == nil || timers.canceled == nil {
		t.Error("missing timer events")
	}
	if len(full.Events) == 0 || full.Events[len(full.Events)-1].GetWorkflowExecutionCanceledEventAttributes() == nil {
		t.Fatal("expected complete, canceled workflow history")
	}
	replayHistory(t, ctx, full, queue)
	return timers
}

func verifyLiveScheduleHandoff(t *testing.T, ctx context.Context, cli client.Client, namespace, namespaceID string) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	queue := "eval-schedule-handoff-" + namespace
	startGo := func() func() {
		w := worker.New(cli, queue, worker.Options{Identity: "go-schedule-handoff"})
		w.RegisterWorkflowWithOptions(scheduler.SchedulerWorkflow, workflow.RegisterOptions{Name: scheduler.WorkflowType})
		w.RegisterActivityWithOptions(func(context.Context, *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			t.Error("Go attempted to run the Rust start again")
			return nil, temporal.NewNonRetryableApplicationError("unexpected start", "duplicate", nil)
		}, activity.RegisterOptions{Name: "StartWorkflow"})
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		return w.Stop
	}
	stop := startGo()
	defer func() {
		if stop != nil {
			stop()
		}
	}()
	id := "handoff-" + namespace
	at := time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)
	expected := id + "-target-" + at.Format(time.RFC3339)
	args := &schedulespb.StartScheduleArgs{
		State: &schedulespb.InternalState{Namespace: namespace, NamespaceId: namespaceID, ScheduleId: id},
		Schedule: &schedulepb.Schedule{
			State: &schedulepb.ScheduleState{Paused: true, LimitedActions: true},
			Action: &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{
				StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
					WorkflowId: id + "-target", WorkflowType: &commonpb.WorkflowType{Name: "handoff-target"},
					TaskQueue: &taskqueuepb.TaskQueue{Name: "handoff-no-poller"},
				},
			}},
		},
	}
	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue}, scheduler.WorkflowType, args)
	if err != nil {
		t.Fatal(err)
	}
	defer cli.TerminateWorkflow(ctx, id, "", "cleanup")
	defer cli.TerminateWorkflow(ctx, expected, "", "cleanup")
	query := func(runID string) *schedulespb.DescribeResponse {
		t.Helper()
		value, err := cli.QueryWorkflow(ctx, id, runID, scheduler.QueryNameDescribe)
		if err != nil {
			t.Fatal(err)
		}
		var state schedulespb.DescribeResponse
		if err := value.Get(&state); err != nil {
			t.Fatal(err)
		}
		return &state
	}
	if initial := query(run.GetRunID()); initial.GetConflictToken() != 1 || !initial.Schedule.State.Paused || initial.Info.ActionCount != 0 {
		t.Fatalf("unexpected initial schedule: %v", initial)
	}
	stop()
	stop = nil
	_, err = cli.WorkflowService().ResetStickyTaskQueue(ctx, &workflowservice.ResetStickyTaskQueueRequest{
		Namespace: namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()},
	})
	if err != nil {
		t.Fatal(err)
	}
	patch := &schedulepb.SchedulePatch{TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{ScheduledTime: timestamppb.New(at)}}
	if err := cli.SignalWorkflow(ctx, id, run.GetRunID(), scheduler.SignalNamePatch, patch); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, os.Getenv("DRAINAGE_WORKER"), "--schedule-handoff")
	cmd.Env = append(os.Environ(), "TEMPORAL_ADDRESS=http://"+cluster.FrontendAddress, "TEMPORAL_NAMESPACE="+namespace, "DRAINAGE_QUEUE="+queue)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Rust workflow task: %v %s", err, out)
	}
	target, err := cli.DescribeWorkflowExecution(ctx, expected, "")
	if err != nil {
		t.Fatal(err)
	}
	stop = startGo()
	check := func(runID string) {
		t.Helper()
		state := query(runID)
		if state.ConflictToken != 1 || state.Info.ActionCount != 1 || len(state.Info.RunningWorkflows) != 1 ||
			!proto.Equal(state.Info.RunningWorkflows[0], target.WorkflowExecutionInfo.Execution) {
			t.Fatalf("Go did not recover Rust start: %v", state)
		}
	}
	check(run.GetRunID())
	if err := cli.SignalWorkflow(ctx, id, run.GetRunID(), scheduler.SignalNameForceCAN, nil); err != nil {
		t.Fatal(err)
	}
	events := cli.GetWorkflowHistory(ctx, id, run.GetRunID(), true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var next string
	var completed int64
	var local, side, memo int
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		if a := event.GetWorkflowTaskCompletedEventAttributes(); a.GetIdentity() == "rust-schedule-handoff" {
			completed = event.EventId
		}
		if completed != 0 {
			if a := event.GetMarkerRecordedEventAttributes(); a.GetWorkflowTaskCompletedEventId() == completed {
				switch a.MarkerName {
				case "SideEffect":
					side++
				case "LocalActivity":
					local++
					var result schedulespb.StartWorkflowResponse
					if err := sdk.PreferProtoDataConverter.FromPayloads(a.Details["result"], &result); err != nil || result.RunId != target.WorkflowExecutionInfo.Execution.RunId {
						t.Fatalf("Rust marker does not identify the target: %v %v", &result, err)
					}
				}
			}
			if event.GetWorkflowPropertiesModifiedEventAttributes().GetWorkflowTaskCompletedEventId() == completed {
				memo++
			}
		}
		if event.GetWorkflowTaskFailedEventAttributes() != nil {
			t.Fatalf("failed handoff task: %v", event)
		}
		if next = event.GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId(); next != "" {
			break
		}
	}
	if local != 1 || side != 1 || memo != 1 || next == "" {
		t.Fatalf("incomplete Rust task: local=%d side=%d memo=%d next=%q", local, side, memo, next)
	}
	check(next)
}

func verifyScheduleState(t *testing.T, ctx context.Context, cli client.Client, namespace, namespaceID, queue string, restart func()) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	id := "schedule-state-" + queue
	target := id + "-target"
	at := time.Date(2026, 2, 1, 2, 3, 4, 0, time.UTC)
	expected := target + "-" + at.Format(time.RFC3339)
	args := &schedulespb.StartScheduleArgs{
		State: &schedulespb.InternalState{Namespace: namespace, NamespaceId: namespaceID, ScheduleId: id},
		Schedule: &schedulepb.Schedule{
			State: &schedulepb.ScheduleState{Paused: true, LimitedActions: true},
			Action: &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{
				StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
					WorkflowId: target, WorkflowType: &commonpb.WorkflowType{Name: "schedule-target"},
					TaskQueue: &taskqueuepb.TaskQueue{Name: "schedule-no-poller"},
				},
			}},
		},
		InitialPatch: &schedulepb.SchedulePatch{
			TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{ScheduledTime: timestamppb.New(at)},
			Pause:              "remember this pause",
		},
	}
	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue}, scheduler.WorkflowType, args)
	if err != nil {
		t.Fatal(err)
	}
	defer cli.TerminateWorkflow(ctx, id, "", "cleanup")
	defer cli.TerminateWorkflow(ctx, expected, "", "cleanup")
	check := func(runID string) string {
		t.Helper()
		for {
			value, err := cli.QueryWorkflow(ctx, id, runID, scheduler.QueryNameDescribe)
			if err != nil {
				t.Fatal(err)
			}
			var response schedulespb.DescribeResponse
			if err := value.Get(&response); err != nil {
				t.Fatal(err)
			}
			if response.GetInfo().GetActionCount() != 0 {
				info, state := response.Info, response.Schedule.GetState()
				if response.ConflictToken != 2 || !state.GetPaused() || state.GetNotes() != "remember this pause" ||
					state.RemainingActions != 0 || info.ActionCount != 1 || len(info.RecentActions) != 1 ||
					len(info.RunningWorkflows) != 1 || info.RunningWorkflows[0].WorkflowId != expected ||
					!proto.Equal(info.RecentActions[0].StartWorkflowResult, info.RunningWorkflows[0]) {
					t.Fatalf("schedule state: %v", &response)
				}
				return info.RunningWorkflows[0].RunId
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	targetRun := check(run.GetRunID())
	if _, err := cli.DescribeWorkflowExecution(ctx, expected, targetRun); err != nil {
		t.Fatal(err)
	}
	restart()
	if check(run.GetRunID()) != targetRun {
		t.Fatal("restart changed target execution")
	}
	if err := cli.SignalWorkflow(ctx, id, run.GetRunID(), scheduler.SignalNameForceCAN, nil); err != nil {
		t.Fatal(err)
	}
	events := cli.GetWorkflowHistory(ctx, id, run.GetRunID(), true, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
	if !events.HasNext() {
		t.Fatal("missing schedule close event")
	}
	event, err := events.Next()
	if err != nil {
		t.Fatal(err)
	}
	next := event.GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId()
	if next == "" || check(next) != targetRun {
		t.Fatal("continue-as-new lost the schedule state")
	}
	var continued schedulespb.StartScheduleArgs
	if err := sdk.PreferProtoDataConverter.FromPayloads(event.GetWorkflowExecutionContinuedAsNewEventAttributes().GetInput(), &continued); err != nil {
		t.Fatal(err)
	}
	if continued.InitialPatch != nil || continued.GetState().GetConflictToken() != 2 ||
		len(continued.GetInfo().GetRecentActions()) != 1 ||
		continued.Info.RecentActions[0].GetStartWorkflowResult().GetRunId() != targetRun {
		t.Fatalf("unexpected continuation payload: %v", &continued)
	}
	if queue == goQueue {
		verifyLocalStartMarker(t, ctx, cli, id, run.GetRunID(), continued.Info.RecentActions[0])
	}
}

func verifyLocalStartMarker(t *testing.T, ctx context.Context, cli client.Client, id, runID string, action *schedulepb.ScheduleActionResult) {
	t.Helper()
	events := cli.GetWorkflowHistory(ctx, id, runID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	count := 0
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		marker := event.GetMarkerRecordedEventAttributes()
		if marker.GetMarkerName() != "LocalActivity" {
			continue
		}
		var data struct {
			ActivityID, ActivityType string
			Attempt                  int32
			Backoff                  time.Duration
			ReplayTime               time.Time
		}
		if err := sdk.PreferProtoDataConverter.FromPayloads(marker.Details["data"], &data); err != nil {
			t.Fatal(err)
		}
		if data.ActivityType != "StartWorkflow" {
			continue
		}
		count++
		if data.ActivityID == "" || data.ReplayTime.IsZero() || data.Attempt != 2 || data.Backoff != 0 || marker.Failure != nil {
			t.Fatalf("unexpected marker: %+v, %v", data, marker.Failure)
		}
		var result schedulespb.StartWorkflowResponse
		if err := sdk.PreferProtoDataConverter.FromPayloads(marker.Details["result"], &result); err != nil {
			t.Fatal(err)
		}
		if result.RunId != action.StartWorkflowResult.RunId || !proto.Equal(result.RealStartTime, action.ActualTime) {
			t.Fatalf("start result disagrees with continuation: %v", &result)
		}
		raw, err := proto.Marshal(marker)
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, os.Getenv("DRAINAGE_WORKER"), "--read-go-start")
		cmd.Stdin, cmd.Stderr = bytes.NewReader(raw), os.Stderr
		output, err := cmd.Output()
		if err != nil {
			t.Fatal(err)
		}
		var rust schedulespb.StartWorkflowResponse
		if err := proto.Unmarshal(output, &rust); err != nil || !proto.Equal(&rust, &result) {
			t.Fatalf("Rust marker result: %v %v", &rust, err)
		}
	}
	if count != 1 {
		t.Fatalf("found %d Go local start markers", count)
	}
}

func replayHistory(t *testing.T, ctx context.Context, full *historypb.History, queue string) {
	encoded, err := proto.Marshal(full)
	if err != nil {
		t.Fatal(err)
	}
	replayer := worker.NewWorkflowReplayer()
	for _, name := range []string{batcher.BatchWFTypeName, batcher.BatchWFTypeProtobufName} {
		replayer.RegisterWorkflowWithOptions(batcher.BatchWorkflowProtobuf, workflow.RegisterOptions{Name: name})
	}
	replayer.RegisterWorkflowWithOptions(dummy.DummyWorkflow, workflow.RegisterOptions{Name: dummy.DummyWFTypeName})
	if err := replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), full); err != nil {
		t.Errorf("Go replay: %v", err)
	} else {
		t.Logf("Go replayed %d events from %s", len(full.Events), queue)
	}
	replay := exec.CommandContext(ctx, os.Getenv("DRAINAGE_WORKER"), "--replay-reservation")
	replay.Stdin = bytes.NewReader(encoded)
	if output, err := replay.CombinedOutput(); err != nil {
		t.Errorf("Rust replay: %v: %s", err, output)
	} else {
		t.Logf("Rust replayed %d events from %s", len(full.Events), queue)
	}
}

func verifyEmptyBatchHandoff(t *testing.T, ctx context.Context, cli client.Client, namespace, id string, startGo, startRust func(*testing.T) func()) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for _, queue := range []string{goQueue, rustQueue} {
		job := "empty-batch-" + queue
		input := &batchspb.BatchOperationInput{
			NamespaceId: id, BatchType: enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW,
			Request: &workflowservice.StartBatchOperationRequest{
				Namespace: namespace, JobId: job, Reason: "empty visibility page", VisibilityQuery: "WorkflowId = '" + job + "-absent'",
				Operation: &workflowservice.StartBatchOperationRequest_TerminationOperation{
					TerminationOperation: &batchpb.BatchOperationTermination{Identity: identity},
				},
			},
		}
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: job, TaskQueue: queue}, batcher.BatchWFTypeProtobufName, input)
		if err != nil {
			t.Fatal(err)
		}
		if queue == rustQueue {
			func() {
				owner := worker.New(cli, queue, worker.Options{Identity: "go-batch-owner", DisableEagerActivities: true})
				owner.RegisterWorkflowWithOptions(batcher.BatchWorkflowProtobuf, workflow.RegisterOptions{Name: batcher.BatchWFTypeProtobufName})
				if err := owner.Start(); err != nil {
					t.Fatal(err)
				}
				defer owner.Stop()
				for {
					desc, err := cli.DescribeWorkflowExecution(ctx, job, run.GetRunID())
					if err != nil {
						t.Fatal(err)
					}
					if len(desc.PendingActivities) == 1 {
						return
					}
					time.Sleep(100 * time.Millisecond)
				}
			}()
			defer startRust(t)()
		} else {
			defer startGo(t)()
		}
		var result batcher.HeartBeatDetails
		if err := run.Get(ctx, &result); err != nil {
			t.Fatal(err)
		}
		if result.CurrentPage != 0 || result.PageToken != nil || result.TotalEstimate != 0 || result.SuccessCount != 0 || result.ErrorCount != 0 {
			t.Fatalf("%s advanced an empty checkpoint: %+v", queue, result)
		}
		full := &historypb.History{}
		events := cli.GetWorkflowHistory(ctx, job, run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			full.Events = append(full.Events, event)
		}
		replayHistory(t, ctx, full, queue)
	}
}

func verifySignalBatch(t *testing.T, ctx context.Context, cli client.Client, namespace, id, queue string) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	job := "signal-query-" + queue
	target, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: job + "-target", TaskQueue: "signal-batch-target"}, pinnedExecution)
	if err != nil {
		t.Fatal(err)
	}
	defer cli.TerminateWorkflow(ctx, target.GetID(), target.GetRunID(), "cleanup")
	query := "WorkflowId = '" + target.GetID() + "'"
	for {
		visible, err := cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: namespace, Query: query})
		if err != nil {
			t.Fatal(err)
		}
		if visible.Count == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	data, err := sdk.PreferProtoDataConverter.ToPayloads("payload")
	if err != nil {
		t.Fatal(err)
	}
	input := &batchspb.BatchOperationInput{
		NamespaceId: id, BatchType: enumspb.BATCH_OPERATION_TYPE_SIGNAL_WORKFLOW,
		Request: &workflowservice.StartBatchOperationRequest{
			Namespace: namespace, JobId: job, Reason: "query signal", VisibilityQuery: query,
			Operation: &workflowservice.StartBatchOperationRequest_SignalOperation{
				SignalOperation: &batchpb.BatchOperationSignal{Identity: identity, Signal: "check", Input: data},
			},
		},
	}
	// Two different activity executions for the same job must use one
	// stable signal request ID. This models retry from a page checkpoint.
	for _, suffix := range []string{"-first", "-retry"} {
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: job + suffix, TaskQueue: queue}, batcher.BatchWFTypeProtobufName, input)
		if err != nil {
			t.Fatal(err)
		}
		var result batcher.HeartBeatDetails
		if err := run.Get(ctx, &result); err != nil {
			t.Fatal(err)
		}
		if result.TotalEstimate != 1 || result.SuccessCount != 1 || result.ErrorCount != 0 {
			t.Fatalf("query signal result: %+v", result)
		}
	}
	events := cli.GetWorkflowHistory(ctx, target.GetID(), target.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	signals := 0
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		if signal := event.GetWorkflowExecutionSignaledEventAttributes(); signal != nil {
			signals++
			if signal.SignalName != "check" || signal.Identity != identity || !proto.Equal(signal.Input, data) {
				t.Fatalf("signal: %v", signal)
			}
		}
	}
	if signals != 1 {
		t.Fatalf("wanted one deduplicated signal, got %d", signals)
	}
}

func verifyResetBatch(t *testing.T, ctx context.Context, cli client.Client, namespace, id, queue string, typ enumspb.ResetType) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	job := "reset-" + queue + "-" + typ.String()
	target, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: job + "-target", TaskQueue: goQueue}, pinnedExecution)
	if err != nil {
		t.Fatal(err)
	}
	defer cli.TerminateWorkflow(ctx, target.GetID(), "", "cleanup")
	history := cli.GetWorkflowHistory(ctx, target.GetID(), target.GetRunID(), true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			t.Fatal(err)
		}
		if event.GetTimerStartedEventAttributes() != nil {
			break
		}
	}
	// Give the reverse search a different completed task from the first.
	if err := cli.SignalWorkflow(ctx, target.GetID(), target.GetRunID(), "wake", nil); err != nil {
		t.Fatal(err)
	}
	var last int64
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			t.Fatal(err)
		}
		if event.GetWorkflowTaskCompletedEventAttributes() != nil {
			last = event.EventId
			break
		}
	}
	if last <= 4 {
		t.Fatalf("missing second completed task: %d", last)
	}
	input := &batchspb.BatchOperationInput{
		NamespaceId: id, BatchType: enumspb.BATCH_OPERATION_TYPE_RESET_WORKFLOW, AttemptsOnRetryableError: 1,
		Request: &workflowservice.StartBatchOperationRequest{
			Namespace: namespace, JobId: job, Reason: "reset position",
			TargetExecutions: []*commonpb.Execution{{Type: enumspb.EXECUTION_TYPE_WORKFLOW, BusinessId: target.GetID(), RunId: target.GetRunID()}},
			Operation: &workflowservice.StartBatchOperationRequest_ResetOperation{
				ResetOperation: &batchpb.BatchOperationReset{Identity: identity, ResetType: typ},
			},
		},
	}
	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: job, TaskQueue: queue}, batcher.BatchWFTypeProtobufName, input)
	if err != nil {
		t.Fatal(err)
	}
	var result batcher.HeartBeatDetails
	if err := run.Get(ctx, &result); err != nil {
		t.Fatal(err)
	}
	if result.SuccessCount != 1 || result.ErrorCount != 0 {
		t.Fatalf("reset: %+v", result)
	}
	current, err := cli.DescribeWorkflowExecution(ctx, target.GetID(), "")
	if err != nil {
		t.Fatal(err)
	}
	replacement := current.WorkflowExecutionInfo.Execution.RunId
	if replacement == "" || replacement == target.GetRunID() {
		t.Fatalf("expected a replacement execution, got %q", replacement)
	}
	want := int64(4)
	if typ == enumspb.RESET_TYPE_LAST_WORKFLOW_TASK {
		want = last
	}
	events := cli.GetWorkflowHistory(ctx, target.GetID(), replacement, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		if failed := event.GetWorkflowTaskFailedEventAttributes(); failed != nil && failed.Cause == enumspb.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW {
			if event.EventId != want {
				t.Fatalf("reset at event %d, expected %d", event.EventId, want)
			}
			return
		}
	}
	t.Fatal("reset event missing from replacement history")
}

func verifyBatch(t *testing.T, ctx context.Context, cli client.Client, namespace, id, queue, name string) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	job := "eval-" + queue + "-" + name
	target, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: job + "-target", TaskQueue: "batch-target"}, pinnedExecution)
	if err != nil {
		t.Fatal(err)
	}
	req := &workflowservice.StartBatchOperationRequest{
		Namespace: namespace, JobId: job, Reason: "verify batch termination",
		Operation: &workflowservice.StartBatchOperationRequest_TerminationOperation{
			TerminationOperation: &batchpb.BatchOperationTermination{Identity: identity},
		},
	}
	if name == batcher.BatchWFTypeName {
		req.Executions = []*commonpb.WorkflowExecution{{WorkflowId: target.GetID(), RunId: target.GetRunID()}, {WorkflowId: job + "-absent"}}
	} else {
		req.TargetExecutions = []*commonpb.Execution{{BusinessId: target.GetID(), RunId: target.GetRunID(), Type: enumspb.EXECUTION_TYPE_WORKFLOW}, {BusinessId: job + "-absent", Type: enumspb.EXECUTION_TYPE_WORKFLOW}}
	}
	input := &batchspb.BatchOperationInput{NamespaceId: id, Request: req, BatchType: enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW}
	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: job, TaskQueue: queue}, name, input)
	if err != nil {
		t.Fatal(err)
	}
	var result batcher.HeartBeatDetails
	if err := run.Get(ctx, &result); err != nil {
		t.Fatal(err)
	}
	if result.SuccessCount != 2 || result.ErrorCount != 0 || result.CurrentPage != 1 || result.TotalEstimate != 2 || result.PageToken != nil {
		t.Fatalf("batch result: %+v", result)
	}
	if err := target.Get(ctx, nil); !temporal.IsTerminatedError(err) {
		t.Fatalf("expected terminated target: %v", err)
	}
	full := &historypb.History{}
	events := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var scheduled, memos int
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		full.Events = append(full.Events, event)
		if a := event.GetActivityTaskScheduledEventAttributes(); a != nil {
			scheduled++
			var actual batchspb.BatchOperationInput
			if err := sdk.PreferProtoDataConverter.FromPayloads(a.Input, &actual); err != nil {
				t.Fatal(err)
			}
			if actual.AttemptsOnRetryableError != 50 || actual.ActivityHeartbeatTimeout.AsDuration() != 10*time.Second || !proto.Equal(actual.Request, req) ||
				a.ActivityType.Name != "BatchActivityWithProtobuf" || a.ActivityId != strconv.FormatInt(event.EventId, 10) || a.TaskQueue.Name != queue ||
				a.HeartbeatTimeout.AsDuration() != 10*time.Second || a.ScheduleToStartTimeout.AsDuration() != 5*time.Minute ||
				a.RetryPolicy.GetBackoffCoefficient() != 1.7 || a.RetryPolicy.GetInitialInterval().AsDuration() != 10*time.Second || a.RetryPolicy.GetMaximumInterval().AsDuration() != 5*time.Minute {
				t.Fatalf("scheduled activity: %v, input: %v", a, &actual)
			}
		}
		if attrs := event.GetWorkflowPropertiesModifiedEventAttributes(); attrs != nil {
			memos++
			var stats batcher.BatchOperationStats
			if err := sdk.PreferProtoDataConverter.FromPayload(attrs.UpsertedMemo.Fields[batcher.BatchOperationStatsMemo], &stats); err != nil || stats.NumSuccess != 2 || stats.NumFailure != 0 {
				t.Fatalf("batch memo: %v %v", stats, err)
			}
		}
	}
	if scheduled != 1 || memos != 1 {
		t.Fatalf("scheduled %d activities and wrote %d memos", scheduled, memos)
	}
	replayHistory(t, ctx, full, queue)
}
