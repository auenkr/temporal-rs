package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	queuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	serverenum "go.temporal.io/server/api/enums/v1"
	m "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	internalpb "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestPlannedTransition(t *testing.T) {
	kind := os.Getenv("GLOBAL_KIND")
	require.Contains(t, []string{"go", "rust"}, kind)
	combined := os.Getenv("TRANSITION_SCOPE") == "heartbeat-history-combined"
	probeRetry := combined && os.Getenv("PLANNED_UNDRAINED") == "true"
	cleanup := combined && os.Getenv("PLANNED_PAIRED_CLEANUP") == "true"
	require.False(t, cleanup && probeRetry)
	idle := cleanup && os.Getenv("PLANNED_IDLE_UNLOAD") == "true"
	controlArm := combined && os.Getenv("PLANNED_CONTROL") == "true"
	swapHistory := combined || os.Getenv("TRANSITION_SCOPE") == "heartbeat-history-swap"
	historyMatrix := swapHistory || os.Getenv("TRANSITION_SCOPE") == "heartbeat-history"
	historyKind, dbSuffix := "go", kind
	if historyMatrix {
		historyKind = os.Getenv("PLANNED_HISTORY")
		require.Contains(t, []string{"go", "rust"}, historyKind)
		dbSuffix = historyKind + "_" + kind
		if controlArm {
			require.Equal(t, "go_go", dbSuffix)
			dbSuffix = "control"
			if (probeRetry || cleanup) && os.Getenv("PLANNED_REPEAT") == "true" {
				dbSuffix = "control_repeat"
			}
		}
	}
	for k, want := range map[string]string{"GITHUB_ACTIONS": "true", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "DBNAME": "temporal_planned_" + dbSuffix, "VISIBILITY_DBNAME": "temporal_visibility_planned_" + dbSuffix} {
		require.Equal(t, want, os.Getenv(k))
	}
	limit := 6 * time.Minute
	if cleanup {
		limit = 8 * time.Minute
	}
	if idle {
		limit = 20 * time.Minute
	}
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	t.Setenv("DYNAMIC_CONFIG", "config/build-handoff.yaml")
	heartbeat := historyMatrix || os.Getenv("TRANSITION_SCOPE") == "heartbeat"
	pickup := heartbeat || os.Getenv("TRANSITION_SCOPE") == "start-to-close"
	executionLimit := 25 * time.Second
	heartbeatLimit := 20 * time.Second
	if swapHistory {
		heartbeatLimit = 45 * time.Second
	}
	if combined {
		heartbeatLimit = 55 * time.Second
	}
	prior := enums.TIMEOUT_TYPE_START_TO_CLOSE
	if heartbeat {
		executionLimit = 90 * time.Second
		prior = enums.TIMEOUT_TYPE_HEARTBEAT
	}
	checkpoint := func(id string) string { return "green/" + id + "/chunk-17" }
	saved := func(details *common.Payloads, id string) bool {
		var progress string
		return len(details.GetPayloads()) == 1 && converter.GetDefaultDataConverter().FromPayloads(details, &progress) == nil && progress == checkpoint(id)
	}
	startExpiry := os.Getenv("TRANSITION_SCOPE") == "queued-start-timeout"
	const startLimit = 20 * time.Second
	expiry := startExpiry || os.Getenv("TRANSITION_SCOPE") == "queued-expiry"
	const closeLimit = 55 * time.Second
	queued := expiry || os.Getenv("TRANSITION_SCOPE") == "queued-cancel"
	if queued || pickup {
		t.Setenv("DYNAMIC_CONFIG", "config/queued-cancel.yaml")
	}
	env, err := serverEnvironment()
	require.NoError(t, err)
	c, err := cluster.Start(ctx, cluster.Config{Impl: map[string]string{"matching": kind, "history": historyKind, "frontend": "go", "worker": "go"}, Env: env, LogDir: os.Getenv("RESULTS"), Binaries: map[string]string{"go": os.Getenv("GO_SERVER"), "rust": os.Getenv("RUST_SERVER")}})
	require.NoError(t, err)
	defer c.Kill()
	historyPID := c.PIDs()["history"]
	matchingPID := c.PIDs()["matching"]
	matchingKind := kind
	verifyHistory := func() {
		if !historyMatrix {
			return
		}
		if swapHistory {
			require.Equal(t, matchingPID, c.PIDs()["matching"])
			actual, e := os.Stat(fmt.Sprintf("/proc/%d/exe", matchingPID))
			require.NoError(t, e)
			expected, e := os.Stat(os.Getenv(strings.ToUpper(matchingKind) + "_SERVER"))
			require.NoError(t, e)
			require.True(t, os.SameFile(actual, expected))
			if combined {
				t.Logf("verified matching=%s pid=%d", matchingKind, matchingPID)
			} else {
				t.Logf("fixed matching=%s pid=%d", kind, matchingPID)
			}
		}
		require.Positive(t, historyPID)
		require.Equal(t, historyPID, c.PIDs()["history"])
		actual, e := os.Stat(fmt.Sprintf("/proc/%d/exe", historyPID))
		require.NoError(t, e)
		expected, e := os.Stat(os.Getenv(strings.ToUpper(historyKind) + "_SERVER"))
		require.NoError(t, e)
		require.True(t, os.SameFile(actual, expected))
		t.Logf("verified history=%s pid=%d initialMatching=%s", historyKind, historyPID, kind)
	}
	verifyHistory()
	ns := "evals-planned-" + uuid.NewString()
	q := "private-" + uuid.NewString()
	const fleet = "planned-fleet"
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, err)
	defer cli.Close()
	svc := cli.WorkflowService()
	_, err = svc.RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, e := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: ns})
		return e == nil
	}, 45*time.Second, 250*time.Millisecond)
	desc, err := svc.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	matching := m.NewMatchingServiceClient(conn)
	// Force subsequent tasks through the normal queue, including after a swap.
	worker.SetStickyWorkflowCacheSize(0)
	paired := queued || os.Getenv("TRANSITION_SCOPE") == "cancel-retry"
	retry := pickup || paired || os.Getenv("TRANSITION_SCOPE") == "retry"
	const delay = 35 * time.Second
	const backoffBeat = 8 * time.Second
	backoffDelay := 142 * time.Second
	if cleanup {
		backoffDelay = 110 * time.Second
	}
	inBackoff := func(id string) bool { return combined && strings.HasPrefix(id, "backoff-") }
	const cause = "PlannedGreenFailure"
	outage := retry || os.Getenv("TRANSITION_SCOPE") == "outage"
	rollback := outage || os.Getenv("TRANSITION_SCOPE") == "rollback"
	var mu sync.Mutex
	calls := map[string]int{}
	observed := map[string][]string{}
	attempts := func(run client.WorkflowRun) int { mu.Lock(); defer mu.Unlock(); return calls[run.GetRunID()] }
	activityDeadline := 25 * time.Second
	if outage {
		activityDeadline = 3 * time.Minute
	}
	deadlines := map[string]time.Time{}
	launch := func(build string, workflowOnly bool) worker.Worker {
		identity := "private-" + build
		w := worker.New(cli, q, worker.Options{Identity: identity, LocalActivityWorkerOnly: workflowOnly || !rollback, DisableEagerActivities: true, DeploymentOptions: worker.DeploymentOptions{UseVersioning: true, Version: worker.WorkerDeploymentVersion{DeploymentName: fleet, BuildID: build}, DefaultVersioningBehavior: workflow.VersioningBehaviorPinned}})
		if rollback && !workflowOnly {
			w.RegisterActivityWithOptions(func(ctx context.Context) (string, error) {
				mu.Lock()
				info := activity.GetInfo(ctx)
				id := info.WorkflowExecution.RunID
				calls[id]++
				if (probeRetry || cleanup) && build == "green" {
					t.Logf("SDK run=%s attempt=%d started=%d entered=%d", id, info.Attempt, info.StartedTime.UnixNano(), time.Now().UnixNano())
				}
				if retry {
					observed[id] = append(observed[id], fmt.Sprintf("%s/%d", identity, info.Attempt))
				}
				mu.Unlock()
				if cleanup && strings.HasPrefix(info.WorkflowExecution.ID, "sweep-") {
					return identity, nil
				}
				if heartbeat && build == "green" {
					if info.Attempt == 1 {
						activity.RecordHeartbeat(ctx, checkpoint(id))
						return "", activity.ErrResultPending
					}
					var progress string
					if !activity.HasHeartbeatDetails(ctx) || activity.GetHeartbeatDetails(ctx, &progress) != nil || progress != checkpoint(id) {
						return "", fmt.Errorf("missing or wrong checkpoint on retry %s", id)
					}
					t.Logf("green retry restored run=%s progress=%s", id, progress)
				}
				if retry && build == "green" && info.Attempt == 1 {
					if pickup {
						return "", activity.ErrResultPending
					}
					return "", temporal.NewApplicationError("planned rollback", cause)
				}
				return identity, nil
			}, activity.RegisterOptions{Name: "RouteActivity"})
		}
		complete := func(ctx workflow.Context) (string, error) {
			if !rollback {
				return identity, nil
			}
			options := workflow.ActivityOptions{TaskQueue: q, StartToCloseTimeout: 10 * time.Second, ScheduleToCloseTimeout: activityDeadline}
			if retry {
				if pickup {
					options.StartToCloseTimeout = executionLimit
					if heartbeat {
						options.HeartbeatTimeout = heartbeatLimit
					}
				}
				options.WaitForCancellation = paired && !expiry
				options.RetryPolicy = &temporal.RetryPolicy{InitialInterval: delay, MaximumAttempts: 2}
				if inBackoff(workflow.GetInfo(ctx).WorkflowExecution.ID) {
					options.HeartbeatTimeout = backoffBeat
					options.RetryPolicy.InitialInterval = backoffDelay
				}
				if expiry && strings.HasPrefix(workflow.GetInfo(ctx).WorkflowExecution.ID, "retry-") {
					if startExpiry {
						options.ScheduleToStartTimeout = startLimit
						options.RetryPolicy.MaximumAttempts = 4
						options.RetryPolicy.BackoffCoefficient = 1
					} else {
						options.ScheduleToCloseTimeout = closeLimit
					}
				}
			}
			ctx = workflow.WithActivityOptions(ctx, options)
			var actual string
			if err := workflow.ExecuteActivity(ctx, "RouteActivity").Get(ctx, &actual); err != nil {
				if paired && !expiry && ctx.Err() != nil && temporal.IsCanceledError(err) {
					return "", temporal.NewCanceledError()
				}
				return "", err
			}
			return actual, nil
		}
		w.RegisterWorkflowWithOptions(func(ctx workflow.Context) (string, error) {
			var release bool
			workflow.GetSignalChannel(ctx, "release").Receive(ctx, &release)
			return complete(ctx)
		}, workflow.RegisterOptions{Name: "ExistingPinned", VersioningBehavior: workflow.VersioningBehaviorPinned})
		w.RegisterWorkflowWithOptions(complete, workflow.RegisterOptions{Name: "NewUnpinned", VersioningBehavior: workflow.VersioningBehaviorAutoUpgrade})
		require.NoError(t, w.Start())
		return w
	}
	var greenWorker, blueWorker worker.Worker
	stopBlue := func() {
		if blueWorker != nil {
			blueWorker.Stop()
			blueWorker = nil
		}
	}
	defer stopBlue()
	stopGreen := func() {
		if greenWorker != nil {
			greenWorker.Stop()
			greenWorker = nil
		}
	}
	defer stopGreen()
	for _, build := range []string{"blue", "green"} {
		w := launch(build, false)
		if build == "green" {
			greenWorker = w
		} else {
			blueWorker = w
		}
		require.Eventually(t, func() bool {
			r, e := svc.DescribeWorkerDeploymentVersion(ctx, &ws.DescribeWorkerDeploymentVersionRequest{Namespace: ns, DeploymentVersion: &deployment.WorkerDeploymentVersion{DeploymentName: fleet, BuildId: build}})
			if e != nil {
				return false
			}
			if !rollback {
				return len(r.GetWorkerDeploymentVersionInfo().GetTaskQueueInfos()) > 0
			}
			data, err := matching.GetTaskQueueUserData(ctx, &m.GetTaskQueueUserDataRequest{NamespaceId: desc.NamespaceInfo.Id, TaskQueue: q, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW})
			if err != nil {
				return false
			}
			for _, typ := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
				if data.GetUserData().GetData().GetPerType()[int32(typ)].GetDeploymentData().GetDeploymentsData()[fleet].GetVersions()[build] == nil {
					return false
				}
			}
			return true
		}, 75*time.Second, 400*time.Millisecond, "register %s", build)
	}
	current := func(build string) {
		require.Eventually(t, func() bool {
			r, e := matching.GetTaskQueueUserData(ctx, &m.GetTaskQueueUserDataRequest{NamespaceId: desc.NamespaceInfo.Id, TaskQueue: q, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW})
			if e != nil {
				return false
			}
			data := r.GetUserData().GetData().GetPerType()[int32(enums.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[fleet]
			return data.GetRoutingConfig().GetCurrentDeploymentVersion().GetBuildId() == build && data.GetVersions()[build].GetStatus() == enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT
		}, 60*time.Second, 300*time.Millisecond, "Matching current %s", build)
	}
	promote := func(build string) {
		before, e := svc.DescribeWorkerDeployment(ctx, &ws.DescribeWorkerDeploymentRequest{Namespace: ns, DeploymentName: fleet})
		require.NoError(t, e)
		_, e = svc.SetWorkerDeploymentCurrentVersion(ctx, &ws.SetWorkerDeploymentCurrentVersionRequest{Namespace: ns, DeploymentName: fleet, BuildId: build, Identity: "private-rollout", ConflictToken: before.ConflictToken})
		require.NoError(t, e)
		current(build)
	}
	start := func(name, id string) client.WorkflowRun {
		run, e := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: q, WorkflowIDReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE}, name)
		require.NoError(t, e)
		return run
	}
	execution := func(run client.WorkflowRun) *common.WorkflowExecution {
		return &common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	}
	check := func(run client.WorkflowRun, build string, behavior enums.VersioningBehavior, status enums.WorkflowExecutionStatus) {
		require.Eventually(t, func() bool {
			r, e := svc.DescribeWorkflowExecution(ctx, &ws.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: execution(run)})
			if e != nil {
				return false
			}
			info := r.GetWorkflowExecutionInfo()
			v := info.GetVersioningInfo()
			return info.GetStatus() == status && v.GetBehavior() == behavior && v.GetDeploymentVersion().GetDeploymentName() == fleet && v.GetDeploymentVersion().GetBuildId() == build
		}, 30*time.Second, 250*time.Millisecond, "run %s expected %s %v %v", run.GetRunID(), build, behavior, status)
	}
	finish := func(run client.WorkflowRun, build string, behavior enums.VersioningBehavior, minTasks int) string {
		wait, stop := context.WithTimeout(ctx, 45*time.Second)
		defer stop()
		var result string
		require.NoError(t, run.Get(wait, &result))
		require.Equal(t, "private-"+build, result)
		check(run, build, behavior, enums.WORKFLOW_EXECUTION_STATUS_COMPLETED)
		h, e := svc.GetWorkflowExecutionHistory(ctx, &ws.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution(run)})
		require.NoError(t, e)
		require.Empty(t, h.NextPageToken)
		want := 1
		if retry && build == "green" && !(cleanup && strings.HasPrefix(run.GetID(), "sweep-")) {
			want = 2
		}
		var scheduleID, startID int64
		count, started, completed := 0, 0, 0
		scheduled, dispatched, activities := 0, 0, 0
		for _, event := range h.History.Events {
			if event.GetWorkflowTaskScheduledEventAttributes() != nil {
				scheduled++
			}
			if event.GetWorkflowTaskStartedEventAttributes() != nil {
				dispatched++
			}
			if retry {
				require.Nil(t, event.GetActivityTaskFailedEventAttributes())
				require.Nil(t, event.GetActivityTaskTimedOutEventAttributes())
			}
			if event.GetActivityTaskScheduledEventAttributes() != nil {
				activities++
				scheduleID = event.GetEventId()
				if pickup {
					a := event.GetActivityTaskScheduledEventAttributes()
					require.Equal(t, executionLimit, a.GetStartToCloseTimeout().AsDuration())
					if heartbeat {
						if inBackoff(run.GetID()) {
							require.Equal(t, backoffBeat, a.GetHeartbeatTimeout().AsDuration())
							require.Equal(t, backoffDelay, a.GetRetryPolicy().GetInitialInterval().AsDuration())
						} else {
							require.Equal(t, heartbeatLimit, a.GetHeartbeatTimeout().AsDuration())
						}
					}
					require.Equal(t, activityDeadline, a.GetScheduleToCloseTimeout().AsDuration())
					require.EqualValues(t, 2, a.GetRetryPolicy().GetMaximumAttempts())
				}
			}
			if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
				started++
				if deadline, ok := deadlines[run.GetRunID()]; ok {
					at := event.GetEventTime().AsTime()
					t.Logf("START run=%s schedule=%d attempt=%d due=%d history=%d offset=%s", run.GetRunID(), a.GetScheduledEventId(), a.GetAttempt(), deadline.UnixNano(), at.UnixNano(), at.Sub(deadline))
					if at.Before(deadline) {
						t.Errorf("early activity run=%s by %s", run.GetRunID(), deadline.Sub(at))
					}
				}
				require.Equal(t, result, a.GetIdentity())
				require.EqualValues(t, want, a.GetAttempt())
				if pickup {
					startID = event.GetEventId()
					require.Equal(t, scheduleID, a.GetScheduledEventId())
				}
				if pickup && want == 2 {
					require.Equal(t, prior, a.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType())
					if heartbeat {
						require.Nil(t, a.GetLastFailure().GetTimeoutFailureInfo().GetLastHeartbeatDetails())
					}
					require.Nil(t, a.GetLastFailure().GetCause())
				} else if want == 2 {
					require.Equal(t, cause, a.GetLastFailure().GetApplicationFailureInfo().GetType())
					require.Equal(t, "planned rollback", a.GetLastFailure().GetMessage())
				}
			}
			if a := event.GetActivityTaskCompletedEventAttributes(); a != nil {
				completed++
				if pickup {
					require.Equal(t, scheduleID, a.GetScheduledEventId())
					require.Equal(t, startID, a.GetStartedEventId())
				}
				require.Equal(t, result, a.GetIdentity())
			}
			if task := event.GetWorkflowTaskCompletedEventAttributes(); task != nil {
				require.Equal(t, result, task.GetIdentity())
				count++
			}
		}
		if rollback {
			require.Equal(t, 1, started)
			require.Equal(t, 1, completed)
			minTasks++
			t.Logf("activity run=%s identity=%s", run.GetRunID(), result)
		}
		if outage {
			require.Equal(t, want, attempts(run))
			require.Equal(t, 1, activities)
			require.Equal(t, minTasks, scheduled)
			require.Equal(t, minTasks, dispatched)
			require.Equal(t, minTasks, count)
		}
		require.GreaterOrEqual(t, count, minTasks)
		t.Logf("run=%s build=%s completed_tasks=%d", run.GetRunID(), build, count)
		return result
	}
	promote("blue")
	trace, err := os.Create(os.Getenv("RESULTS") + "/trace")
	require.NoError(t, err)
	defer trace.Close()
	if rollback || os.Getenv("TRANSITION_SCOPE") == "ramp" {
		// Pinned Go calcRampThreshold uses the workflow ID, independent of run ID.
		threshold := func(id string) float64 { return 100 * float64(farm.Fingerprint32([]byte(id))) / (1 << 32) }
		selectID := func(prefix string, low, high float64) string {
			for i := 0; i < 10000; i++ {
				id := fmt.Sprintf("%s-%d", prefix, i)
				v := threshold(id)
				if low < v && v <= high {
					return id
				}
			}
			t.Fatal("no ID in requested interval")
			return ""
		}
		verifyRoute := func(target string, pct float32) {
			require.Eventually(t, func() bool {
				d, e := svc.DescribeWorkerDeployment(ctx, &ws.DescribeWorkerDeploymentRequest{Namespace: ns, DeploymentName: fleet})
				if e != nil {
					return false
				}
				matches := func(cfg *deployment.RoutingConfig) bool {
					return cfg.GetCurrentDeploymentVersion().GetBuildId() == "blue" && cfg.GetRampingDeploymentVersion().GetBuildId() == target && cfg.GetRampingVersionPercentage() == pct && (target != "" || (cfg.GetRampingDeploymentVersion() == nil && cfg.GetRampingVersion() == ""))
				}
				if !matches(d.GetWorkerDeploymentInfo().GetRoutingConfig()) {
					return false
				}
				r, e := matching.GetTaskQueueUserData(ctx, &m.GetTaskQueueUserDataRequest{NamespaceId: desc.NamespaceInfo.Id, TaskQueue: q, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW})
				if e != nil {
					return false
				}
				types := []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW}
				if rollback {
					types = append(types, enums.TASK_QUEUE_TYPE_ACTIVITY)
				}
				for _, typ := range types {
					data := r.GetUserData().GetData().GetPerType()[int32(typ)].GetDeploymentData().GetDeploymentsData()[fleet]
					if !matches(data.GetRoutingConfig()) || data.GetVersions()["blue"].GetStatus() != enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT || (data.GetVersions()["green"].GetStatus() == enums.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING) != (target == "green") {
						return false
					}
				}
				return true
			}, 45*time.Second, 250*time.Millisecond, "ramp target=%q pct=%v", target, pct)
		}
		setRoute := func(target string, pct float32) {
			before, e := svc.DescribeWorkerDeployment(ctx, &ws.DescribeWorkerDeploymentRequest{Namespace: ns, DeploymentName: fleet})
			require.NoError(t, e)
			_, e = svc.SetWorkerDeploymentRampingVersion(ctx, &ws.SetWorkerDeploymentRampingVersionRequest{Namespace: ns, DeploymentName: fleet, BuildId: target, Percentage: pct, Identity: "private-ramp", ConflictToken: before.ConflictToken})
			require.NoError(t, e)
			verifyRoute(target, pct)
		}
		ramp := func(pct float32) { setRoute("green", pct) }
		seen := map[string]bool{}
		record := func(stage int, pct float32, run client.WorkflowRun, build string, pinned bool) {
			require.False(t, seen[run.GetRunID()])
			seen[run.GetRunID()] = true
			behavior, minTasks := enums.VERSIONING_BEHAVIOR_AUTO_UPGRADE, 1
			if pinned {
				behavior, minTasks = enums.VERSIONING_BEHAVIOR_PINNED, 2
				check(run, build, behavior, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
				require.NoError(t, cli.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "release", true))
			}
			actual := finish(run, build, behavior, minTasks)
			_, e := fmt.Fprintf(trace, "stage=%d ramp=%.1f pinned=%t id=%s threshold=%.8f worker=%s\n", stage, pct, pinned, run.GetID(), threshold(run.GetID()), actual)
			require.NoError(t, e)
		}
		// One stable ID per equal-width bucket, reused only after completion.
		probes := func(stage int, pct float32) {
			for i := 0; i < 16; i++ {
				low := float64(i) * 6.25
				id := selectID("ramp", low, low+6.25)
				build := "blue"
				if threshold(id) <= float64(pct) {
					build = "green"
				}
				record(stage, pct, start("NewUnpinned", id), build, false)
			}
		}
		if retry {
			ramp(75)
			var db *pgx.Conn
			if queued || pickup {
				db, err = pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/"+os.Getenv("DBNAME")+"?sslmode=disable")
				require.NoError(t, err)
				defer db.Close(ctx)
			}
			var held, controls, delayed, sweeps [2]client.WorkflowRun
			expected := map[string][]string{}
			for i := range held {
				if cleanup {
					sweeps[i] = start("ExistingPinned", selectID(fmt.Sprintf("sweep-%d", i), 0, 75))
					check(sweeps[i], "green", enums.VERSIONING_BEHAVIOR_PINNED, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
					expected[sweeps[i].GetRunID()] = []string{"private-green/1"}
				}
				held[i] = start("ExistingPinned", selectID(fmt.Sprintf("retry-%d", i), 0, 75))
				check(held[i], "green", enums.VERSIONING_BEHAVIOR_PINNED, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
				expected[held[i].GetRunID()] = []string{"private-green/1", "private-green/2"}
				if combined {
					delayed[i] = start("ExistingPinned", selectID(fmt.Sprintf("backoff-%d", i), 0, 75))
					check(delayed[i], "green", enums.VERSIONING_BEHAVIOR_PINNED, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
					expected[delayed[i].GetRunID()] = []string{"private-green/1", "private-green/2"}
				}
				if paired {
					controls[i] = start("ExistingPinned", selectID(fmt.Sprintf("control-%d", i), 0, 75))
					check(controls[i], "green", enums.VERSIONING_BEHAVIOR_PINNED, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
					expected[controls[i].GetRunID()] = []string{"private-green/1", "private-green/2"}
					expected[held[i].GetRunID()] = []string{"private-green/1"}
				}
			}
			owner := kind
			for phase, target := range []string{"green", ""} {
				setRoute(target, 0)
				run := held[phase]
				companion := delayed[phase]
				var retryDue, beat time.Time
				var retrySchedule int64
				snapshotTransfer := func(stage string) {
					if !probeRetry {
						return
					}
					rows, e := db.Query(ctx, `SELECT task_id,data FROM transfer_tasks WHERE position(convert_to($1::text,'UTF8') IN data)>0`, companion.GetRunID())
					require.NoError(t, e)
					defer rows.Close()
					var ids []int64
					for rows.Next() {
						var raw []byte
						var id int64
						require.NoError(t, rows.Scan(&id, &raw))
						var task persistence.TransferTaskInfo
						require.NoError(t, proto.Unmarshal(raw, &task))
						if task.GetTaskType() != serverenum.TASK_TYPE_TRANSFER_ACTIVITY_TASK {
							continue
						}
						require.Equal(t, companion.GetRunID(), task.GetRunId())
						require.Equal(t, desc.NamespaceInfo.Id, task.GetNamespaceId())
						require.Equal(t, companion.GetID(), task.GetWorkflowId())
						require.Equal(t, retrySchedule, task.GetScheduledEventId())
						require.Equal(t, id, task.GetTaskId())
						require.Zero(t, task.GetStamp())
						ids = append(ids, id)
					}
					require.NoError(t, rows.Err())
					t.Logf("TRANSFER run=%s stage=%s at=%d schedule=%d ids=%v stamp=0", companion.GetRunID(), stage, time.Now().UnixNano(), retrySchedule, ids)
				}
				companionStarted := func() bool { return probeRetry && attempts(companion) == 2 }
				verifyBackoff := func() {
					if !combined || companionStarted() {
						return
					}
					d, e := svc.DescribeWorkflowExecution(ctx, &ws.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: execution(companion)})
					require.NoError(t, e)
					require.Len(t, d.PendingActivities, 1)
					a := d.PendingActivities[0]
					v := d.GetWorkflowExecutionInfo().GetVersioningInfo()
					require.Equal(t, enums.VERSIONING_BEHAVIOR_PINNED, v.GetBehavior())
					require.Equal(t, "green", v.GetDeploymentVersion().GetBuildId())
					require.Equal(t, fleet, v.GetDeploymentVersion().GetDeploymentName())
					require.Equal(t, enums.PENDING_ACTIVITY_STATE_SCHEDULED, a.GetState())
					require.EqualValues(t, 2, a.GetAttempt())
					require.Equal(t, 1, attempts(companion))
					require.Equal(t, "private-green", a.GetLastWorkerIdentity())
					require.True(t, saved(a.GetHeartbeatDetails(), companion.GetRunID()))
					require.True(t, beat.Equal(a.GetLastHeartbeatTime().AsTime()))
					require.Equal(t, enums.TIMEOUT_TYPE_HEARTBEAT, a.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType())
					require.True(t, retryDue.Equal(a.GetNextAttemptScheduleTime().AsTime()))
					schedule := durableBackoff(ctx, t, db, desc.NamespaceInfo.Id, companion, retryDue, beat, checkpoint(companion.GetRunID()))
					if retrySchedule == 0 {
						retrySchedule = schedule
					}
					require.Equal(t, retrySchedule, schedule)
					t.Logf("verified durable backoff run=%s attempt=2 due=%s checkpoint=%s", companion.GetRunID(), retryDue, checkpoint(companion.GetRunID()))
				}
				if combined {
					require.NoError(t, cli.SignalWorkflow(ctx, companion.GetID(), companion.GetRunID(), "release", true))
					require.Eventually(t, func() bool {
						d, e := svc.DescribeWorkflowExecution(ctx, &ws.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: execution(companion)})
						if e != nil || len(d.PendingActivities) != 1 {
							return false
						}
						a := d.PendingActivities[0]
						if !saved(a.GetHeartbeatDetails(), companion.GetRunID()) || a.GetLastHeartbeatTime() == nil {
							return false
						}
						if a.GetAttempt() == 1 {
							beat = a.GetLastHeartbeatTime().AsTime()
							return false
						}
						if beat.IsZero() || a.GetNextAttemptScheduleTime() == nil {
							return false
						}
						retryDue = a.GetNextAttemptScheduleTime().AsTime()
						return true
					}, 25*time.Second, 150*time.Millisecond, "confirmed heartbeat then scheduled retry")
					verifyBackoff()
					if probeRetry {
						deadlines[companion.GetRunID()] = retryDue
						snapshotTransfer("scheduled")
					} else {
						// A restart can replay the stamp-zero original transfer during backoff.
						// Wait for the normal transfer checkpoint without changing service settings.
						until := time.Now().Add(45 * time.Second)
						for {
							var transfers int
							require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM transfer_tasks WHERE position(convert_to($1::text,'UTF8') IN data)>0`, companion.GetRunID()).Scan(&transfers))
							if transfers == 0 {
								break
							}
							require.True(t, time.Now().Before(until), "original transfer not drained")
							time.Sleep(250 * time.Millisecond)
						}
						verifyBackoff()
						t.Logf("original transfers drained before handoff run=%s", companion.GetRunID())
					}
				}
				require.NoError(t, cli.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "release", true))
				var due, firstStart, lastBeat time.Time
				if pickup {
					running := func() bool {
						d, e := svc.DescribeWorkflowExecution(ctx, &ws.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: execution(run)})
						if e != nil || len(d.PendingActivities) != 1 || attempts(run) != 1 {
							return false
						}
						a := d.PendingActivities[0]
						v := d.GetWorkflowExecutionInfo().GetVersioningInfo()
						if a.GetState() != enums.PENDING_ACTIVITY_STATE_STARTED || a.GetAttempt() != 1 || a.GetLastWorkerIdentity() != "private-green" || a.GetLastStartedTime() == nil || v.GetBehavior() != enums.VERSIONING_BEHAVIOR_PINNED || v.GetDeploymentVersion().GetBuildId() != "green" {
							return false
						}
						if heartbeat {
							if a.GetLastHeartbeatTime() == nil || !saved(a.GetHeartbeatDetails(), run.GetRunID()) {
								return false
							}
							beat := a.GetLastHeartbeatTime().AsTime()
							if lastBeat.IsZero() {
								lastBeat = beat
							}
							if !lastBeat.Equal(beat) || !time.Now().Before(beat.Add(heartbeatLimit)) {
								return false
							}
						}
						if firstStart.IsZero() {
							firstStart = a.GetLastStartedTime().AsTime()
						}
						return firstStart.Equal(a.GetLastStartedTime().AsTime()) && time.Now().Before(firstStart.Add(executionLimit))
					}
					require.Eventually(t, running, 15*time.Second, 100*time.Millisecond, "green attempt one picked up")
					services := []string{"matching"}
					if swapHistory {
						services = []string{"history"}
					}
					if combined {
						services = []string{"history", "matching"}
						if (historyKind == matchingKind) == (phase == 1) {
							services[0], services[1] = services[1], services[0]
						}
					}
					for index, service := range services {
						verifyBackoff()
						if swapHistory {
							oldPID := c.PIDs()[service]
							previous := map[string]string{"history": historyKind, "matching": matchingKind}[service]
							next := map[string]string{"go": "rust", "rust": "go"}[previous]
							if controlArm {
								next = "go"
							}
							snapshotTransfer("before-" + service)
							require.NoError(t, c.StopService(service))
							snapshotTransfer("exit-" + service)
							_, exitErr := os.Stat(fmt.Sprintf("/proc/%d", oldPID))
							require.True(t, os.IsNotExist(exitErr), "old %s PID %d still present", service, oldPID)
							if service == "history" {
								t.Logf("phase=%d clean History exit impl=%s pid=%d checkpoint=%s", phase, historyKind, oldPID, checkpoint(run.GetRunID()))
								historyKind = next
								require.NoError(t, c.StartStoppedHistory(ctx, historyKind))
								historyPID = c.PIDs()[service]
							} else {
								t.Logf("phase=%d clean Matching exit impl=%s pid=%d", phase, matchingKind, oldPID)
								matchingKind = next
								owner = next
								require.NoError(t, c.StartMatchingReplacement(ctx, next, oldPID))
								matchingPID = c.PIDs()[service]
							}
							snapshotTransfer("ready-" + service)
							require.NotEqual(t, oldPID, c.PIDs()[service])
							t.Logf("phase=%d step=%d service=%s from=%s to=%s old=%d new=%d", phase, index, service, previous, next, oldPID, c.PIDs()[service])
						} else {
							owner = map[string]string{"go": "rust", "rust": "go"}[owner]
							require.NoError(t, c.SwapMatching(ctx, owner))
						}
						verifyRoute(target, 0)
						verifyHistory()
						verifyBackoff()
						if swapHistory {
							require.Eventually(t, running, 10*time.Second, 100*time.Millisecond, "same checkpoint before heartbeat deadline")
							t.Logf("phase=%d restored live checkpoint=%s history=%s heartbeat=%s", phase, checkpoint(run.GetRunID()), historyKind, lastBeat)
						} else {
							require.True(t, running())
						}
						if combined && index == 0 {
							probe := start("NewUnpinned", selectID(fmt.Sprintf("blue-between-%d", phase), 0, 75))
							expected[probe.GetRunID()] = []string{"private-blue/1"}
							record(phase*3, 0, probe, "blue", false)
							require.True(t, running())
						}
					}
					blue := start("NewUnpinned", selectID(fmt.Sprintf("blue-running-%d", phase), 0, 75))
					expected[blue.GetRunID()] = []string{"private-blue/1"}
					stage := phase*2 + 1
					if combined {
						stage = phase*3 + 1
					}
					record(stage, 0, blue, "blue", false)
					verifyBackoff()
					require.True(t, running())
					t.Logf("phase=%d owner=%s target=%q green started=%s blue completed during attempt one", phase, owner, target, firstStart)
				}
				pendingRun := func(run client.WorkflowRun, backoff bool, due *time.Time) bool {
					d, e := svc.DescribeWorkflowExecution(ctx, &ws.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: execution(run)})
					if e != nil || len(d.PendingActivities) != 1 || attempts(run) != 1 {
						return false
					}
					a := d.PendingActivities[0]
					maxAttempts := int32(2)
					if startExpiry && run.GetRunID() == held[phase].GetRunID() {
						maxAttempts = 4
					}
					if a.GetState() != enums.PENDING_ACTIVITY_STATE_SCHEDULED || a.GetAttempt() != 2 || a.GetMaximumAttempts() != maxAttempts || a.GetLastWorkerIdentity() != "private-green" {
						return false
					}
					if pickup {
						deadline := firstStart.Add(executionLimit)
						if heartbeat {
							if !saved(a.GetHeartbeatDetails(), run.GetRunID()) || !lastBeat.Equal(a.GetLastHeartbeatTime().AsTime()) || !a.GetLastAttemptCompleteTime().AsTime().Before(deadline) {
								return false
							}
							deadline = lastBeat.Add(heartbeatLimit)
						}
						if a.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType() != prior || time.Now().Before(deadline.Add(-time.Millisecond)) {
							return false
						}
					} else if a.GetLastFailure().GetApplicationFailureInfo().GetType() != cause {
						return false
					}
					if !backoff {
						return a.GetNextAttemptScheduleTime() == nil && !time.Now().Before(*due)
					}
					if a.GetNextAttemptScheduleTime() == nil {
						return false
					}
					next := a.GetNextAttemptScheduleTime().AsTime()
					if due.IsZero() {
						*due = next
					}
					return next.Equal(*due) && time.Now().Before(*due)
				}
				var controlDue time.Time
				pending := func(backoff bool) bool { return pendingRun(run, backoff, &due) }
				if paired {
					control := controls[phase]
					require.NoError(t, cli.SignalWorkflow(ctx, control.GetID(), control.GetRunID(), "release", true))
					require.Eventually(t, func() bool { return pendingRun(control, true, &controlDue) }, 15*time.Second, 100*time.Millisecond)
				}
				retryWait := 15 * time.Second
				if pickup {
					retryWait += executionLimit
				}
				require.Eventually(t, func() bool { return pending(true) }, retryWait, 100*time.Millisecond, "scheduled retry")
				stopGreen()
				recoveredEarly := companionStarted()
				if probeRetry || cleanup {
					deadlines[companion.GetRunID()] = retryDue
					deadlines[run.GetRunID()] = due
					durableBackoff(ctx, t, db, desc.NamespaceInfo.Id, run, due, lastBeat, checkpoint(run.GetRunID()))
					if !cleanup {
						require.True(t, due.Before(retryDue))
					}
					if recoveredEarly {
						finish(companion, "green", enums.VERSIONING_BEHAVIOR_PINNED, 2)
					}
				}
				require.True(t, pending(true))
				verifyBackoff()
				if pickup {
					h, e := svc.GetWorkflowExecutionHistory(ctx, &ws.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution(run)})
					require.NoError(t, e)
					require.Empty(t, h.NextPageToken)
					var id int64
					for _, ev := range h.History.Events {
						if ev.GetActivityTaskScheduledEventAttributes() != nil {
							id = ev.GetEventId()
						}
					}
					require.Positive(t, id)
					rows := func() map[string]string {
						ids := map[string]int64{run.GetRunID(): id}
						runs := map[string]client.WorkflowRun{run.GetRunID(): run}
						deadlines := map[string]time.Time{run.GetRunID(): due}
						if combined {
							ids[companion.GetRunID()] = retrySchedule
							runs[companion.GetRunID()] = companion
							deadlines[companion.GetRunID()] = retryDue
						}
						return retryRows(ctx, t, db, desc.NamespaceInfo.Id, q, ids, runs, deadlines)
					}
					require.Eventually(t, func() bool { return pending(false) }, delay+5*time.Second, 250*time.Millisecond)
					until := time.Now().Add(20 * time.Second)
					wantRows := 1
					if cleanup {
						wantRows = 2
						until = retryDue.Add(30 * time.Second)
						if due.After(retryDue) {
							until = due.Add(30 * time.Second)
						}
					}
					for len(rows()) != wantRows {
						require.True(t, time.Now().Before(until), "retry row missing")
						time.Sleep(250 * time.Millisecond)
					}
					check(run, "green", enums.VERSIONING_BEHAVIOR_PINNED, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
					blue := start("NewUnpinned", selectID(fmt.Sprintf("blue-after-timeout-%d", phase), 0, 75))
					expected[blue.GetRunID()] = []string{"private-blue/1"}
					stage := phase*2 + 2
					if combined {
						stage = phase*3 + 2
					}
					record(stage, 0, blue, "blue", false)
					require.True(t, pending(false))
					require.Contains(t, rows(), run.GetRunID())
					if combined && !recoveredEarly {
						require.Equal(t, 1, attempts(companion))
						if !cleanup {
							verifyBackoff()
						} else {
							require.False(t, time.Now().Before(retryDue))
						}
					}
					var pairedQueue *cleanupQueue
					if cleanup {
						pairedQueue = observePair(ctx, t, db, matching, desc.NamespaceInfo.Id, q, rows())
						pairedQueue.backlog(2)
						t.Logf("release phase=%d matching=%s at=%d", phase, matchingKind, time.Now().UnixNano())
					}
					greenWorker = launch("green", false)
					actual := finish(run, "green", enums.VERSIONING_BEHAVIOR_PINNED, 2)
					if cleanup {
						finish(companion, "green", enums.VERSIONING_BEHAVIOR_PINNED, 2)
						delivered := time.Now()
						pairedQueue.sample("completed")
						pairedQueue.backlog(0)
						pairedQueue.wait(false)
						pairedQueue.sample("acked")
						if idle {
							require.True(t, pairedQueue.loaded())
							old := matchingPID
							lease := pairedQueue.lease
							stopGreen()
							stopBlue()
							quiet := time.Now()
							// No Matching calls or SDK pollers during the observation window.
							for _, seconds := range []int{30, 150, 290, 330} {
								time.Sleep(time.Until(quiet.Add(time.Duration(seconds) * time.Second)))
								require.True(t, pairedQueue.sample(fmt.Sprintf("quiet%d", seconds)))
								require.Equal(t, lease, pairedQueue.lease)
							}
							require.False(t, pairedQueue.loaded(), "green activity queue still loaded after %s", time.Since(quiet))
							verifyHistory()
							require.Equal(t, old, c.PIDs()["matching"])
							t.Logf("idle unload phase=%d matching=%s pid=%d quiet=%s remaining=%d", phase, matchingKind, old, time.Since(quiet), pairedQueue.remaining)
							blueWorker = launch("blue", false)
							greenWorker = launch("green", false)
							until := time.Now().Add(20 * time.Second)
							for !pairedQueue.loaded() {
								require.True(t, time.Now().Before(until), "green worker did not reopen queue")
								time.Sleep(250 * time.Millisecond)
							}
							pairedQueue.backlog(0)
							require.Never(t, func() bool { return attempts(run) != 2 || attempts(companion) != 2 }, 5*time.Second, 100*time.Millisecond)
							require.True(t, pairedQueue.sample("reopened"))
							require.Greater(t, pairedQueue.lease, lease)
							verifyHistory()
						} else {
							time.Sleep(time.Until(delivered.Add(30 * time.Second)))
							require.True(t, pairedQueue.sample("idle30"))
							pairedQueue.backlog(0)
							old := matchingPID
							require.NoError(t, c.StopService("matching"))
							_, statErr := os.Stat(fmt.Sprintf("/proc/%d", old))
							require.True(t, os.IsNotExist(statErr))
							require.True(t, pairedQueue.sample("stopped"))
							require.NoError(t, c.StartMatchingReplacement(ctx, matchingKind, old))
							matchingPID = c.PIDs()["matching"]
							verifyHistory()
							verifyRoute(target, 0)
							pairedQueue.backlog(0)
							require.Never(t, func() bool { return attempts(run) != 2 || attempts(companion) != 2 }, 5*time.Second, 100*time.Millisecond)
							require.True(t, pairedQueue.sample("restarted"))
						}
						// A further persisted activity advances the same queue's deletion boundary.
						stopGreen()
						greenWorker = launch("green", true)
						sweep := sweeps[phase]
						require.NoError(t, cli.SignalWorkflow(ctx, sweep.GetID(), sweep.GetRunID(), "release", true))
						pairedQueue.backlog(1)
						pairedQueue.capture(sweep.GetRunID())
						stopGreen()
						greenWorker = launch("green", false)
						finish(sweep, "green", enums.VERSIONING_BEHAVIOR_PINNED, 2)
						pairedQueue.backlog(0)
						pairedQueue.wait(true)
						pairedQueue.sample("advanced")
					} else if combined && !recoveredEarly {
						// Let the first ack drain before the second delivery. A second ack
						// inside the cleanup interval need not start a new range deletion.
						stopGreen()
						verifyBackoff()
						for len(rows()) != 0 {
							require.True(t, time.Now().Before(retryDue), "first retry row still present at companion deadline")
							time.Sleep(250 * time.Millisecond)
						}
						for time.Now().Before(retryDue) {
							require.Equal(t, 1, attempts(companion))
							time.Sleep(100 * time.Millisecond)
						}
						until = retryDue.Add(15 * time.Second)
						for len(rows()) == 0 {
							require.True(t, time.Now().Before(until), "companion retry missing")
							time.Sleep(250 * time.Millisecond)
						}
						require.Contains(t, rows(), companion.GetRunID())
						require.Equal(t, 1, attempts(companion))
						greenWorker = launch("green", false)
						finish(companion, "green", enums.VERSIONING_BEHAVIOR_PINNED, 2)
					}
					until = time.Now().Add(30 * time.Second)
					for len(rows()) != 0 {
						require.True(t, time.Now().Before(until), "retry row not drained")
						time.Sleep(250 * time.Millisecond)
					}
					d, e := svc.DescribeWorkflowExecution(ctx, &ws.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: execution(run)})
					require.NoError(t, e)
					require.Empty(t, d.PendingActivities)
					require.Never(t, func() bool { return attempts(run) != 2 }, 3*time.Second, 100*time.Millisecond)
					if combined {
						var remaining int
						rid := uuid.MustParse(companion.GetRunID())
						require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM activity_info_maps WHERE workflow_id=$1 AND run_id=$2`, companion.GetID(), rid[:]).Scan(&remaining))
						require.Zero(t, remaining)
						t.Logf("backoff recovered id=%s green attempts=%d drained=1", companion.GetID(), attempts(companion))
					}
					reason := "START_TO_CLOSE"
					if heartbeat {
						reason = "HEARTBEAT restored=chunk-17"
					}
					_, err = fmt.Fprintf(trace, "phase=%d recovered=%s worker=%s calls=%d prior=%s drained=1\n", phase, run.GetID(), actual, attempts(run), reason)
					require.NoError(t, err)
					continue
				}
				var snapshot map[string]string
				scheduleIDs := map[string]int64{}
				readRows := func() map[string]string {
					control := controls[phase]
					return retryRows(ctx, t, db, desc.NamespaceInfo.Id, q, scheduleIDs, map[string]client.WorkflowRun{run.GetRunID(): run, control.GetRunID(): control}, map[string]time.Time{run.GetRunID(): due, control.GetRunID(): controlDue})
				}
				waitRows := func(n int) map[string]string {
					until := time.Now().Add(30 * time.Second)
					for {
						rows := readRows()
						if len(rows) == n {
							return rows
						}
						require.True(t, time.Now().Before(until), "expected %d persisted retries, got %v", n, rows)
						time.Sleep(250 * time.Millisecond)
					}
				}
				if queued {
					for _, r := range []client.WorkflowRun{run, controls[phase]} {
						h, e := svc.GetWorkflowExecutionHistory(ctx, &ws.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution(r)})
						require.NoError(t, e)
						for _, ev := range h.History.Events {
							if ev.GetActivityTaskScheduledEventAttributes() != nil {
								scheduleIDs[r.GetRunID()] = ev.GetEventId()
							}
						}
						require.Positive(t, scheduleIDs[r.GetRunID()])
					}
					require.Eventually(t, func() bool { return pending(false) && pendingRun(controls[phase], false, &controlDue) }, delay+5*time.Second, 250*time.Millisecond)
					snapshot = waitRows(2)
					t.Logf("phase=%d durable retry rows before swap %v", phase, snapshot)
				}
				owner = map[string]string{"go": "rust", "rust": "go"}[owner]
				require.NoError(t, c.SwapMatching(ctx, owner))
				verifyRoute(target, 0)
				require.True(t, pending(!queued))
				if queued {
					require.Equal(t, snapshot, readRows())
					require.True(t, pendingRun(controls[phase], false, &controlDue))
				}
				if paired && !expiry {
					require.NoError(t, cli.CancelWorkflow(ctx, run.GetID(), run.GetRunID()))
					require.True(t, pending(!queued))
					greenWorker = launch("green", true)
					check(run, "green", enums.VERSIONING_BEHAVIOR_PINNED, enums.WORKFLOW_EXECUTION_STATUS_CANCELED)
					stopGreen()
					require.Equal(t, !queued, time.Now().Before(due))
					h, e := svc.GetWorkflowExecutionHistory(ctx, &ws.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution(run)})
					require.NoError(t, e)
					require.Empty(t, h.NextPageToken)
					var scheduled, requested int64
					var events []string
					for _, ev := range h.History.Events {
						if a := ev.GetWorkflowTaskCompletedEventAttributes(); a != nil {
							require.Equal(t, "private-green", a.GetIdentity())
						}
						if ev.GetActivityTaskScheduledEventAttributes() != nil {
							scheduled = ev.GetEventId()
							events = append(events, "scheduled")
						}
						if ev.GetWorkflowExecutionCancelRequestedEventAttributes() != nil {
							require.Equal(t, !queued, ev.GetEventTime().AsTime().Before(due))
							events = append(events, "workflow-request")
						}
						if a := ev.GetActivityTaskCancelRequestedEventAttributes(); a != nil {
							require.Equal(t, scheduled, a.GetScheduledEventId())
							requested = ev.GetEventId()
							events = append(events, "activity-request")
						}
						if a := ev.GetActivityTaskCanceledEventAttributes(); a != nil {
							require.Equal(t, scheduled, a.GetScheduledEventId())
							require.Equal(t, requested, a.GetLatestCancelRequestedEventId())
							require.Zero(t, a.GetStartedEventId())
							require.Equal(t, !queued, ev.GetEventTime().AsTime().Before(due))
							events = append(events, "activity-canceled")
						}
						if ev.GetWorkflowExecutionCanceledEventAttributes() != nil {
							events = append(events, "workflow-canceled")
						}
						require.Nil(t, ev.GetActivityTaskStartedEventAttributes())
						require.Nil(t, ev.GetActivityTaskCompletedEventAttributes())
						require.Nil(t, ev.GetActivityTaskFailedEventAttributes())
						require.Nil(t, ev.GetActivityTaskTimedOutEventAttributes())
					}
					require.Equal(t, []string{"scheduled", "workflow-request", "activity-request", "activity-canceled", "workflow-canceled"}, events)
					_, err = fmt.Fprintf(trace, "phase=%d canceled=%s events=%v\n", phase, run.GetID(), events)
					require.NoError(t, err)
					pending = func(backoff bool) bool {
						return attempts(run) == 1 && time.Now().Before(due) == backoff && pendingRun(controls[phase], backoff, &controlDue)
					}
				}
				for i := 0; i < 2; i++ {
					if expiry && i == 1 {
						// Observe the timer in History before any green poller returns.
						require.Eventually(t, func() bool {
							d, e := svc.DescribeWorkflowExecution(ctx, &ws.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: execution(run)})
							return e == nil && len(d.PendingActivities) == 0 && d.GetPendingWorkflowTask() != nil
						}, closeLimit, 250*time.Millisecond, "expiry workflow task waiting")
						h, e := svc.GetWorkflowExecutionHistory(ctx, &ws.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution(run)})
						require.NoError(t, e)
						require.Empty(t, h.NextPageToken)
						var deadline, closeDeadline time.Time
						timeoutType, label := enums.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, "schedule-to-close"
						if startExpiry {
							timeoutType, label = enums.TIMEOUT_TYPE_SCHEDULE_TO_START, "schedule-to-start"
						}
						var events []string
						for _, ev := range h.History.Events {
							if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
								closeDeadline = ev.GetEventTime().AsTime().Add(a.GetScheduleToCloseTimeout().AsDuration())
								if startExpiry {
									require.Equal(t, activityDeadline, a.GetScheduleToCloseTimeout().AsDuration())
									require.Equal(t, startLimit, a.GetScheduleToStartTimeout().AsDuration())
									require.EqualValues(t, 4, a.GetRetryPolicy().GetMaximumAttempts())
									deadline = due.Add(startLimit)
								} else {
									require.Equal(t, closeLimit, a.GetScheduleToCloseTimeout().AsDuration())
									deadline = closeDeadline
								}
								events = append(events, "scheduled")
							}
							if a := ev.GetActivityTaskTimedOutEventAttributes(); a != nil {
								require.Equal(t, scheduleIDs[run.GetRunID()], a.GetScheduledEventId())
								require.Zero(t, a.GetStartedEventId())
								require.Equal(t, enums.RETRY_STATE_TIMEOUT, a.GetRetryState())
								f := a.GetFailure()
								require.Equal(t, timeoutType, f.GetTimeoutFailureInfo().GetTimeoutType())
								if startExpiry {
									require.True(t, ev.GetEventTime().AsTime().Before(closeDeadline), "schedule-to-close must still have time remaining")
								}
								require.Equal(t, cause, f.GetCause().GetApplicationFailureInfo().GetType())
								require.Equal(t, "planned rollback", f.GetCause().GetMessage())
								require.False(t, ev.GetEventTime().AsTime().Before(deadline.Add(-time.Millisecond)))
								events = append(events, label)
							}
							require.Nil(t, ev.GetActivityTaskStartedEventAttributes())
							require.Nil(t, ev.GetActivityTaskCompletedEventAttributes())
							require.Nil(t, ev.GetActivityTaskFailedEventAttributes())
							require.Nil(t, ev.GetActivityTaskCanceledEventAttributes())
							require.Nil(t, ev.GetActivityTaskCancelRequestedEventAttributes())
						}
						require.Equal(t, []string{"scheduled", label}, events)
						_, err = fmt.Fprintf(trace, "phase=%d expired=%s events=%v retry=TIMEOUT cause=%s\n", phase, run.GetID(), events, cause)
						require.NoError(t, err)
						pending = func(backoff bool) bool {
							return !backoff && attempts(run) == 1 && pendingRun(controls[phase], false, &controlDue)
						}
					}
					if i == 1 {
						require.Eventually(t, func() bool { return pending(false) }, delay+5*time.Second, 250*time.Millisecond, "retry due with green offline")
					}
					stage := phase*2 + i + 1
					blue := start("NewUnpinned", selectID(fmt.Sprintf("blue-retry-%d", stage), 0, 75))
					expected[blue.GetRunID()] = []string{"private-blue/1"}
					record(stage, 0, blue, "blue", false)
					status := enums.WORKFLOW_EXECUTION_STATUS_RUNNING
					if paired && !expiry {
						status = enums.WORKFLOW_EXECUTION_STATUS_CANCELED
					}
					check(run, "green", enums.VERSIONING_BEHAVIOR_PINNED, status)
					require.True(t, pending(!queued && i == 0))
					t.Logf("stage=%d owner=%s target=%q backoff=%t due=%s blue completed with green offline", stage, owner, target, !queued && i == 0, due)
				}
				if expiry {
					// Matching may discard an expired row before pollers return.
					rows := readRows()
					require.Equal(t, snapshot[controls[phase].GetRunID()], rows[controls[phase].GetRunID()])
				} else if queued {
					require.Equal(t, snapshot, readRows(), "both rows still queued before green resumes")
				}
				greenWorker = launch("green", false)
				if paired {
					subject := run
					if expiry {
						check(run, "green", enums.VERSIONING_BEHAVIOR_PINNED, enums.WORKFLOW_EXECUTION_STATUS_FAILED)
					}
					runControl := controls[phase]
					actual := finish(runControl, "green", enums.VERSIONING_BEHAVIOR_PINNED, 2)
					if queued {
						waitRows(0)
						_, err = fmt.Fprintf(trace, "phase=%d queued=2 unchangedAfterSwap=2 drained=2\n", phase)
						require.NoError(t, err)
					}
					observe := 3 * time.Second
					if startExpiry {
						observe = delay + 3*time.Second
					}
					require.Never(t, func() bool { return attempts(subject) != 1 }, observe, 100*time.Millisecond)
					d, e := svc.DescribeWorkflowExecution(ctx, &ws.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: execution(subject)})
					require.NoError(t, e)
					require.Empty(t, d.PendingActivities)
					outcome := "canceled"
					if expiry {
						outcome = "expired"
						h, e := svc.GetWorkflowExecutionHistory(ctx, &ws.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution(subject)})
						require.NoError(t, e)
						require.Empty(t, h.NextPageToken)
						events := h.History.Events
						require.NotEmpty(t, events)
						failure := events[len(events)-1].GetWorkflowExecutionFailedEventAttributes().GetFailure().GetActivityFailureInfo()
						require.NotNil(t, failure)
						require.Equal(t, scheduleIDs[subject.GetRunID()], failure.GetScheduledEventId())
						require.Equal(t, enums.RETRY_STATE_TIMEOUT, failure.GetRetryState())
						for _, ev := range events {
							if a := ev.GetWorkflowTaskCompletedEventAttributes(); a != nil {
								require.Equal(t, "private-green", a.GetIdentity())
							}
						}
					}
					_, err = fmt.Fprintf(trace, "phase=%d %sCalls=%d control=%s calls=%d\n", phase, outcome, attempts(subject), actual, attempts(runControl))
					require.NoError(t, err)
					continue
				}
				actual := finish(run, "green", enums.VERSIONING_BEHAVIOR_PINNED, 2)
				_, err = fmt.Fprintf(trace, "phase=%d recovered=%s worker=%s calls=%d failure=%s\n", phase, run.GetID(), actual, attempts(run), cause)
				require.NoError(t, err)
			}
			stopGreen()
			verifyHistory()
			mu.Lock()
			defer mu.Unlock()
			if cleanup {
				require.Len(t, expected, 12)
			} else if combined {
				require.Len(t, expected, 10)
			} else if paired {
				require.Len(t, expected, 8)
			} else {
				require.Len(t, expected, 6)
			}
			require.Equal(t, expected, observed)
			return
		}
		if outage {
			ramp(75)
			var held [4]client.WorkflowRun
			for i := range held {
				held[i] = start("ExistingPinned", selectID(fmt.Sprintf("outage-%d", i), 0, 75))
				check(held[i], "green", enums.VERSIONING_BEHAVIOR_PINNED, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
			}
			signal := func(run client.WorkflowRun) {
				require.NoError(t, cli.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "release", true))
			}
			pending := func(run client.WorkflowRun, activityTask bool) bool {
				d, e := svc.DescribeWorkflowExecution(ctx, &ws.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: execution(run)})
				if e != nil || attempts(run) != 0 {
					return false
				}
				v := d.GetWorkflowExecutionInfo().GetVersioningInfo()
				if v.GetBehavior() != enums.VERSIONING_BEHAVIOR_PINNED || v.GetDeploymentVersion().GetBuildId() != "green" {
					return false
				}
				if activityTask {
					return len(d.PendingActivities) == 1 && d.PendingActivities[0].GetState() == enums.PENDING_ACTIVITY_STATE_SCHEDULED && d.PendingActivities[0].GetAttempt() == 1
				}
				if d.GetPendingWorkflowTask() == nil || len(d.PendingActivities) != 0 {
					return false
				}
				h, e := svc.GetWorkflowExecutionHistory(ctx, &ws.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution(run)})
				if e != nil {
					return false
				}
				events := h.GetHistory().GetEvents()
				return len(events) > 0 && events[len(events)-1].GetWorkflowTaskScheduledEventAttributes() != nil
			}
			other := map[string]string{"go": "rust", "rust": "go"}[kind]
			for phase, target := range []string{"green", ""} {
				setRoute(target, 0)
				act, wft := held[phase*2], held[phase*2+1]
				stopGreen()
				greenWorker = launch("green", true)
				signal(act)
				require.Eventually(t, func() bool { return pending(act, true) }, 20*time.Second, 100*time.Millisecond, "green activity waiting")
				stopGreen()
				signal(wft)
				waiting := func() {
					require.Eventually(t, func() bool { return pending(act, true) && pending(wft, false) }, 10*time.Second, 100*time.Millisecond, "both green tasks waiting")
				}
				owners := []string{kind, kind, other}
				if phase == 1 {
					owners = []string{other, other, kind}
				}
				for i, owner := range owners {
					waiting()
					if i > 0 {
						require.NoError(t, c.SwapMatching(ctx, owner))
						verifyRoute(target, 0)
						waiting()
					}
					stage := phase*3 + i + 1
					id := selectID(fmt.Sprintf("blue-outage-%d", stage), 0, 75)
					record(stage, 0, start("NewUnpinned", id), "blue", false)
					waiting()
					t.Logf("stage=%d target=%q owner=%s blue completed while green workflow and activity pending", stage, target, owner)
				}
				greenWorker = launch("green", false)
				for _, run := range []client.WorkflowRun{act, wft} {
					actual := finish(run, "green", enums.VERSIONING_BEHAVIOR_PINNED, 2)
					_, err = fmt.Fprintf(trace, "phase=%d recovered=%s worker=%s calls=%d\n", phase, run.GetID(), actual, attempts(run))
					require.NoError(t, err)
				}
			}
			for _, run := range held {
				require.Equal(t, 1, attempts(run))
			}
			return
		}
		if rollback {
			ramp(75)
			var held [6]client.WorkflowRun
			for i := range held {
				held[i] = start("ExistingPinned", selectID(fmt.Sprintf("rollback-%d", i), 0, 75))
				check(held[i], "green", enums.VERSIONING_BEHAVIOR_PINNED, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
			}
			probes(0, 75)
			other := map[string]string{"go": "rust", "rust": "go"}[kind]
			for phase, target := range []string{"green", ""} {
				setRoute(target, 0)
				owners := []string{kind, kind, other}
				if phase == 1 {
					owners = []string{other, other, kind}
				}
				for i, owner := range owners {
					if i > 0 {
						require.NoError(t, c.SwapMatching(ctx, owner))
						verifyRoute(target, 0)
					}
					stage := phase*3 + i + 1
					t.Logf("rollback stage=%d owner=%s target=%q percentage=0", stage, owner, target)
					record(stage, 0, held[stage-1], "green", true)
					probes(stage, 0)
				}
			}
			return
		}
		var blue, green [3]client.WorkflowRun
		pin := func(build string, runs *[3]client.WorkflowRun, low, high float64) {
			for i := range runs {
				id := selectID(fmt.Sprintf("held-%s-%d", build, i), low, high)
				runs[i] = start("ExistingPinned", id)
				check(runs[i], build, enums.VERSIONING_BEHAVIOR_PINNED, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
			}
		}
		pin("blue", &blue, 0, 37.5)
		ramp(62.5)
		pin("green", &green, 37.5, 62.5)
		ramp(37.5)
		for stage, owner := range []string{kind, kind, map[string]string{"go": "rust", "rust": "go"}[kind]} {
			if stage > 0 {
				require.NoError(t, c.SwapMatching(ctx, owner))
				verifyRoute("green", 37.5)
			}
			record(stage, 37.5, blue[stage], "blue", true)
			record(stage, 37.5, green[stage], "green", true)
			probes(stage, 37.5)
		}
		ramp(75)
		probes(3, 75)
		return
	}
	var held [3]client.WorkflowRun
	for i := range held {
		held[i] = start("ExistingPinned", uuid.NewString())
		check(held[i], "blue", enums.VERSIONING_BEHAVIOR_PINNED, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
	}
	promote("green")
	for i, owner := range []string{kind, kind, map[string]string{"go": "rust", "rust": "go"}[kind]} {
		if i > 0 {
			require.NoError(t, c.SwapMatching(ctx, owner))
			current("green")
		}
		run := held[i]
		check(run, "blue", enums.VERSIONING_BEHAVIOR_PINNED, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
		require.NoError(t, cli.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "release", true))
		finish(run, "blue", enums.VERSIONING_BEHAVIOR_PINNED, 2)
		finish(start("NewUnpinned", uuid.NewString()), "green", enums.VERSIONING_BEHAVIOR_AUTO_UPGRADE, 1)
		_, err = fmt.Fprintf(trace, "stage=%d pinned=blue new=green\n", i)
		require.NoError(t, err)
	}
}

// Read both Matching stores. A passed retry deadline alone does not prove enqueue.
func retryRows(ctx context.Context, t *testing.T, db *pgx.Conn, ns, q string, scheduleIDs map[string]int64, runs map[string]client.WorkflowRun, deadlines map[string]time.Time) map[string]string {
	t.Helper()
	rows, e := db.Query(ctx, `SELECT store,task_queue_id,task_id,data FROM (
 SELECT 'priority' AS store,task_queue_id,task_id,data FROM tasks UNION ALL
 SELECT 'fair',task_queue_id,task_id,data FROM tasks_v2) t
 WHERE position(convert_to($1::text,'UTF8') IN task_queue_id)>0 AND get_byte(task_queue_id,octet_length(task_queue_id)-1)=2`, q)
	require.NoError(t, e)
	defer rows.Close()
	found := map[string]string{}
	for rows.Next() {
		var store string
		var key, data []byte
		var id int64
		require.NoError(t, rows.Scan(&store, &key, &id, &data))
		var task persistence.AllocatedTaskInfo
		require.NoError(t, proto.Unmarshal(data, &task))
		info := task.GetData()
		run, ok := runs[info.GetRunId()]
		if !ok {
			continue
		}
		require.Equal(t, ns, info.GetNamespaceId())
		require.Equal(t, run.GetID(), info.GetWorkflowId())
		require.Equal(t, id, task.GetTaskId())
		// A prior attempt can still be awaiting garbage collection.
		if info.GetCreateTime().AsTime().Before(deadlines[run.GetRunID()].Add(-time.Millisecond)) {
			if strings.HasPrefix(run.GetID(), "backoff-") {
				require.FailNow(t, "early retry row", "%v", info)
			}
			continue
		}
		require.NotContains(t, found, run.GetRunID())
		require.Equal(t, scheduleIDs[run.GetRunID()], info.GetScheduledEventId())
		found[run.GetRunID()] = fmt.Sprintf("%s/%x/%d/%x", store, key, id, data)
	}
	require.NoError(t, rows.Err())
	return found
}

// Check the committed History state independently of Describe and of Matching.
func durableBackoff(ctx context.Context, t *testing.T, db *pgx.Conn, ns string, run client.WorkflowRun, due, beat time.Time, progress string) int64 {
	t.Helper()
	var raw []byte
	var schedule int64
	namespaceID, runID := uuid.MustParse(ns), uuid.MustParse(run.GetRunID())
	require.NoError(t, db.QueryRow(ctx, `SELECT schedule_id,data FROM activity_info_maps WHERE namespace_id=$1 AND workflow_id=$2 AND run_id=$3`, namespaceID[:], run.GetID(), runID[:]).Scan(&schedule, &raw))
	var a persistence.ActivityInfo
	require.NoError(t, proto.Unmarshal(raw, &a))
	require.Positive(t, schedule)
	require.Equal(t, schedule, a.GetScheduledEventId())
	require.EqualValues(t, 2, a.GetAttempt())
	require.Zero(t, a.GetStartedEventId())
	require.Equal(t, "private-green", a.GetRetryLastWorkerIdentity())
	require.Equal(t, enums.TIMEOUT_TYPE_HEARTBEAT, a.GetRetryLastFailure().GetTimeoutFailureInfo().GetTimeoutType())
	require.True(t, due.Equal(a.GetScheduledTime().AsTime()))
	require.True(t, beat.Equal(a.GetLastHeartbeatUpdateTime().AsTime()))
	var value string
	require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(a.GetLastHeartbeatDetails(), &value))
	require.Equal(t, progress, value)
	rows, e := db.Query(ctx, `SELECT data FROM timer_tasks WHERE position(convert_to($1::text,'UTF8') IN data)>0`, run.GetRunID())
	require.NoError(t, e)
	defer rows.Close()
	count := 0
	for rows.Next() {
		require.NoError(t, rows.Scan(&raw))
		var timer persistence.TimerTaskInfo
		require.NoError(t, proto.Unmarshal(raw, &timer))
		if timer.GetTaskType() != serverenum.TASK_TYPE_ACTIVITY_RETRY_TIMER || timer.GetRunId() != run.GetRunID() {
			continue
		}
		count++
		t.Logf("TIMER run=%s schedule=%d id=%d stamp=%d due=%d visibility=%d", run.GetRunID(), schedule, timer.GetTaskId(), timer.GetStamp(), due.UnixNano(), timer.GetVisibilityTime().AsTime().UnixNano())
		require.Equal(t, ns, timer.GetNamespaceId())
		require.Equal(t, run.GetID(), timer.GetWorkflowId())
		require.Equal(t, schedule, timer.GetEventId())
		require.EqualValues(t, 2, timer.GetScheduleAttempt())
		require.WithinDuration(t, due, timer.GetVisibilityTime().AsTime(), time.Millisecond)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, 1, count)
	require.True(t, time.Now().Before(due))
	return schedule
}

// Observe one physical activity queue, keeping the durable cursor distinct from row deletion.
type cleanupQueue struct {
	ctx              context.Context
	t                *testing.T
	db               *pgx.Conn
	matching         m.MatchingServiceClient
	ns, name, store  string
	key              []byte
	highPass, highID int64
	remaining        int
	lease            int64
}

func observePair(ctx context.Context, t *testing.T, db *pgx.Conn, matching m.MatchingServiceClient, ns, name string, pair map[string]string) *cleanupQueue {
	require.Len(t, pair, 2)
	c := &cleanupQueue{ctx: ctx, t: t, db: db, matching: matching, ns: ns, name: name}
	for run, row := range pair {
		parts := strings.Split(row, "/")
		require.Len(t, parts, 4)
		key, e := hex.DecodeString(parts[1])
		require.NoError(t, e)
		if c.key == nil {
			c.store, c.key = parts[0], key
		}
		require.Equal(t, c.key, key)
		require.Equal(t, c.store, parts[0])
		c.capture(run)
	}
	c.sample("queued")
	return c
}
func (c *cleanupQueue) capture(run string) {
	var raw []byte
	table := "tasks"
	if c.store == "fair" {
		table = "tasks_v2"
	}
	require.NoError(c.t, c.db.QueryRow(c.ctx, `SELECT data FROM `+table+` WHERE task_queue_id=$1 AND position(convert_to($2::text,'UTF8') IN data)>0`, c.key, run).Scan(&raw))
	var task persistence.AllocatedTaskInfo
	require.NoError(c.t, proto.Unmarshal(raw, &task))
	require.Equal(c.t, run, task.GetData().GetRunId())
	require.Equal(c.t, c.ns, task.GetData().GetNamespaceId())
	pass, id := task.GetTaskPass(), task.GetTaskId()
	if c.store != "fair" {
		pass = 0
	}
	if pass > c.highPass || pass == c.highPass && id > c.highID {
		c.highPass, c.highID = pass, id
	}
	c.t.Logf("queued run=%s store=%s pass=%d id=%d created=%d key=%x", run, c.store, pass, id, task.GetData().GetCreateTime().AsTime().UnixNano(), c.key)
}
func (c *cleanupQueue) backlog(want int64) {
	const version = "planned-fleet:green"
	var count int64
	require.Eventually(c.t, func() bool {
		resp, e := c.matching.DescribeTaskQueuePartition(c.ctx, &m.DescribeTaskQueuePartitionRequest{NamespaceId: c.ns, ReportStats: true, TaskQueuePartition: &internalpb.TaskQueuePartition{TaskQueue: c.name, TaskQueueType: enums.TASK_QUEUE_TYPE_ACTIVITY, PartitionId: &internalpb.TaskQueuePartition_NormalPartitionId{}}, Versions: &queuepb.TaskQueueVersionSelection{BuildIds: []string{version}}})
		if e != nil {
			return false
		}
		stats := resp.GetVersionsInfoInternal()[version].GetPhysicalTaskQueueInfo().GetTaskQueueStats()
		if stats == nil {
			return false
		}
		count = stats.GetApproximateBacklogCount()
		return count == want
	}, 15*time.Second, 250*time.Millisecond, "green backlog want %d", want)
	c.t.Logf("green live backlog=%d at=%d", count, time.Now().UnixNano())
}
func (c *cleanupQueue) sample(stage string) bool {
	meta, tasks := "task_queues", "tasks"
	if c.store == "fair" {
		meta, tasks = "task_queues_v2", "tasks_v2"
	}
	var raw []byte
	var ids []int64
	var lease int64
	require.NoError(c.t, c.db.QueryRow(c.ctx, `SELECT range_id,data,ARRAY(SELECT task_id FROM `+tasks+` WHERE task_queue_id=$1 ORDER BY task_id) FROM `+meta+` WHERE task_queue_id=$1`, c.key).Scan(&lease, &raw, &ids))
	c.remaining = len(ids)
	c.lease = lease
	var info persistence.TaskQueueInfo
	require.NoError(c.t, proto.Unmarshal(raw, &info))
	require.Equal(c.t, c.ns, info.GetNamespaceId())
	require.Equal(c.t, enums.TASK_QUEUE_TYPE_ACTIVITY, info.GetTaskType())
	pass, id := int64(0), info.GetAckLevel()
	if c.store == "fair" {
		require.NotEmpty(c.t, info.Subqueues)
		level := info.Subqueues[0].GetFairAckLevel()
		pass, id = level.GetTaskPass(), level.GetTaskId()
	}
	empty := info.GetApproximateBacklogCount() == 0
	for _, sub := range info.Subqueues {
		empty = empty && sub.GetApproximateBacklogCount() == 0
	}
	if stage != "" {
		c.t.Logf("cleanup stage=%s at=%d lease=%d high=%d/%d ack=%d/%d backlog=%d rows=%v", stage, time.Now().UnixNano(), lease, c.highPass, c.highID, pass, id, info.GetApproximateBacklogCount(), ids)
	}
	return empty && (pass > c.highPass || pass == c.highPass && id >= c.highID)
}
func (c *cleanupQueue) wait(clear bool) {
	until := time.Now().Add(30 * time.Second)
	for !c.sample("") || clear && c.remaining != 0 {
		if time.Now().After(until) {
			c.sample("timeout")
			c.t.Fatalf("durable ACK or cleanup did not converge clear=%t", clear)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// Asking for a specific build could create its physical queue. Enumerate only active versions.
func (c *cleanupQueue) loaded() bool {
	resp, err := c.matching.DescribeTaskQueuePartition(c.ctx, &m.DescribeTaskQueuePartitionRequest{
		NamespaceId: c.ns, OnlyIfLoaded: true,
		TaskQueuePartition: &internalpb.TaskQueuePartition{TaskQueue: c.name, TaskQueueType: enums.TASK_QUEUE_TYPE_ACTIVITY, PartitionId: &internalpb.TaskQueuePartition_NormalPartitionId{}},
		Versions:           &queuepb.TaskQueueVersionSelection{AllActive: true},
	})
	if status.Code(err) == codes.FailedPrecondition && strings.Contains(err.Error(), "partition was not loaded") {
		return false
	}
	require.NoError(c.t, err)
	_, ok := resp.GetVersionsInfoInternal()["planned-fleet:green"]
	return ok
}
