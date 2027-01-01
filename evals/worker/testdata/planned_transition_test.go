package main

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	m "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestPlannedTransition(t *testing.T) {
	kind := os.Getenv("GLOBAL_KIND")
	require.Contains(t, []string{"go", "rust"}, kind)
	for k, want := range map[string]string{"GITHUB_ACTIONS": "true", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "DBNAME": "temporal_planned_" + kind, "VISIBILITY_DBNAME": "temporal_visibility_planned_" + kind} {
		require.Equal(t, want, os.Getenv(k))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	t.Setenv("DYNAMIC_CONFIG", "config/build-handoff.yaml")
	env, err := serverEnvironment()
	require.NoError(t, err)
	c, err := cluster.Start(ctx, cluster.Config{Impl: map[string]string{"matching": kind, "history": "go", "frontend": "go", "worker": "go"}, Env: env, LogDir: os.Getenv("RESULTS"), Binaries: map[string]string{"go": os.Getenv("GO_SERVER"), "rust": os.Getenv("RUST_SERVER")}})
	require.NoError(t, err)
	defer c.Kill()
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
	for _, build := range []string{"blue", "green"} {
		identity := "private-" + build
		w := worker.New(cli, q, worker.Options{Identity: identity, LocalActivityWorkerOnly: true, DeploymentOptions: worker.DeploymentOptions{UseVersioning: true, Version: worker.WorkerDeploymentVersion{DeploymentName: fleet, BuildID: build}, DefaultVersioningBehavior: workflow.VersioningBehaviorPinned}})
		w.RegisterWorkflowWithOptions(func(ctx workflow.Context) (string, error) {
			var release bool
			workflow.GetSignalChannel(ctx, "release").Receive(ctx, &release)
			return identity, nil
		}, workflow.RegisterOptions{Name: "ExistingPinned", VersioningBehavior: workflow.VersioningBehaviorPinned})
		w.RegisterWorkflowWithOptions(func(workflow.Context) (string, error) { return identity, nil }, workflow.RegisterOptions{Name: "NewUnpinned", VersioningBehavior: workflow.VersioningBehaviorAutoUpgrade})
		require.NoError(t, w.Start())
		defer w.Stop()
		require.Eventually(t, func() bool {
			r, e := svc.DescribeWorkerDeploymentVersion(ctx, &ws.DescribeWorkerDeploymentVersionRequest{Namespace: ns, DeploymentVersion: &deployment.WorkerDeploymentVersion{DeploymentName: fleet, BuildId: build}})
			return e == nil && len(r.GetWorkerDeploymentVersionInfo().GetTaskQueueInfos()) > 0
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
		count := 0
		for _, event := range h.History.Events {
			if task := event.GetWorkflowTaskCompletedEventAttributes(); task != nil {
				require.Equal(t, result, task.GetIdentity())
				count++
			}
		}
		require.GreaterOrEqual(t, count, minTasks)
		t.Logf("run=%s build=%s completed_tasks=%d", run.GetRunID(), build, count)
		return result
	}
	promote("blue")
	trace, err := os.Create(os.Getenv("RESULTS") + "/trace")
	require.NoError(t, err)
	defer trace.Close()
	if os.Getenv("TRANSITION_SCOPE") == "ramp" {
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
		verifyRamp := func(pct float32) {
			current("blue")
			require.Eventually(t, func() bool {
				r, e := matching.GetTaskQueueUserData(ctx, &m.GetTaskQueueUserDataRequest{NamespaceId: desc.NamespaceInfo.Id, TaskQueue: q, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW})
				if e != nil {
					return false
				}
				d := r.GetUserData().GetData().GetPerType()[int32(enums.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[fleet]
				cfg := d.GetRoutingConfig()
				return cfg.GetCurrentDeploymentVersion().GetBuildId() == "blue" && cfg.GetRampingDeploymentVersion().GetBuildId() == "green" && cfg.GetRampingVersionPercentage() == pct && d.GetVersions()["green"].GetStatus() == enums.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING
			}, 45*time.Second, 250*time.Millisecond, "green ramp %v", pct)
		}
		ramp := func(pct float32) {
			before, e := svc.DescribeWorkerDeployment(ctx, &ws.DescribeWorkerDeploymentRequest{Namespace: ns, DeploymentName: fleet})
			require.NoError(t, e)
			_, e = svc.SetWorkerDeploymentRampingVersion(ctx, &ws.SetWorkerDeploymentRampingVersionRequest{Namespace: ns, DeploymentName: fleet, BuildId: "green", Percentage: pct, Identity: "private-ramp", ConflictToken: before.ConflictToken})
			require.NoError(t, e)
			verifyRamp(pct)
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
		for stage, owner := range []string{kind, kind, map[string]string{"go": "rust", "rust": "go"}[kind]} {
			if stage > 0 {
				require.NoError(t, c.SwapMatching(ctx, owner))
				verifyRamp(37.5)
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
