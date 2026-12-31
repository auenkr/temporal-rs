package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	computepb "go.temporal.io/api/compute/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	e "go.temporal.io/api/enums/v1"
	h "go.temporal.io/api/history/v1"
	query "go.temporal.io/api/query/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	controller "go.temporal.io/auto-scaled-workers/wci/workflow"
	wci "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	d "go.temporal.io/server/api/deployment/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	internal "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/sdk"
	wd "go.temporal.io/server/service/worker/workerdeployment"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func providerTask(ctx workflow.Context) (string, error) {
	return workflow.GetInfo(ctx).TaskQueueName, nil
}

// A separate internal driver queue leaves all system activity polls to the server.
func describeProvider(ctx workflow.Context, key string) (*d.DescribeVersionFromWorkerDeploymentActivityResult, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue: "temporal-sys-per-ns-tq", ScheduleToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	var result d.DescribeVersionFromWorkerDeploymentActivityResult
	err := workflow.ExecuteActivity(ctx, "DescribeVersionFromWorkerDeployment", &d.DescribeVersionFromWorkerDeploymentActivityArgs{Version: key}).Get(ctx, &result)
	return &result, err
}

func missingProviderQueues(ctx workflow.Context, next string) (bool, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue: "temporal-sys-per-ns-tq", ScheduleToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	var result d.IsVersionMissingTaskQueuesResult
	err := workflow.ExecuteActivity(ctx, "IsVersionMissingTaskQueues", &d.IsVersionMissingTaskQueuesArgs{
		PrevCurrentVersion: "provider.build", NewCurrentVersion: next,
	}).Get(ctx, &result)
	return result.IsMissingTaskQueues, err
}

func checkProviderRead(t *testing.T, ctx context.Context, c client.Client, ns, nsID, phase string, pid int) {
	t.Helper()
	require.True(t, strings.HasPrefix(ns, "evals-deployment-"))
	const queue = "temporal-sys-per-ns-eval-description"
	w := worker.New(c, queue, worker.Options{LocalActivityWorkerOnly: true})
	w.RegisterWorkflow(describeProvider)
	w.RegisterWorkflow(missingProviderQueues)
	require.NoError(t, w.Start())
	defer w.Stop()
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	key := "provider.build"
	kind := "describeProvider"
	checkQueues := strings.HasPrefix(phase, "queues-")
	if checkQueues {
		kind = "missingProviderQueues"
		key = "provider.candidate"
	}
	if phase == "missing" || phase == "queues-unknown" {
		key = "provider.unknown"
	}
	args, err := sdk.PreferProtoDataConverter.ToPayloads(key)
	require.NoError(t, err)
	id := "describe-" + phase
	request := &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: id, WorkflowType: &common.WorkflowType{Name: kind},
		TaskQueue: &tq.TaskQueue{Name: queue, Kind: e.TASK_QUEUE_KIND_NORMAL}, Input: args,
		RequestId: uuid.NewString(), Identity: "fixture", WorkflowTaskTimeout: durationpb.New(10 * time.Second),
		WorkflowExecutionTimeout: durationpb.New(time.Minute), WorkflowRunTimeout: durationpb.New(time.Minute),
	}
	started, err := history.NewHistoryServiceClient(conn).StartWorkflowExecution(ctx, &history.StartWorkflowExecutionRequest{NamespaceId: nsID, StartRequest: request})
	require.NoError(t, err)
	var result d.DescribeVersionFromWorkerDeploymentActivityResult
	var missing bool
	var output any = &result
	if checkQueues {
		output = &missing
	}
	err = c.GetWorkflow(ctx, id, started.RunId).Get(ctx, output)
	if phase == "queues-unknown" {
		require.ErrorContains(t, err, "Version provider.unknown not found in deployment")
	} else if checkQueues {
		require.NoError(t, err)
		require.Equal(t, phase == "queues-backlog" || phase == "queues-rate-only" || phase == "queues-backlog-only" || phase == "queues-restored", missing)
	} else if phase == "missing" {
		require.ErrorContains(t, err, "Worker Deployment Version not found")
	} else {
		require.NoError(t, err)
		var names []string
		for _, q := range result.TaskQueueInfos {
			require.Equal(t, e.TASK_QUEUE_TYPE_WORKFLOW, q.Type)
			names = append(names, q.Name)
		}
		require.ElementsMatch(t, []string{"provider-a", "provider-z"}, names)
	}
	it := c.GetWorkflowHistory(ctx, id, started.RunId, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	count := 0
	for it.HasNext() {
		event, err := it.Next()
		require.NoError(t, err)
		if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
			count++
			require.Equal(t, int32(1), a.Attempt)
			require.Contains(t, a.Identity, "temporal-system@")
			if os.Getenv("WORKER_IMPL") == cluster.Rust {
				require.Equal(t, fmt.Sprintf("temporal-system@rust-worker-%d@%s", pid, ns), a.Identity)
			}
		}
		require.Nil(t, event.GetWorkflowTaskFailedEventAttributes())
	}
	require.Equal(t, 1, count)
	if checkQueues {
		t.Logf("verified membership phase=%s missing=%t error=%t attempt=1", phase, missing, err != nil)
		return
	}
	t.Logf("verified description phase=%s queues=%d attempt=1", phase, len(result.TaskQueueInfos))
}

func TestDeploymentProvider(t *testing.T) {
	if os.Getenv("EVALS_SCENARIO") != "deployment_provider" {
		t.Skip("isolated Worker lifecycle comparison")
	}
	public := os.Getenv("DEPLOYMENT_PUBLIC_DELETE") == "1"
	frontend := cluster.Go
	db := "temporal_deployment_provider_" + os.Getenv("WORKER_IMPL")
	if public {
		frontend = os.Getenv("FRONTEND_IMPL")
		require.Contains(t, []string{cluster.Go, cluster.Rust}, frontend)
		require.Equal(t, "1", os.Getenv("DEPLOYMENT_DELETE"))
		db += "_" + frontend
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != db {
		t.Fatal("requires disposable Actions PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	owner := os.Getenv("WORKER_IMPL")
	if owner != cluster.Rust && owner != cluster.Go {
		t.Fatal("invalid worker")
	}
	target := "evals-deployment-" + uuid.NewString()
	must(os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "namespace"), []byte(target), 0600))
	limit := 100
	eviction := os.Getenv("DEPLOYMENT_EVICTION") == "1"
	demotion := os.Getenv("DEPLOYMENT_DEMOTION") == "1"
	legacy := os.Getenv("DEPLOYMENT_LEGACY") == "1"
	if legacy {
		require.False(t, eviction || demotion || os.Getenv("DEPLOYMENT_INTERRUPT") == "1")
		if strings.HasPrefix(os.Getenv("DEPLOYMENT_LEGACY_SWITCH"), "drain-public-") {
			require.True(t, public)
			require.Equal(t, "drain-public-"+frontend, os.Getenv("DEPLOYMENT_LEGACY_SWITCH"))
			// Seed identical Go histories before selecting the deletion Frontend.
			frontend = cluster.Go
		}
		require.Equal(t, cluster.Go, frontend)
		config := filepath.Join(t.TempDir(), "legacy.yaml")
		must(os.WriteFile(config, []byte(fmt.Sprintf("matching.deploymentWorkflowVersion:\n  - value: 1\n    constraints:\n      namespace: %s\n", target)), 0600))
		if legacyDrain() {
			data, err := os.ReadFile(config)
			must(err)
			must(os.WriteFile(config, append(data, legacyLimit(target)...), 0600))
		}
		t.Setenv("DYNAMIC_CONFIG", config)
	}
	if demotion {
		require.False(t, eviction || os.Getenv("DEPLOYMENT_INTERRUPT") == "1")
		require.Equal(t, cluster.Go, frontend)
		config := filepath.Join(t.TempDir(), "demotion.yaml")
		must(os.WriteFile(config, []byte("matching.enableWorkerDeploymentVersionDemotionSignal:\n  - value: true\n"), 0600))
		t.Setenv("DYNAMIC_CONFIG", config)
	}
	if frontend == cluster.Rust || eviction {
		limit = 3
		config := filepath.Join(t.TempDir(), "deployment.yaml")
		override := fmt.Sprintf("\nmatching.maxVersionsInDeployment:\n  - value: %d\n    constraints:\n      namespace: %s\n", limit, target)
		must(os.WriteFile(config, []byte(override), 0600))
		t.Setenv("DYNAMIC_CONFIG", config)
	}
	if os.Getenv("CONTROLLER_VALIDATION") == "1" {
		config := filepath.Join(t.TempDir(), "validation.yaml")
		must(os.WriteFile(config, []byte("{}\n"), 0600))
		t.Setenv("DYNAMIC_CONFIG", config)
	}
	env, err := serverEnvironment()
	must(err)
	env = append(env, "DEPLOYMENT_ACK_SCHEDULE="+os.Getenv("DEPLOYMENT_ACK_SCHEDULE"))
	env = append(env, "DEPLOYMENT_LEGACY_SWITCH="+os.Getenv("DEPLOYMENT_LEGACY_SWITCH"))
	interrupt := os.Getenv("DEPLOYMENT_INTERRUPT") == "1"
	if os.Getenv("DEPLOYMENT_PINNED") == "1" {
		require.True(t, eviction && interrupt, "pinned refresh requires eviction and interrupt")
	}
	if interrupt {
		require.True(t, public)
	}
	if owner == cluster.Rust || interrupt || eviction || demotion {
		env = append(env, "TEMPORAL_WORKER_BATCH_NAMESPACE="+target, "TEMPORAL_WORKER_DEPLOYMENT_REGISTRATION_EVAL="+target)
		if os.Getenv("DEPLOYMENT_DELETE") == "1" {
			env = append(env, "TEMPORAL_WORKER_DEPLOYMENT_DELETE_EVAL="+target)
		}
	}
	serviceEnv := map[string][]string{}
	var provider *launchProvider
	if os.Getenv("CONTROLLER_LIFECYCLE") == "1" && owner == cluster.Rust {
		require.Equal(t, "1", os.Getenv("DEPLOYMENT_CONTROLLER_CLEANUP"))
		env = append(env, "TEMPORAL_WORKER_CONTROLLER_CLEANUP_EVAL="+target)
		if os.Getenv("CONTROLLER_VALIDATION") == "1" {
			provider = startLaunchProvider(t, serviceEnv)
		}
	}
	services := map[string]string{"frontend": frontend, "matching": cluster.Go, "history": cluster.Go, "worker": owner}
	if legacy {
		services["worker"] = cluster.Go
	}
	servers, err := cluster.Start(ctx, cluster.Config{Impl: services, ServiceEnv: serviceEnv, Env: env, LogDir: os.Getenv("RESULTS"),
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}})
	must(err)
	defer servers.Kill()
	initial := servers.PIDs()
	var swap *deletionSwap
	if interrupt {
		swap = &deletionSwap{servers: servers, services: services, initial: initial}
	}
	dial := func(namespace string) client.Client {
		connection, err := client.DialContext(ctx, client.Options{DataConverter: sdk.PreferProtoDataConverter, HostPort: cluster.FrontendAddress, Namespace: namespace})
		must(err)
		if namespace != "temporal-system" {
			_, err = connection.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
				Namespace: namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
			})
			must(err)
		}
		for {
			if _, err := connection.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: namespace}); err == nil {
				return connection
			}
			must(ctx.Err())
			time.Sleep(200 * time.Millisecond)
		}
	}
	selected := dial(target)
	defer selected.Close()
	other := "evals-deployment-" + uuid.NewString()
	control := dial(other)
	defer control.Close()
	const queue = "temporal-sys-per-ns-tq"
	matchConn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(err)
	defer matchConn.Close()
	queues := matching.NewMatchingServiceClient(matchConn)
	ns, err := selected.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: target})
	must(err)
	nsID := ns.NamespaceInfo.Id

	for service, impl := range services {
		path, err := verifiedExecutable(initial[service], impl)
		must(err)
		t.Log(service, path, initial[service])
	}
	if os.Getenv("DEPLOYMENT_CONTROLLER_CLEANUP") == "1" {
		require.False(t, legacy || eviction || interrupt || demotion)
		require.Equal(t, cluster.Go, frontend)
		checkControllerCleanup(t, ctx, selected, servers, target, nsID, owner, provider)
		if owner == cluster.Rust {
			for _, kind := range []e.TaskQueueType{e.TASK_QUEUE_TYPE_WORKFLOW, e.TASK_QUEUE_TYPE_ACTIVITY} {
				r, err := control.WorkflowService().DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{Namespace: other, TaskQueue: &tq.TaskQueue{Name: queue}, TaskQueueType: kind})
				must(err)
				require.Empty(t, r.Pollers)
			}
		}
		return
	}
	const name, build, key = "provider", "build", "provider.build"
	parent, version := wd.GenerateDeploymentWorkflowID(name), wd.GenerateVersionWorkflowID(name, build)
	ids := []string{parent, version}
	for _, id := range ids {
		_, err := selected.DescribeWorkflowExecution(ctx, id, "")
		var missing *serviceerror.NotFound
		require.ErrorAs(t, err, &missing)
	}
	families := []string{"provider-a", "provider-z"}
	check := func(q string, status e.WorkerDeploymentVersionStatus, rev int64) {
		t.Helper()
		deadline := time.Now().Add(75 * time.Second)
		for {
			r, err := queues.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: nsID, TaskQueue: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
			must(err)
			stored := r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[name]
			if stored.GetVersions()[build].GetStatus() == status && stored.GetRoutingConfig().GetRevisionNumber() == rev {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("timeout %s expected %v rev %d got %v", q, status, rev, stored)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	first := map[string]string{}
	poll := func(q, build string) worker.Worker {
		w := worker.New(selected, q, worker.Options{Identity: "poll-" + q, LocalActivityWorkerOnly: true, DeploymentOptions: worker.DeploymentOptions{UseVersioning: true, Version: worker.WorkerDeploymentVersion{DeploymentName: name, BuildID: build}, DefaultVersioningBehavior: workflow.VersioningBehaviorPinned}})
		w.RegisterWorkflow(providerTask)
		if os.Getenv("DEPLOYMENT_REPLACE_RAMP") == "1" {
			w.RegisterWorkflow(heldRamp)
		}
		must(w.Start())
		return w
	}
	currentPollers := map[string]worker.Worker{}
	if os.Getenv("DEPLOYMENT_LEGACY_ROUTING") == "1" {
		checkLegacyRouting(t, ctx, selected, servers, services, owner, target, nsID, queues, poll, check)
		return
	}
	if legacy {
		checkLegacyRegistration(t, ctx, selected, servers, services, owner, target, ids, poll, check)
		return
	}
	defer func() {
		for _, w := range currentPollers {
			w.Stop()
		}
	}()
	for _, q := range families {
		currentPollers[q] = poll(q, build)
		check(q, e.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE, 0)
		for _, id := range ids {
			info, err := selected.DescribeWorkflowExecution(ctx, id, "")
			must(err)
			run := info.WorkflowExecutionInfo.FirstRunId
			require.NotEmpty(t, run)
			if first[id] != "" {
				require.Equal(t, first[id], run)
			}
			first[id] = run
		}
	}
	state := func() *d.WorkerDeploymentLocalState {
		r, err := selected.QueryWorkflow(ctx, parent, "", wd.QueryDescribeDeployment)
		must(err)
		var resp d.QueryDescribeWorkerDeploymentResponse
		must(r.Get(&resp))
		return resp.State
	}
	if demotion {
		checkDemotion(t, ctx, selected, servers, services, target, parent, version, first, state, check, poll, queues, nsID)
		return
	}
	if eviction {
		checkEviction(t, ctx, selected, servers, services, queues, target, nsID, state, poll, check, swap)
		return
	}
	remove := func(v string) error {
		if public {
			return deletePublicVersion(t, ctx, selected, target, name, v)
		}
		u, err := selected.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: parent, UpdateName: wd.DeleteVersion, Args: []any{&d.DeleteVersionArgs{Identity: "operator", Version: v}}, WaitForStage: client.WorkflowUpdateStageCompleted})
		if err != nil {
			return err
		}
		return u.Get(ctx, nil)
	}
	protect := func(reason string) {
		t.Helper()
		err := remove(key)
		require.ErrorContains(t, err, reason)
		if public {
			var denied *serviceerror.FailedPrecondition
			require.ErrorAs(t, err, &denied)
			require.NotNil(t, state().Versions[key])
			info, err := selected.DescribeWorkflowExecution(ctx, version, "")
			must(err)
			require.Equal(t, first[version], info.WorkflowExecutionInfo.FirstRunId)
			require.Equal(t, e.WORKFLOW_EXECUTION_STATUS_RUNNING, info.WorkflowExecutionInfo.Status)
			t.Logf("verified public FailedPrecondition %s", denied.Message)
		}
	}
	if os.Getenv("DEPLOYMENT_DELETE") == "1" {
		protect("active pollers")
		for _, q := range families {
			check(q, e.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE, 0)
		}
	}
	before := state()
	checkProviderRead(t, ctx, selected, target, nsID, "inactive", initial["worker"])
	checkProviderRead(t, ctx, selected, target, nsID, "missing", initial["worker"])
	require.Len(t, before.Versions, 1)
	require.Equal(t, "__unversioned__", before.RoutingConfig.CurrentVersion)
	require.NotEmpty(t, before.ConflictToken)
	u, err := selected.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: parent, UpdateName: wd.SetCurrentVersion, Args: []any{&d.SetCurrentVersionArgs{Identity: "operator", Version: key, ConflictToken: before.ConflictToken}}, WaitForStage: client.WorkflowUpdateStageCompleted})
	must(err)
	var promoted d.SetCurrentVersionResponse
	must(u.Get(ctx, &promoted))
	require.Equal(t, "__unversioned__", promoted.PreviousVersion)
	require.NotEmpty(t, promoted.ConflictToken)
	require.False(t, bytes.Equal(before.ConflictToken, promoted.ConflictToken))
	checkProviderRead(t, ctx, selected, target, nsID, "current", initial["worker"])
	// Hold one real task on the current version while the candidate gains the
	// omitted family. The inactive candidate must never consume that task.
	const held = "provider-z"
	currentPollers[held].Stop()
	delete(currentPollers, held)
	addCandidate := func(q string) worker.Worker {
		w := poll(q, "candidate")
		require.Eventually(t, func() bool {
			r, err := queues.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: nsID, TaskQueue: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
			return err == nil && r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[name].GetVersions()["candidate"] != nil
		}, 40*time.Second, 250*time.Millisecond)
		return w
	}
	defer addCandidate("provider-a").Stop()
	checkProviderRead(t, ctx, selected, target, nsID, "queues-unknown", initial["worker"])
	stats := func(current string, backlog int64, rate bool) {
		kind := e.TASK_QUEUE_TYPE_WORKFLOW
		q := &tq.TaskQueue{Name: held, Kind: e.TASK_QUEUE_KIND_NORMAL}
		require.Eventually(t, func() bool {
			legacy, err := queues.DescribeTaskQueue(ctx, &matching.DescribeTaskQueueRequest{NamespaceId: nsID, DescRequest: &workflowservice.DescribeTaskQueueRequest{TaskQueue: q, TaskQueueType: kind}})
			if err != nil || legacy.GetDescResponse().GetVersioningInfo().GetCurrentVersion() != current {
				return false
			}
			r, err := queues.DescribeTaskQueue(ctx, &matching.DescribeTaskQueueRequest{NamespaceId: nsID, DescRequest: &workflowservice.DescribeTaskQueueRequest{
				TaskQueue: q, ApiMode: e.DESCRIBE_TASK_QUEUE_MODE_ENHANCED, TaskQueueType: kind, TaskQueueTypes: []e.TaskQueueType{kind},
				Versions: &tq.TaskQueueVersionSelection{BuildIds: []string{"provider:build"}}, ReportStats: true,
			}})
			s := r.GetDescResponse().GetVersionsInfo()["provider:build"].GetTypesInfo()[int32(kind)].GetStats()
			if err != nil || s == nil || s.ApproximateBacklogCount != backlog || s.TasksAddRate < 0 || (s.TasksAddRate > 0) != rate {
				return false
			}
			t.Logf("Matching current=%s queue=%s backlog=%d rate=%f", current, held, s.ApproximateBacklogCount, s.TasksAddRate)
			return true
		}, 60*time.Second, 500*time.Millisecond)
	}
	checkSignal := func(phase, current string, backlog int64, rate bool) {
		stats(current, backlog, rate)
		checkProviderRead(t, ctx, selected, target, nsID, phase, initial["worker"])
		stats(current, backlog, rate)
	}
	checkSignal("queues-idle", key, 0, false)
	// A query increments Matching's add rate without persisting a workflow task.
	call, cancel := context.WithTimeout(ctx, 3*time.Second)
	_, err = queues.QueryWorkflow(call, &matching.QueryWorkflowRequest{
		NamespaceId: nsID, TaskQueue: &tq.TaskQueue{Name: held, Kind: e.TASK_QUEUE_KIND_NORMAL},
		QueryRequest: &workflowservice.QueryWorkflowRequest{
			Namespace: target, Execution: &common.WorkflowExecution{WorkflowId: uuid.NewString(), RunId: uuid.NewString()},
			Query: &query.WorkflowQuery{QueryType: "rate-probe"},
		},
		VersionDirective: &internal.TaskVersionDirective{Behavior: e.VERSIONING_BEHAVIOR_PINNED, DeploymentVersion: &d.WorkerDeploymentVersion{DeploymentName: name, BuildId: build}},
	})
	cancel()
	require.Error(t, err, "no current poller should answer")
	checkSignal("queues-rate-only", key, 0, true)
	pending, err := selected.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "held-current", TaskQueue: held}, providerTask)
	must(err)
	checkSignal("queues-backlog", key, 1, true)
	checkSignal("queues-backlog-only", key, 1, false)
	// Change only the other deployment's routing record in disposable Matching.
	// Its newer current wins until cleared. Preserve the original revision.
	changeOwner := func(revision int64, version *deploymentpb.WorkerDeploymentVersion) {
		request := &matching.SyncDeploymentUserDataRequest{
			NamespaceId: nsID, TaskQueue: held, DeploymentName: "other", TaskQueueTypes: []e.TaskQueueType{e.TASK_QUEUE_TYPE_WORKFLOW},
			UpdateRoutingConfig: &deploymentpb.RoutingConfig{RevisionNumber: revision, CurrentDeploymentVersion: version, CurrentVersionChangedTime: timestamppb.Now()},
		}
		if version != nil {
			request.UpsertVersionsData = map[string]*d.WorkerDeploymentVersionData{"new": {RevisionNumber: revision, Status: e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT}}
		}
		r, err := queues.SyncDeploymentUserData(ctx, request)
		must(err)
		require.True(t, r.RoutingConfigChanged)
	}
	changeOwner(2, &deploymentpb.WorkerDeploymentVersion{DeploymentName: "other", BuildId: "new"})
	checkSignal("queues-reassigned", "other.new", 1, false)
	changeOwner(3, nil)
	checkSignal("queues-restored", key, 1, false)
	defer addCandidate(held).Stop()
	checkSignal("queues-present", key, 1, false)
	currentPollers[held] = poll(held, build)
	var resumed string
	must(pending.Get(ctx, &resumed))
	require.Equal(t, held, resumed)
	for _, q := range families {
		check(q, e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, 1)
		run, err := selected.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "dispatch-" + q, TaskQueue: q}, providerTask)
		must(err)
		var result string
		must(run.Get(ctx, &result))
		require.Equal(t, q, result)
	}
	if os.Getenv("DEPLOYMENT_DELETE") == "1" {
		protect("current or ramping")
		if interrupt && owner == cluster.Rust {
			for _, kind := range []e.TaskQueueType{e.TASK_QUEUE_TYPE_WORKFLOW, e.TASK_QUEUE_TYPE_ACTIVITY} {
				r, err := control.WorkflowService().DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{Namespace: other, TaskQueue: &tq.TaskQueue{Name: queue}, TaskQueueType: kind})
				must(err)
				require.Empty(t, r.Pollers)
			}
		}
		deleteSpares(t, ctx, selected, queues, target, nsID, name, parent, remove, state, swap)
		if interrupt {
			protect("current or ramping")
			run, err := selected.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "dispatch-after-swap", TaskQueue: families[0]}, providerTask)
			must(err)
			var result string
			must(run.Get(ctx, &result))
			require.Equal(t, families[0], result)
		}
		for _, q := range families {
			check(q, e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, 1)
		}
	}
	after := state()
	require.Equal(t, key, after.RoutingConfig.CurrentVersion)
	require.Equal(t, int64(1), after.RoutingConfig.RevisionNumber)
	limitSeen := false
	for _, id := range ids {
		it := selected.GetWorkflowHistory(ctx, id, first[id], false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		seen := false
		for it.HasNext() {
			event, err := it.Next()
			must(err)
			if a := event.GetMarkerRecordedEventAttributes(); id == parent && a.GetMarkerName() == "MutableSideEffect" {
				var marker string
				var nested common.Payloads
				must(sdk.PreferProtoDataConverter.FromPayloads(a.Details["data"], &marker, &nested))
				if marker == "getMaxVersions" {
					var recorded int
					must(sdk.PreferProtoDataConverter.FromPayloads(&nested, &recorded))
					require.Equal(t, limit, recorded)
					limitSeen = true
				}
			}
			if a := event.GetWorkflowTaskCompletedEventAttributes(); a != nil {
				require.NotEmpty(t, a.Identity)
				if owner == cluster.Rust {
					require.Equal(t, fmt.Sprintf("temporal-system@rust-worker-%d@%s", initial["worker"], target), a.Identity)
				}
				seen = true
			}
			require.Nil(t, event.GetWorkflowTaskFailedEventAttributes())
		}
		require.True(t, seen)
	}
	require.True(t, limitSeen)
	t.Logf("recorded getMaxVersions=%d", limit)
	if services["worker"] == cluster.Rust {
		for _, kind := range []e.TaskQueueType{e.TASK_QUEUE_TYPE_WORKFLOW, e.TASK_QUEUE_TYPE_ACTIVITY} {
			r, err := control.WorkflowService().DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{Namespace: other, TaskQueue: &tq.TaskQueue{Name: queue}, TaskQueueType: kind})
			must(err)
			if interrupt {
				for _, poller := range r.Pollers {
					require.NotContains(t, poller.Identity, "rust-worker-")
				}
			} else {
				require.Empty(t, r.Pollers)
			}
		}
	}
	if interrupt {
		require.Equal(t, swap.replacement, servers.PIDs()["worker"])
	} else {
		require.Equal(t, initial, servers.PIDs())
	}
	t.Logf("verified provider families=%d current=%s revision=%d", len(families), after.RoutingConfig.CurrentVersion, after.RoutingConfig.RevisionNumber)

	if os.Getenv("DEPLOYMENT_CONTROLLER_RESTART") != "1" {
		return
	}
	token := after.ConflictToken
	for i, percent := range []float32{25, 50, 0} {
		ramp := "__unversioned__"
		if percent == 0 {
			ramp = ""
		}
		u, err := selected.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: parent, UpdateName: wd.SetRampingVersion, Args: []any{&d.SetRampingVersionArgs{
			Identity: "operator", Version: ramp, Percentage: percent, ConflictToken: token,
		}}, WaitForStage: client.WorkflowUpdateStageCompleted})
		must(err)
		var response d.SetRampingVersionResponse
		must(u.Get(ctx, &response))
		require.Equal(t, []float32{0, 25, 50}[i], response.PreviousPercentage)
		require.NotEmpty(t, response.ConflictToken)
		require.NotEqual(t, token, response.ConflictToken)
		token = response.ConflictToken
		rev := int64(i + 2)
		for _, q := range families {
			check(q, e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, rev)
		}
		require.Eventually(t, func() bool {
			s := state()
			r := s.RoutingConfig
			if r.RevisionNumber != rev || r.CurrentVersion != key || r.RampingVersion != ramp || r.RampingVersionPercentage != percent || !bytes.Equal(s.ConflictToken, token) || len(s.PropagatingRevisions) != 0 {
				return false
			}
			for _, q := range families {
				data, err := queues.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: nsID, TaskQueue: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
				stored := data.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[name]
				if err != nil || !proto.Equal(r, stored.GetRoutingConfig()) {
					return false
				}
			}
			return true
		}, 45*time.Second, 250*time.Millisecond)
		t.Logf("verified routing revision=%d percentage=%.0f families=2", rev, percent)
	}
	// Restore an existing controller on its own SDK queue. The server Worker owns
	// only the deployment side of this interaction.
	const cq = "eval-controller"
	cw := worker.New(selected, cq, worker.Options{})
	cw.RegisterWorkflowWithOptions(providerController, workflow.RegisterOptions{Name: wci.WorkerControllerInstanceWorkflowType})
	must(cw.Start())
	defer cw.Stop()
	controllerID := wciclient.GenerateWorkerControllerInstanceWorkflowID(&deploymentpb.WorkerDeploymentVersion{DeploymentName: name, BuildId: build})
	checked := time.Now().UTC().Truncate(time.Millisecond)
	types := []e.TaskQueueType{e.TASK_QUEUE_TYPE_WORKFLOW}
	spec := &wci.WorkerControllerInstanceSpec{ScalingGroupSpecs: map[string]wci.ScalingGroupSpec{"primary": {TaskTypes: types, Compute: wci.ComputeProviderSpec{ProviderType: wci.ComputeProviderTypeTestInvoke}}}}
	cr, err := selected.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: controllerID, TaskQueue: cq}, wci.WorkerControllerInstanceWorkflowType, &wci.WorkerControllerInstanceWorkflowArgs{
		NamespaceName: target, NamespaceId: nsID, DeploymentName: name, BuildId: build, State: &wci.WorkerControllerInstanceLocalState{Spec: spec, ValidationStatus: wci.NewValidationStatusFailed(checked, "provider unavailable")}})
	must(err)
	live, err := selected.QueryWorkflow(ctx, controllerID, cr.GetRunID(), wci.QueryDescribeWorkerControllerInstance)
	must(err)
	var desc wci.QueryDescribeWorkerControllerInstanceResponse
	must(live.Get(&desc))
	require.Equal(t, "provider unavailable", desc.ValidationStatus.ErrMessage)
	read := func() *d.VersionLocalState {
		r, err := selected.QueryWorkflow(ctx, version, "", wd.QueryDescribeVersion)
		must(err)
		var resp d.QueryDescribeVersionResponse
		must(r.Get(&resp))
		return resp.VersionState
	}
	configured := read()
	require.Nil(t, configured.ComputeStatus)
	configured.ComputeConfig = &computepb.ComputeConfigSummary{ScalingGroups: map[string]*computepb.ComputeConfigScalingGroupSummary{"primary": {TaskQueueTypes: types, ProviderType: string(wci.ComputeProviderTypeTestInvoke)}}}
	must(selected.SignalWorkflow(ctx, version, "", wd.ForceCANSignalName, &d.ForceCANVersionSignalArgs{OverrideState: configured}))
	verify := func(at time.Time, reason string) {
		t.Helper()
		for deadline := time.Now().Add(60 * time.Second); ; {
			v := read()
			summary := state().Versions[key]
			pv := v.GetComputeStatus().GetProviderValidation()
			if pv != nil && pv.GetLastCheckTime().AsTime().Equal(at) && pv.ErrorMessage == reason && proto.Equal(v.ComputeStatus, summary.GetComputeStatus()) && proto.Equal(configured.ComputeConfig, summary.GetComputeConfig()) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("version %v summary %v", v, summary)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	verify(checked, "provider unavailable")
	current := func(id string) string {
		r, err := selected.DescribeWorkflowExecution(ctx, id, "")
		must(err)
		require.Equal(t, first[id], r.WorkflowExecutionInfo.FirstRunId)
		return r.WorkflowExecutionInfo.Execution.RunId
	}
	runID := current(version)
	must(servers.StopService("worker"))
	recovered := checked.Add(time.Second)
	must(selected.SignalWorkflow(ctx, version, runID, "sync-validation-status", wci.NewValidationStatusSuccess(recovered)))
	must(servers.StartService(ctx, "worker"))
	pids := servers.PIDs()
	require.NotEqual(t, initial["worker"], pids["worker"])
	_, err = verifiedExecutable(pids["worker"], owner)
	must(err)
	for _, peer := range []string{"history", "frontend", "matching"} {
		require.Equal(t, initial[peer], pids[peer])
	}
	verify(recovered, "")
	failed := recovered.Add(time.Second)
	must(selected.SignalWorkflow(ctx, version, runID, "sync-validation-status", wci.NewValidationStatusFailed(failed, "provider rejected")))
	verify(failed, "provider rejected")
	require.Equal(t, runID, current(version))
	current(parent)
	it := selected.GetWorkflowHistory(ctx, version, runID, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var queries, signals, completed int
	var scheduled int64
	for it.HasNext() {
		ev, err := it.Next()
		must(err)
		require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
		require.Nil(t, ev.GetActivityTaskFailedEventAttributes())
		if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil && a.ActivityType.Name == "DescribeWorkerControllerInstanceStatus" {
			scheduled = ev.EventId
			queries++
		}
		if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil && a.ScheduledEventId == scheduled {
			completed++
		}
		if a := ev.GetWorkflowExecutionSignaledEventAttributes(); a != nil && a.SignalName == "sync-validation-status" {
			signals++
		}
		if a := ev.GetWorkflowTaskCompletedEventAttributes(); a != nil && signals > 0 && owner == cluster.Rust {
			require.Equal(t, fmt.Sprintf("temporal-system@rust-worker-%d@%s", pids["worker"], target), a.Identity)
		}
	}
	require.Equal(t, 1, queries)
	require.Equal(t, 1, completed)
	require.Equal(t, 2, signals)
	for _, q := range families {
		check(q, e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, 4)
	}
	t.Logf("verified controller queries=%d completed=%d signals=%d failed-recovered-failed", queries, completed, signals)
}

func providerController(ctx workflow.Context, args *wci.WorkerControllerInstanceWorkflowArgs) error {
	return controller.Workflow(ctx, func() controller.WorkerControllerInstanceWorkflowVersion {
		return controller.CheckWorkerControllerEnabledVersion
	}, func() bool { return false }, func() int { return 100 }, func() time.Duration { return time.Hour }, args, &controller.Activities{})
}

// Drive the rollback activity alone. Compute creation remains disabled in the
// scoped server. The driver has no activity poller on the system queue.
func controllerCleanupDriver(ctx workflow.Context, name string) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue: "temporal-sys-per-ns-tq", ScheduleToCloseTimeout: 45 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	for i := 0; i < 2; i++ {
		err := workflow.ExecuteActivity(ctx, "DeleteWorkerControllerInstanceFromDeployment", &d.DeleteWorkerControllerInstanceInput{
			Version: &deploymentpb.WorkerDeploymentVersion{DeploymentName: name, BuildId: "rollback"}, Identity: "cleanup-operator",
		}).Get(ctx, nil)
		if err != nil {
			return err
		}
	}
	return nil
}

func checkControllerCleanup(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, ns, nsID, owner string, provider *launchProvider) {
	t.Helper()
	require.True(t, strings.HasPrefix(ns, "evals-deployment-"))
	const queue = "temporal-sys-per-ns-eval-cleanup"
	driver := worker.New(c, queue, worker.Options{LocalActivityWorkerOnly: true})
	driver.RegisterWorkflowWithOptions(controllerCleanupDriver, workflow.RegisterOptions{Name: wd.WorkerDeploymentWorkflowType})
	require.NoError(t, driver.Start())
	defer driver.Stop()
	const cq = "eval-cleanup-controller"
	live := os.Getenv("CONTROLLER_LIFECYCLE") == "1"
	validate := os.Getenv("CONTROLLER_VALIDATION") == "1"
	var cw worker.Worker
	startController := func(phase string) {
		cw = worker.New(c, cq, worker.Options{Identity: "go-cleanup-" + phase})
		handler := spareController
		if live {
			handler = cleanupLifecycle
		}
		cw.RegisterWorkflowWithOptions(handler, workflow.RegisterOptions{Name: wci.WorkerControllerInstanceWorkflowType})
		if validate {
			registerValidation(cw, ns, phase == "after")
		}
		require.NoError(t, cw.Start())
	}
	if !live || owner == cluster.Go {
		startController("before")
		defer func() {
			if cw != nil {
				cw.Stop()
			}
		}()
	}
	if live {
		require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "namespace-id"), []byte(nsID), 0600))
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	start := func(name, id string) string {
		t.Helper()
		input, err := sdk.PreferProtoDataConverter.ToPayloads(name)
		require.NoError(t, err)
		req := &workflowservice.StartWorkflowExecutionRequest{
			Namespace: ns, WorkflowId: id, WorkflowType: &common.WorkflowType{Name: wd.WorkerDeploymentWorkflowType},
			TaskQueue: &tq.TaskQueue{Name: queue, Kind: e.TASK_QUEUE_KIND_NORMAL}, Input: input,
			RequestId: uuid.NewString(), Identity: "fixture", WorkflowTaskTimeout: durationpb.New(10 * time.Second),
			WorkflowExecutionTimeout: durationpb.New(2 * time.Minute), WorkflowRunTimeout: durationpb.New(2 * time.Minute),
		}
		r, err := history.NewHistoryServiceClient(conn).StartWorkflowExecution(ctx, &history.StartWorkflowExecutionRequest{NamespaceId: nsID, StartRequest: req})
		require.NoError(t, err)
		return r.RunId
	}
	initial := servers.PIDs()
	for _, name := range []string{"before", "after"} {
		id := wd.GenerateDeploymentWorkflowID(name)
		v := &deploymentpb.WorkerDeploymentVersion{DeploymentName: name, BuildId: "rollback"}
		controllerID := wciclient.GenerateWorkerControllerInstanceWorkflowID(v)
		spec := &wci.WorkerControllerInstanceSpec{ScalingGroupSpecs: map[string]wci.ScalingGroupSpec{"primary": {TaskTypes: []e.TaskQueueType{e.TASK_QUEUE_TYPE_WORKFLOW}, Compute: wci.ComputeProviderSpec{ProviderType: wci.ComputeProviderTypeTestInvoke}}}}
		state := &wci.WorkerControllerInstanceLocalState{Spec: spec, ValidationStatus: wci.NewValidationStatusSuccess(time.Now().UTC())}
		if live {
			state = nil
		}
		cr, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: controllerID, TaskQueue: cq}, wci.WorkerControllerInstanceWorkflowType, &wci.WorkerControllerInstanceWorkflowArgs{
			NamespaceName: ns, NamespaceId: nsID, DeploymentName: name, BuildId: v.BuildId,
			State: state,
		})
		require.NoError(t, err)
		answer, err := c.QueryWorkflow(ctx, controllerID, cr.GetRunID(), wci.QueryDescribeWorkerControllerInstance)
		require.NoError(t, err)
		if live {
			var desc wci.QueryDescribeWorkerControllerInstanceResponse
			require.NoError(t, answer.Get(&desc))
			require.Equal(t, name, desc.DeploymentName)
			require.Equal(t, v.BuildId, desc.DeploymentBuildID)
			require.NotEmpty(t, desc.ConflictToken)
			require.NotNil(t, desc.CreateTime)
			require.Nil(t, desc.Spec)
		}
		if name == "before" && owner == cluster.Rust {
			wrong := wd.GenerateDeploymentWorkflowID("wrong")
			badRun := start(name, wrong)
			require.ErrorContains(t, c.GetWorkflow(ctx, wrong, badRun).Get(ctx, nil), "unexpected controller cleanup parent")
			_, err = c.QueryWorkflow(ctx, controllerID, cr.GetRunID(), wci.QueryDescribeWorkerControllerInstance)
			require.NoError(t, err)
		}
		if name == "after" {
			if live && cw != nil {
				cw.Stop()
				cw = nil
			}
			require.NoError(t, servers.StopService("worker"))
			if validate {
				config := fmt.Sprintf("workercontroller.enabled:\n  - value: true\n    constraints:\n      namespace: %s\nworkercontroller.compute_providers.enabled:\n  - value: [test-invoke, aws-ecs, aws-lambda]\n    constraints:\n      namespace: %s\n", ns, ns)
				require.NoError(t, os.WriteFile(os.Getenv("DYNAMIC_CONFIG"), []byte(config), 0600))
			}
		}
		run := start(name, id)
		if name == "after" {
			require.Eventually(t, func() bool {
				desc, err := c.DescribeWorkflowExecution(ctx, id, run)
				return err == nil && len(desc.PendingActivities) == 1 && desc.PendingActivities[0].State == e.PENDING_ACTIVITY_STATE_SCHEDULED
			}, 15*time.Second, 250*time.Millisecond)
			if live && owner == cluster.Go {
				startController("after")
			}
			require.NoError(t, servers.StartService(ctx, "worker"))
			require.NotEqual(t, initial["worker"], servers.PIDs()["worker"])
			for _, service := range []string{"history", "matching", "frontend"} {
				require.Equal(t, initial[service], servers.PIDs()[service])
			}
		}
		pid := servers.PIDs()["worker"]
		_, err = verifiedExecutable(pid, owner)
		require.NoError(t, err)
		require.NoError(t, c.GetWorkflow(ctx, id, run).Get(ctx, nil))
		require.NoError(t, cr.Get(ctx, nil))
		if live {
			verifyCleanupController(t, ctx, c, cr, name, ns, owner, initial["worker"], pid)
		}
		if validate {
			checkValidation(t, ctx, c, name == "after", owner, ns, pid)
		}
		var starts, completions, deletes int
		for workflowID, runID := range map[string]string{id: run, controllerID: cr.GetRunID()} {
			it := c.GetWorkflowHistory(ctx, workflowID, runID, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for it.HasNext() {
				ev, err := it.Next()
				require.NoError(t, err)
				require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
				require.Nil(t, ev.GetActivityTaskFailedEventAttributes())
				require.Nil(t, ev.GetActivityTaskTimedOutEventAttributes())
				if workflowID == controllerID {
					if ev.GetWorkflowExecutionUpdateAcceptedEventAttributes().GetAcceptedRequest().GetInput().GetName() == "delete-worker-controller-instance" {
						deletes++
					}
					continue
				}
				if a := ev.GetActivityTaskStartedEventAttributes(); a != nil {
					require.Equal(t, int32(1), a.Attempt)
					require.Contains(t, a.Identity, "temporal-system@")
					if owner == cluster.Rust {
						require.Equal(t, fmt.Sprintf("temporal-system@rust-worker-%d@%s", pid, ns), a.Identity)
					}
					starts++
				}
				if ev.GetActivityTaskCompletedEventAttributes() != nil {
					completions++
				}
			}
		}
		require.Equal(t, 2, starts)
		require.Equal(t, 2, completions)
		require.Equal(t, 1, deletes)
		t.Logf("controller rollback phase=%s pid=%d controller=%s deletes=%d completions=%d", name, pid, cr.GetRunID(), deletes, completions)
	}
	if validate && owner == cluster.Rust {
		checkLiveLaunch(t, ctx, c, servers, ns, provider)
		checkResize(t, ctx, c, servers, ns, provider)
	}
	t.Logf("verified controller cleanup worker=%s phases=2 repeats=2", owner)
}

func cleanupLifecycle(ctx workflow.Context, args *wci.WorkerControllerInstanceWorkflowArgs) error {
	return controller.Workflow(ctx, func() controller.WorkerControllerInstanceWorkflowVersion {
		return controller.CheckWorkerControllerEnabledVersion
	}, func() bool { return false }, func() int { return 100 }, func() time.Duration { return 6 * time.Hour }, args, &controller.Activities{})
}

func verifyCleanupController(t *testing.T, ctx context.Context, c client.Client, cr client.WorkflowRun, phase, ns, owner string, initial, pid int) {
	t.Helper()
	it := c.GetWorkflowHistory(ctx, cr.GetID(), cr.GetRunID(), false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	hist := &h.History{}
	var tasks []string
	var timers, canceled []int64
	var completed int
	for it.HasNext() {
		ev, err := it.Next()
		require.NoError(t, err)
		hist.Events = append(hist.Events, ev)
		require.Nil(t, ev.GetActivityTaskScheduledEventAttributes())
		require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
		require.Nil(t, ev.GetTimerFiredEventAttributes())
		if a := ev.GetWorkflowTaskCompletedEventAttributes(); a != nil {
			tasks = append(tasks, a.Identity)
		}
		if a := ev.GetTimerStartedEventAttributes(); a != nil {
			timers = append(timers, ev.EventId)
		}
		if a := ev.GetTimerCanceledEventAttributes(); a != nil {
			canceled = append(canceled, a.StartedEventId)
		}
		if a := ev.GetWorkflowExecutionUpdateCompletedEventAttributes(); a != nil {
			require.NotNil(t, a.Outcome.GetSuccess())
			completed++
		}
	}
	require.Equal(t, 1, completed)
	require.Len(t, timers, 2)
	require.ElementsMatch(t, timers, canceled)
	require.GreaterOrEqual(t, len(tasks), 2)
	first, last := "go-cleanup-before", "go-cleanup-"+phase
	if owner == cluster.Rust {
		first = fmt.Sprintf("temporal-system@rust-worker-%d@%s-controller", initial, ns)
		last = fmt.Sprintf("temporal-system@rust-worker-%d@%s-controller", pid, ns)
	}
	require.Equal(t, first, tasks[0])
	require.Equal(t, last, tasks[len(tasks)-1])
	require.NotNil(t, hist.Events[len(hist.Events)-1].GetWorkflowExecutionCompletedEventAttributes())
	data, err := proto.Marshal(hist)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), phase+".pb"), data, 0600))
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(cleanupLifecycle, workflow.RegisterOptions{Name: wci.WorkerControllerInstanceWorkflowType})
	require.NoError(t, replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
	t.Logf("controller lifecycle phase=%s tasks=%v canceled=%v", phase, tasks, canceled)
}
