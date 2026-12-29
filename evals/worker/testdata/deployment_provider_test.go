package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	e "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	d "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/sdk"
	wd "go.temporal.io/server/service/worker/workerdeployment"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
)

func providerTask(ctx workflow.Context) (string, error) {
	return workflow.GetInfo(ctx).TaskQueueName, nil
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
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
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
	env, err := serverEnvironment()
	must(err)
	interrupt := os.Getenv("DEPLOYMENT_INTERRUPT") == "1"
	if interrupt {
		require.True(t, public)
	}
	if owner == cluster.Rust || interrupt {
		env = append(env, "TEMPORAL_WORKER_BATCH_NAMESPACE="+target, "TEMPORAL_WORKER_DEPLOYMENT_REGISTRATION_EVAL="+target)
		if os.Getenv("DEPLOYMENT_DELETE") == "1" {
			env = append(env, "TEMPORAL_WORKER_DEPLOYMENT_DELETE_EVAL="+target)
		}
	}
	services := map[string]string{"frontend": frontend, "matching": cluster.Go, "history": cluster.Go, "worker": owner}
	servers, err := cluster.Start(ctx, cluster.Config{Impl: services, Env: env, LogDir: os.Getenv("RESULTS"),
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
	for _, q := range families {
		w := worker.New(selected, q, worker.Options{Identity: "poll-" + q, LocalActivityWorkerOnly: true, DeploymentOptions: worker.DeploymentOptions{UseVersioning: true, Version: worker.WorkerDeploymentVersion{DeploymentName: name, BuildID: build}, DefaultVersioningBehavior: workflow.VersioningBehaviorPinned}})
		w.RegisterWorkflow(providerTask)
		must(w.Start())
		defer w.Stop()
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
	for _, id := range ids {
		it := selected.GetWorkflowHistory(ctx, id, first[id], false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		seen := false
		for it.HasNext() {
			event, err := it.Next()
			must(err)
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
}
