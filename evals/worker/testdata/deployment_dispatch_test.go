package main

import (
	"context"
	"fmt"
	common "go.temporal.io/api/common/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	query "go.temporal.io/api/query/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	deploy "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	internal "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/common/sdk"
	wd "go.temporal.io/server/service/worker/workerdeployment"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestDeploymentDispatch(t *testing.T) {
	if os.Getenv("EVALS_SCENARIO") != "deployment_dispatch" {
		t.Skip("isolated Worker lifecycle comparison")
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != "temporal_deployment_dispatch" {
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
	if owner != cluster.Rust {
		t.Fatal("invalid worker")
	}
	target := "evals-deployment-" + uuid.NewString()
	env, err := serverEnvironment()
	must(err)
	env = append(env, "TEMPORAL_WORKER_BATCH_NAMESPACE="+target)
	services := map[string]string{"frontend": cluster.Go, "matching": cluster.Go, "history": cluster.Go, "worker": owner}
	servers, err := cluster.Start(ctx, cluster.Config{Impl: services, Env: env, LogDir: os.Getenv("RESULTS"),
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}})
	must(err)
	defer servers.Kill()
	initial := servers.PIDs()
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
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(err)
	defer conn.Close()
	service := history.NewHistoryServiceClient(conn)
	matchConn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(err)
	defer matchConn.Close()
	queues := matching.NewMatchingServiceClient(matchConn)
	ns, err := selected.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: target})
	must(err)
	nsID := ns.NamespaceInfo.Id
	start := func(c client.Client, ns, kind, id string, probe ...proto.Message) client.WorkflowRun {
		desc, err := c.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns})
		must(err)
		var input any = &deploy.WorkerDeploymentWorkflowArgs{NamespaceName: ns, NamespaceId: desc.NamespaceInfo.Id, DeploymentName: "probe"}
		if len(probe) == 1 {
			input = probe[0]
		}
		if kind == wd.WorkerDeploymentVersionWorkflowType {
			input = &deploy.WorkerDeploymentVersionWorkflowArgs{NamespaceName: ns, NamespaceId: desc.NamespaceInfo.Id, VersionState: &deploy.VersionLocalState{Version: &deploy.WorkerDeploymentVersion{DeploymentName: "probe", BuildId: "build"}}}
		}
		// Public callers cannot start directly on a per-namespace queue. Use the same History path as the system client.
		_, err = c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue, WorkflowExecutionTimeout: 4 * time.Minute}, kind, input)
		require.ErrorContains(t, err, "cannot use internal per-namespace task queue")
		payloads, err := sdk.PreferProtoDataConverter.ToPayloads(input)
		must(err)
		request := &workflowservice.StartWorkflowExecutionRequest{Namespace: ns, WorkflowId: id, WorkflowType: &common.WorkflowType{Name: kind}, TaskQueue: &tq.TaskQueue{Name: queue, Kind: enums.TASK_QUEUE_KIND_NORMAL}, Input: payloads, RequestId: uuid.NewString(), Identity: "fixture", WorkflowTaskTimeout: durationpb.New(10 * time.Second), WorkflowExecutionTimeout: durationpb.New(4 * time.Minute), WorkflowRunTimeout: durationpb.New(4 * time.Minute)}
		started, err := service.StartWorkflowExecution(ctx, &history.StartWorkflowExecutionRequest{NamespaceId: desc.NamespaceInfo.Id, StartRequest: request})
		must(err)
		return c.GetWorkflow(ctx, id, started.RunId)
	}
	var controls []client.WorkflowRun
	build := "read." + uuid.NewString()
	family := "queue-" + uuid.NewString()
	normalize := func(message proto.Message) {
		if description, ok := message.(*deploy.DescribeVersionFromWorkerDeploymentActivityResult); ok {
			queues := description.TaskQueueInfos
			sort.Slice(queues, func(left, right int) bool {
				if queues[left].Name == queues[right].Name {
					return queues[left].Type < queues[right].Type
				}
				return queues[left].Name < queues[right].Name
			})
		}
	}
	for phase := range 2 {
		if phase == 1 {
			must(servers.StopService("worker"))
			must(servers.StartService(ctx, "worker"))
		}
		pids := servers.PIDs()
		for service, impl := range services {
			pid := pids[service]
			path, err := verifiedExecutable(pid, impl)
			must(err)
			args, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
			must(err)
			if !strings.Contains(string(args), "start\x00--service\x00"+service+"\x00") || (pid != initial[service]) != (phase == 1 && service == "worker") {
				t.Fatalf("unexpected %s process %d", service, pid)
			}
			t.Logf("%s pid=%d exe=%s", service, pid, path)
		}
		identity := fmt.Sprintf("temporal-system@rust-worker-%d@%s", pids["worker"], target)
		for _, kind := range []string{wd.WorkerDeploymentWorkflowType, wd.WorkerDeploymentVersionWorkflowType} {
			id := "mock-" + uuid.NewString()
			pending := start(control, other, kind, id)
			controls = append(controls, pending)
			run := start(selected, target, kind, id)
			first := run.GetRunID()
			activity := "StartWorkerDeploymentWorkflow"
			if kind == wd.WorkerDeploymentWorkflowType {
				activity = "StartWorkerDeploymentVersionWorkflow"
				handle, err := selected.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: id, RunID: first, UpdateName: wd.CreateWorkerDeploymentVersion, Args: []any{&deploy.CreateWorkerDeploymentVersionArgs{Version: "probe.build", RequestId: "request-1", Identity: "fixture"}}, WaitForStage: client.WorkflowUpdateStageCompleted})
				must(err)
				var result deploy.CreateWorkerDeploymentVersionResponse
				must(handle.Get(ctx, &result))
			} else {
				must(selected.SignalWorkflow(ctx, id, first, wd.ForceCANSignalName, &deploy.ForceCANVersionSignalArgs{}))
			}
			hist := selected.GetWorkflowHistory(ctx, id, first, true, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var events []string
			var next string
			for hist.HasNext() {
				e, err := hist.Next()
				must(err)
				if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
					require.Equal(t, identity, a.Identity)
				}
				if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
					require.Equal(t, queue, a.TaskQueue.Name)
					events = append(events, a.ActivityType.Name)
				}
				if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
					require.Equal(t, identity, a.Identity)
					require.Equal(t, int32(1), a.Attempt)
					events = append(events, "started")
				}
				if e.GetActivityTaskCompletedEventAttributes() != nil {
					events = append(events, "done")
				}
				require.Nil(t, e.GetActivityTaskFailedEventAttributes())
				require.Nil(t, e.GetWorkflowTaskFailedEventAttributes())
				require.Nil(t, e.GetWorkflowTaskTimedOutEventAttributes())
				if a := e.GetWorkflowExecutionContinuedAsNewEventAttributes(); a != nil {
					next = a.NewExecutionRunId
					if kind == wd.WorkerDeploymentWorkflowType {
						var args deploy.WorkerDeploymentWorkflowArgs
						must(sdk.PreferProtoDataConverter.FromPayloads(a.Input, &args))
						require.Equal(t, "request-1", args.State.Versions["probe.build"].CreateRequestId)
					} else {
						var args deploy.WorkerDeploymentVersionWorkflowArgs
						must(sdk.PreferProtoDataConverter.FromPayloads(a.Input, &args))
						require.True(t, args.VersionState.StartedDeploymentWorkflow)
					}
					break
				}
			}
			require.Equal(t, []string{activity, "started", "done"}, events)
			require.NotEmpty(t, next)
			// Wait for the new run to process its start. It must not dispatch a second activity.
			resumed := selected.GetWorkflowHistory(ctx, id, next, true, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			ready := false
			for resumed.HasNext() {
				e, err := resumed.Next()
				must(err)
				require.Nil(t, e.GetWorkflowTaskFailedEventAttributes())
				if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
					require.Equal(t, identity, a.Identity)
					ready = true
					break
				}
			}
			require.True(t, ready)
			check := selected.GetWorkflowHistory(ctx, id, next, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for check.HasNext() {
				e, err := check.Next()
				must(err)
				require.Nil(t, e.GetActivityTaskScheduledEventAttributes())
			}
			t.Logf("verified deployment phase=%d kind=%s owner=%s first=%s next=%s control=%s activity=%s", phase, kind, identity, first, next, pending.GetRunID(), activity)
		}
		if os.Getenv("DEPLOYMENT_READ_PROBE") == "1" {
			if phase == 0 {
				start(selected, target, "probe-controller", "temporal-sys-worker-controller-instance:probe:configured")
				start(selected, target, "probe-controller-error", "temporal-sys-worker-controller-instance:probe:broken")
				for _, key := range []string{"build", build, "missing", "empty", "present", "rate", "broken"} {
					families := map[string]*deploy.VersionLocalState_TaskQueueFamilyData{
						"probe-queue": {TaskQueues: map[int32]*deploy.TaskQueueVersionData{1: {}, 2: {}}},
					}
					if key == build {
						families[family] = &deploy.VersionLocalState_TaskQueueFamilyData{TaskQueues: map[int32]*deploy.TaskQueueVersionData{2: {}}}
						families["empty"] = &deploy.VersionLocalState_TaskQueueFamilyData{}
					}
					if key == "missing" {
						delete(families["probe-queue"].TaskQueues, int32(enums.TASK_QUEUE_TYPE_WORKFLOW))
					}
					if key == "empty" {
						delete(families["probe-queue"].TaskQueues, int32(enums.TASK_QUEUE_TYPE_ACTIVITY))
					}
					if key == "rate" {
						families["rate-queue"] = &deploy.VersionLocalState_TaskQueueFamilyData{TaskQueues: map[int32]*deploy.TaskQueueVersionData{1: {}}}
					}
					state := &deploy.QueryDescribeVersionResponse{VersionState: &deploy.VersionLocalState{
						Version: &deploy.WorkerDeploymentVersion{DeploymentName: "probe", BuildId: key}, TaskQueueFamilies: families,
					}}
					if key == build {
						// Controller identity comes from the returned version, not the query key.
						state.VersionState.Version.BuildId = "configured"
					}
					start(selected, target, "probe-version-state", wd.GenerateVersionWorkflowID("probe", key), state)
				}
				_, err := queues.SyncDeploymentUserData(ctx, &matching.SyncDeploymentUserDataRequest{
					NamespaceId: nsID, TaskQueue: "probe-queue", DeploymentName: "probe",
					TaskQueueTypes:      []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY},
					UpdateRoutingConfig: &deployment.RoutingConfig{RevisionNumber: 1, CurrentDeploymentVersion: &deployment.WorkerDeploymentVersion{DeploymentName: "probe", BuildId: "build"}, CurrentVersionChangedTime: timestamppb.Now()},
					UpsertVersionsData:  map[string]*deploy.WorkerDeploymentVersionData{"build": {RevisionNumber: 1, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT}},
				})
				must(err)
				_, err = queues.AddWorkflowTask(ctx, &matching.AddWorkflowTaskRequest{
					NamespaceId: nsID, TaskQueue: &tq.TaskQueue{Name: "probe-queue", Kind: enums.TASK_QUEUE_KIND_NORMAL}, ScheduledEventId: 2,
					Execution:        &common.WorkflowExecution{WorkflowId: uuid.NewString(), RunId: uuid.NewString()},
					VersionDirective: &internal.TaskVersionDirective{Behavior: enums.VERSIONING_BEHAVIOR_PINNED, DeploymentVersion: &deploy.WorkerDeploymentVersion{DeploymentName: "probe", BuildId: "build"}},
				})
				must(err)
			}
			checkBacklog(t, ctx, queues, nsID, phase)
			labels := []string{"describe", "discovery", "missing", "empty", "present", "rate", "broken", "broken-check"}
			if phase == 1 {
				labels = append(labels, "reassigned")
			}
			for _, label := range labels {
				activity := "IsVersionMissingTaskQueues"
				previous, next := "probe.build", "probe."+label
				switch label {
				case "broken-check":
					next = "probe.broken"
				case "rate":
					previous, next = "probe.rate", "probe.present"
					if phase == 0 {
						setProbeOwner(t, ctx, queues, nsID, "rate-queue", "probe", "rate")
						call, stop := context.WithTimeout(ctx, 3*time.Second)
						_, err := queues.QueryWorkflow(call, &matching.QueryWorkflowRequest{
							NamespaceId: nsID, TaskQueue: &tq.TaskQueue{Name: "rate-queue", Kind: enums.TASK_QUEUE_KIND_NORMAL},
							QueryRequest: &workflowservice.QueryWorkflowRequest{
								Namespace: target, Execution: &common.WorkflowExecution{WorkflowId: uuid.NewString(), RunId: uuid.NewString()},
								Query: &query.WorkflowQuery{QueryType: "rate-probe"},
							},
							VersionDirective: &internal.TaskVersionDirective{Behavior: enums.VERSIONING_BEHAVIOR_PINNED, DeploymentVersion: &deploy.WorkerDeploymentVersion{DeploymentName: "probe", BuildId: "rate"}},
						})
						stop()
						require.Error(t, err, "rate fixture must have no query worker")
					}
					checkProbeStats(t, ctx, queues, nsID, "rate-queue", "probe:rate", false, phase == 0)
				case "reassigned":
					next = "probe.missing"
					setProbeOwner(t, ctx, queues, nsID, "probe-queue", "other", "new")
					checkProbeStats(t, ctx, queues, nsID, "probe-queue", "probe:build", true, false)
				}
				var input proto.Message = &deploy.IsVersionMissingTaskQueuesArgs{PrevCurrentVersion: previous, NewCurrentVersion: next}
				var want proto.Message = &deploy.IsVersionMissingTaskQueuesResult{}
				if label == "describe" {
					activity = "DescribeVersionFromWorkerDeployment"
					input = &deploy.DescribeVersionFromWorkerDeploymentActivityArgs{Version: "probe.build"}
					want = &deploy.DescribeVersionFromWorkerDeploymentActivityResult{}
				}
				var expectedError error
				if label == "broken" || label == "broken-check" {
					_, err := selected.WorkflowService().DescribeWorkerDeploymentVersion(ctx, &workflowservice.DescribeWorkerDeploymentVersionRequest{Namespace: target, Version: next})
					require.ErrorContains(t, err, "controller probe failure")
					var queryFailed *serviceerror.QueryFailed
					require.ErrorAs(t, err, &queryFailed)
					if label == "broken" {
						activity = "DescribeVersionFromWorkerDeployment"
						input = &deploy.DescribeVersionFromWorkerDeploymentActivityArgs{Version: next}
						expectedError = queryFailed
					} else {
						expectedError = wd.DescribeFailureForEval(next, queryFailed)
						require.IsType(t, &serviceerror.FailedPrecondition{}, expectedError)
					}
				} else if label == "discovery" {
					activity = "DescribeVersionFromWorkerDeployment"
					version := "probe" + []string{".", ":"}[phase] + build
					input = &deploy.DescribeVersionFromWorkerDeploymentActivityArgs{Version: version}
					reply, err := selected.WorkflowService().DescribeWorkerDeploymentVersion(ctx, &workflowservice.DescribeWorkerDeploymentVersionRequest{Namespace: target, Version: version})
					must(err)
					queues := reply.GetWorkerDeploymentVersionInfo().GetTaskQueueInfos()
					groups := reply.GetWorkerDeploymentVersionInfo().GetComputeConfig().GetScalingGroups()
					require.Len(t, groups, 1)
					require.Equal(t, []string{"fixture"}, groups["primary"].GetRegionIds())
					require.Equal(t, []enums.TaskQueueType{1, 2}, groups["primary"].GetTaskQueueTypes())
					provider, scaler := groups["primary"].GetProvider(), groups["primary"].GetScaler()
					require.Equal(t, "fixture-provider", provider.GetType())
					require.Equal(t, "fixture-scaler", scaler.GetType())
					low, high := []byte{1, 2, 3}, []byte{255, 0, 128}
					require.True(t, proto.Equal(&common.Payload{Metadata: map[string][]byte{"tag": low}, Data: high}, provider.GetDetails()), "provider %v", provider)
					require.True(t, proto.Equal(&common.Payload{Metadata: map[string][]byte{"tag": high}, Data: low}, scaler.GetDetails()), "scaler %v", scaler)
					t.Logf("Go controller phase=%d provider=%v scaler=%v", phase, provider, scaler)
					require.Len(t, queues, 3)
					want = &deploy.DescribeVersionFromWorkerDeploymentActivityResult{TaskQueueInfos: queues}
					t.Logf("Go version discovery phase=%d version=%s queues=%v", phase, version, queues)
				} else if label == "describe" {
					data, err := os.ReadFile(os.Getenv("RESULTS") + "/" + label + ".pb")
					must(err)
					must(proto.Unmarshal(data, want))
				} else {
					describe := func(version string) *deployment.WorkerDeploymentVersionInfo {
						response, err := selected.WorkflowService().DescribeWorkerDeploymentVersion(ctx, &workflowservice.DescribeWorkerDeploymentVersionRequest{Namespace: target, Version: version})
						must(err)
						return response.GetWorkerDeploymentVersionInfo()
					}
					decision, err := wd.MissingQueuesForEval(ctx, queues, target, nsID, describe(previous), describe(next))
					must(err)
					require.Equal(t, label == "missing" || (label == "rate" && phase == 0), decision)
					want = &deploy.IsVersionMissingTaskQueuesResult{IsMissingTaskQueues: decision}
					t.Logf("Go missing queue phase=%d label=%s expected=%t", phase, label, decision)
				}
				normalize(want)
				id := "mock-read-" + uuid.NewString()
				kind := "probe-" + activity
				controls = append(controls, start(control, other, kind, id, input))
				run := start(selected, target, kind, id, input)
				hist := selected.GetWorkflowHistory(ctx, id, run.GetRunID(), true, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				var events []string
				for hist.HasNext() {
					event, err := hist.Next()
					must(err)
					if attr := event.GetWorkflowTaskCompletedEventAttributes(); attr != nil {
						require.Equal(t, identity, attr.Identity)
					}
					if attr := event.GetActivityTaskScheduledEventAttributes(); attr != nil {
						require.Equal(t, queue, attr.TaskQueue.Name)
						events = append(events, attr.ActivityType.Name)
					}
					if attr := event.GetActivityTaskStartedEventAttributes(); attr != nil {
						require.Equal(t, identity, attr.Identity)
						require.Equal(t, int32(1), attr.Attempt)
						events = append(events, "started")
					}
					if attr := event.GetActivityTaskCompletedEventAttributes(); attr != nil {
						got := want.ProtoReflect().New().Interface()
						must(sdk.PreferProtoDataConverter.FromPayloads(attr.Result, got))
						normalize(got)
						require.True(t, proto.Equal(want, got), "Go %v Rust %v", want, got)
						events = append(events, "done")
					}
					if attr := event.GetActivityTaskFailedEventAttributes(); attr != nil {
						require.Error(t, expectedError)
						expected := temporal.GetDefaultFailureConverter().ErrorToFailure(expectedError)
						actual := attr.GetFailure()
						require.Equal(t, expected.GetMessage(), actual.GetMessage())
						require.NotEmpty(t, expected.GetApplicationFailureInfo().GetType())
						require.Equal(t, expected.GetApplicationFailureInfo().GetType(), actual.GetApplicationFailureInfo().GetType())
						require.Equal(t, expected.GetApplicationFailureInfo().GetNonRetryable(), actual.GetApplicationFailureInfo().GetNonRetryable())
						events = append(events, "failed")
					}
					if event.GetWorkflowExecutionFailedEventAttributes() != nil {
						events = append(events, "failed workflow")
					}
					require.Nil(t, event.GetWorkflowTaskFailedEventAttributes())
					if event.GetWorkflowExecutionCompletedEventAttributes() != nil {
						events = append(events, "closed")
					}
				}
				if expectedError != nil {
					require.Equal(t, []string{activity, "started", "failed", "failed workflow"}, events)
					t.Logf("verified controller failure phase=%d owner=%s activity=%s error=%T", phase, identity, activity, expectedError)
					continue
				}
				require.Equal(t, []string{activity, "started", "done", "closed"}, events)
				if label == "rate" {
					checkProbeStats(t, ctx, queues, nsID, "rate-queue", "probe:rate", false, phase == 0)
				}
				t.Logf("verified read phase=%d label=%s activity=%s owner=%s", phase, label, activity, identity)
			}
		}
		for _, pending := range controls {
			outside := control.GetWorkflowHistory(ctx, pending.GetID(), pending.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var types []enums.EventType
			for outside.HasNext() {
				e, err := outside.Next()
				must(err)
				types = append(types, e.EventType)
			}
			require.Equal(t, []enums.EventType{enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED}, types)
		}
		for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
			response, err := control.WorkflowService().DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{
				Namespace: other, TaskQueue: &tq.TaskQueue{Name: queue}, TaskQueueType: kind,
			})
			must(err)
			require.Empty(t, response.Pollers)
		}
		t.Logf("verified isolation phase=%d pending=%d workflow_pollers=0 activity_pollers=0", phase, len(controls))
	}
}

func setProbeOwner(t *testing.T, ctx context.Context, service matching.MatchingServiceClient, id, name, owner, build string) {
	t.Helper()
	kind := enums.TASK_QUEUE_TYPE_WORKFLOW
	config := &deployment.RoutingConfig{RevisionNumber: 2, CurrentDeploymentVersion: &deployment.WorkerDeploymentVersion{DeploymentName: owner, BuildId: build}, CurrentVersionChangedTime: timestamppb.Now()}
	result, err := service.SyncDeploymentUserData(ctx, &matching.SyncDeploymentUserDataRequest{
		NamespaceId: id, TaskQueue: name, DeploymentName: owner, TaskQueueTypes: []enums.TaskQueueType{kind},
		UpdateRoutingConfig: config,
		UpsertVersionsData:  map[string]*deploy.WorkerDeploymentVersionData{build: {RevisionNumber: 2, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT}},
	})
	require.NoError(t, err)
	require.True(t, result.RoutingConfigChanged)
	require.Eventually(t, func() bool {
		response, err := service.DescribeTaskQueue(ctx, &matching.DescribeTaskQueueRequest{NamespaceId: id, DescRequest: &workflowservice.DescribeTaskQueueRequest{
			TaskQueue: &tq.TaskQueue{Name: name, Kind: enums.TASK_QUEUE_KIND_NORMAL}, TaskQueueType: kind,
		}})
		return err == nil && response.GetDescResponse().GetVersioningInfo().GetCurrentVersion() == owner+"."+build
	}, 30*time.Second, 200*time.Millisecond)
	t.Logf("Matching queue=%s current=%s.%s", name, owner, build)
}

func checkProbeStats(t *testing.T, ctx context.Context, service matching.MatchingServiceClient, id, name, version string, backlog, rate bool) {
	t.Helper()
	kind := enums.TASK_QUEUE_TYPE_WORKFLOW
	var stats *tq.TaskQueueStats
	require.Eventually(t, func() bool {
		response, err := service.DescribeTaskQueue(ctx, &matching.DescribeTaskQueueRequest{NamespaceId: id, DescRequest: &workflowservice.DescribeTaskQueueRequest{
			TaskQueue: &tq.TaskQueue{Name: name, Kind: enums.TASK_QUEUE_KIND_NORMAL}, ApiMode: enums.DESCRIBE_TASK_QUEUE_MODE_ENHANCED,
			TaskQueueType: kind, TaskQueueTypes: []enums.TaskQueueType{kind}, Versions: &tq.TaskQueueVersionSelection{BuildIds: []string{version}}, ReportStats: true,
		}})
		stats = response.GetDescResponse().GetVersionsInfo()[version].GetTypesInfo()[int32(kind)].GetStats()
		if err != nil || stats == nil || stats.ApproximateBacklogCount < 0 || stats.TasksAddRate < 0 {
			return false
		}
		return (stats.ApproximateBacklogCount > 0) == backlog && (stats.TasksAddRate > 0) == rate
	}, 60*time.Second, 500*time.Millisecond)
	t.Logf("Matching queue=%s queried=%s backlog=%d rate=%f", name, version, stats.ApproximateBacklogCount, stats.TasksAddRate)
}

func checkBacklog(t *testing.T, ctx context.Context, service matching.MatchingServiceClient, id string, phase int) {
	t.Helper()
	queue := &tq.TaskQueue{Name: "probe-queue", Kind: enums.TASK_QUEUE_KIND_NORMAL}
	for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
		require.Eventually(t, func() bool {
			response, err := service.DescribeTaskQueue(ctx, &matching.DescribeTaskQueueRequest{NamespaceId: id, DescRequest: &workflowservice.DescribeTaskQueueRequest{TaskQueue: queue, TaskQueueType: kind}})
			return err == nil && response.GetDescResponse().GetVersioningInfo().GetCurrentVersion() == "probe.build"
		}, 30*time.Second, 200*time.Millisecond)
		var stats *tq.TaskQueueStats
		require.Eventually(t, func() bool {
			response, err := service.DescribeTaskQueue(ctx, &matching.DescribeTaskQueueRequest{NamespaceId: id, DescRequest: &workflowservice.DescribeTaskQueueRequest{
				TaskQueue: queue, ApiMode: enums.DESCRIBE_TASK_QUEUE_MODE_ENHANCED, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW,
				TaskQueueTypes: []enums.TaskQueueType{kind}, Versions: &tq.TaskQueueVersionSelection{BuildIds: []string{"probe:build"}}, ReportStats: true,
			}})
			stats = response.GetDescResponse().GetVersionsInfo()["probe:build"].GetTypesInfo()[int32(kind)].GetStats()
			if err != nil || stats == nil {
				return false
			}
			if kind == enums.TASK_QUEUE_TYPE_WORKFLOW {
				return stats.ApproximateBacklogCount > 0 && (phase == 0 || stats.TasksAddRate == 0)
			}
			return stats.ApproximateBacklogCount == 0 && stats.TasksAddRate == 0
		}, 90*time.Second, time.Second)
		t.Logf("Matching phase=%d type=%v backlog=%d rate=%f", phase, kind, stats.ApproximateBacklogCount, stats.TasksAddRate)
	}
}
