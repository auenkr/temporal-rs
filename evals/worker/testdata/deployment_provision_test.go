package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	compute "go.temporal.io/api/compute/v1"
	deployment "go.temporal.io/api/deployment/v1"
	e "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	wci "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	d "go.temporal.io/server/api/deployment/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/sdk"
	wd "go.temporal.io/server/service/worker/workerdeployment"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func TestProvisionLive(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	require.Equal(t, "temporal_provision_eval", os.Getenv("DBNAME"))
	timeout := 6 * time.Minute
	if lostResize() {
		timeout = 9 * time.Minute
	}
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	ns := "evals-deployment-" + uuid.NewString()
	config := fmt.Sprintf(`workercontroller.enabled:
  - value: true
    constraints:
      namespace: %s
workercontroller.compute_providers.enabled:
  - value: ["test-invoke"]
    constraints:
      namespace: %s
workercontroller.scaling_algorithms.enabled:
  - value: ["no-sync"]
`, ns, ns)
	path := filepath.Join(os.Getenv("RESULTS"), "dynamic.yaml")
	require.NoError(t, os.WriteFile(path, []byte(config), 0600))
	t.Setenv("DYNAMIC_CONFIG", path)
	env, err := serverEnvironment()
	require.NoError(t, err)
	services := map[string]string{"frontend": cluster.Go, "matching": cluster.Go, "history": cluster.Go, "worker": cluster.Go}
	servers, err := cluster.Start(ctx, cluster.Config{Impl: services, Env: env, LogDir: os.Getenv("RESULTS"), Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER")}})
	require.NoError(t, err)
	defer servers.Kill()
	initial := servers.PIDs()
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns, DataConverter: sdk.PreferProtoDataConverter})
	require.NoError(t, err)
	defer cli.Close()
	_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	for {
		if _, err := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: ns}); err == nil {
			break
		}
		require.NoError(t, ctx.Err())
		time.Sleep(200 * time.Millisecond)
	}
	desc, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	nsID := desc.NamespaceInfo.Id
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	cmd := exec.CommandContext(ctx, os.Getenv("PROVISION_WORKER"))
	cmd.Env = append(os.Environ(), "PROVISION_NAMESPACE="+ns, "PROVISION_ID="+nsID)
	if resizeMode() {
		verifyResize(t, ctx, cli, cmd.Env, ns, nsID)
		require.Equal(t, initial, servers.PIDs())
		return
	}
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	require.NoError(t, cmd.Start())
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	switching := os.Getenv("CONTROLLER_SWITCH") == "1"
	for _, owner := range []string{"go", "rust"} {
		if switching && owner == "go" {
			continue
		}
		for _, build := range []string{"created", "rollback"} {
			if os.Getenv("PROVISION_SCALING") == "1" && build == "rollback" {
				continue
			}
			t.Run(owner+"-"+build, func(t *testing.T) {
				name := "eval-" + owner + "-" + build
				key := name + "." + build
				parent := wd.GenerateDeploymentWorkflowID(name)
				version := wd.GenerateVersionWorkflowID(name, build)
				controller := wciclient.GenerateWorkerControllerInstanceWorkflowID(&deployment.WorkerDeploymentVersion{DeploymentName: name, BuildId: build})
				absent := func(id string) {
					_, err := cli.DescribeWorkflowExecution(ctx, id, "")
					var missing *serviceerror.NotFound
					require.ErrorAs(t, err, &missing)
				}
				absent(version)
				absent(controller)
				var sw *controllerSwitch
				if switching {
					sw = &controllerSwitch{t: t, ctx: ctx, cli: cli, env: cmd.Env, id: controller}
					if os.Getenv("CONTROLLER_INTERRUPT") == "1" {
						sw.provider = openProvider(t)
					}
					sw.start("rust-switch-create")
					defer func() { sw.stop() }()
				}
				queue := primitives.PerNSWorkerTaskQueue
				if owner == "rust" {
					queue = "eval-provision-parent"
				}
				args := &d.WorkerDeploymentWorkflowArgs{NamespaceName: ns, NamespaceId: nsID, DeploymentName: name}
				run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: parent, TaskQueue: queue}, wd.WorkerDeploymentWorkflowType, args)
				if owner == "go" {
					require.ErrorContains(t, err, "cannot use internal per-namespace task queue")
					input, err := sdk.PreferProtoDataConverter.ToPayloads(args)
					require.NoError(t, err)
					started, err := history.NewHistoryServiceClient(conn).StartWorkflowExecution(ctx, &history.StartWorkflowExecutionRequest{NamespaceId: nsID, StartRequest: &ws.StartWorkflowExecutionRequest{
						Namespace: ns, WorkflowId: parent, WorkflowType: &common.WorkflowType{Name: wd.WorkerDeploymentWorkflowType}, TaskQueue: &tq.TaskQueue{Name: queue, Kind: e.TASK_QUEUE_KIND_NORMAL}, Input: input, RequestId: uuid.NewString(), Identity: "fixture", WorkflowTaskTimeout: durationpb.New(10 * time.Second), WorkflowExecutionTimeout: durationpb.New(4 * time.Minute), WorkflowRunTimeout: durationpb.New(4 * time.Minute),
					}})
					require.NoError(t, err)
					run = cli.GetWorkflow(ctx, parent, started.RunId)
				} else {
					require.NoError(t, err)
				}
				details, err := converter.GetDefaultDataConverter().ToPayload(map[string]any{"note": "eval-local"})
				require.NoError(t, err)
				types := []e.TaskQueueType{e.TASK_QUEUE_TYPE_WORKFLOW}
				group := &compute.ComputeConfigScalingGroup{TaskQueueTypes: types, Provider: &compute.ComputeProvider{Type: "test-invoke", Details: details}, Scaler: &compute.ComputeScaler{Type: "no-sync"}}
				req := &d.CreateWorkerDeploymentVersionArgs{Version: key, RequestId: uuid.NewString(), Identity: "eval-operator", ComputeConfig: &compute.ComputeConfig{ScalingGroups: map[string]*compute.ComputeConfigScalingGroup{"primary": group}}}
				create := func() error {
					u, err := cli.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: parent, UpdateName: wd.CreateWorkerDeploymentVersion, Args: []any{req}, WaitForStage: client.WorkflowUpdateStageCompleted})
					if err != nil {
						return err
					}
					return u.Get(ctx, nil)
				}
				err = create()
				if build == "rollback" {
					require.ErrorContains(t, err, "fixture version start refused")
				} else {
					require.NoError(t, err)
				}
				r, err := cli.QueryWorkflow(ctx, parent, "", wd.QueryDescribeDeployment)
				require.NoError(t, err)
				var state d.QueryDescribeWorkerDeploymentResponse
				require.NoError(t, r.Get(&state))
				it := cli.GetWorkflowHistory(ctx, parent, run.GetRunID(), false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				var actions []string
				var completions, failures int
				for it.HasNext() {
					ev, err := it.Next()
					require.NoError(t, err)
					require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
					if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
						actions = append(actions, a.ActivityType.Name)
					}
					if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil {
						completions++
						if owner == "rust" {
							require.Equal(t, "rust-provision", a.Identity)
						} else {
							require.NotEqual(t, "rust-provision", a.Identity)
						}
					}
					if ev.GetActivityTaskFailedEventAttributes() != nil {
						failures++
					}
				}
				want := []string{"UpdateWorkerControllerInstanceFromDeployment", "StartWorkerDeploymentVersionWorkflow"}
				require.Equal(t, 2, completions)
				if build == "rollback" {
					require.Equal(t, append(want, "DeleteWorkerControllerInstanceFromDeployment"), actions)
					require.Equal(t, 1, failures)
					require.Empty(t, state.State.Versions)
					absent(version)
					require.NoError(t, cli.GetWorkflow(ctx, controller, "").Get(ctx, nil))
					closed, err := cli.DescribeWorkflowExecution(ctx, controller, "")
					require.NoError(t, err)
					require.Equal(t, e.WORKFLOW_EXECUTION_STATUS_COMPLETED, closed.WorkflowExecutionInfo.Status)
				} else {
					require.Equal(t, want, actions)
					require.Zero(t, failures)
					expected := &compute.ComputeConfigSummary{ScalingGroups: map[string]*compute.ComputeConfigScalingGroupSummary{"primary": {TaskQueueTypes: types, ProviderType: "test-invoke"}}}
					v := state.State.Versions[key]
					require.NotNil(t, v)
					require.True(t, proto.Equal(expected, v.ComputeConfig), "%v", v.ComputeConfig)
					require.Equal(t, req.RequestId, v.CreateRequestId)
					query, err := cli.QueryWorkflow(ctx, controller, "", wci.QueryDescribeWorkerControllerInstance)
					require.NoError(t, err)
					var info wci.QueryDescribeWorkerControllerInstanceResponse
					require.NoError(t, query.Get(&info))
					spec := info.Spec.ScalingGroupSpecs["primary"]
					require.Equal(t, "test-invoke", string(spec.Compute.ProviderType))
					require.Equal(t, "no-sync", string(spec.Scaling.ScalingAlgorithm))
					require.Equal(t, types, spec.TaskTypes)
					require.True(t, proto.Equal(details, spec.Compute.Config))
					first := func(id string) string {
						info, err := cli.DescribeWorkflowExecution(ctx, id, "")
						require.NoError(t, err)
						return info.WorkflowExecutionInfo.FirstRunId
					}
					vid, cid := first(version), first(controller)
					event, err := cli.GetWorkflowHistory(ctx, version, vid, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
					require.NoError(t, err)
					var started d.WorkerDeploymentVersionWorkflowArgs
					require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(event.GetWorkflowExecutionStartedEventAttributes().Input, &started))
					require.True(t, proto.Equal(expected, started.VersionState.ComputeConfig))
					require.NoError(t, create())
					require.Equal(t, vid, first(version))
					require.Equal(t, cid, first(controller))
					if os.Getenv("PROVISION_SCALING") == "1" {
						if sw != nil {
							sw.run = cid
							sw.advance("go-switch-add")
						}
						verifyScaling(t, ctx, cli, owner, ns, name, build, parent, version, controller, expected, req.RequestId, sw)
						if !switching && os.Getenv("PROVISION_RUST_CONTROLLER") == "1" && owner == "rust" {
							it := cli.GetWorkflowHistory(ctx, controller, cid, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
							var updates, tasks, checks int
							var actions []string
							for it.HasNext() {
								ev, err := it.Next()
								require.NoError(t, err)
								if a := ev.GetWorkflowExecutionStartedEventAttributes(); a != nil {
									require.Equal(t, "eval-provision-parent", a.TaskQueue.Name)
								}
								if a := ev.GetWorkflowTaskCompletedEventAttributes(); a != nil {
									require.Equal(t, "rust-provision", a.Identity)
									tasks++
								}
								if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
									actions = append(actions, a.ActivityType.Name)
								}
								if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil {
									require.Equal(t, "rust-provision", a.Identity)
									checks++
								}
								if a := ev.GetWorkflowExecutionUpdateCompletedEventAttributes(); a != nil {
									require.NotNil(t, a.Outcome.GetSuccess())
									updates++
								}
								require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
							}
							require.Positive(t, tasks)
							require.Equal(t, 4, updates)
							require.Equal(t, 8, checks)
							for i := 0; i < 8; i += 2 {
								require.Equal(t, []string{"ValidateSpec", "InvokeWorkersToRegisterTaskQueues"}, actions[i:i+2])
							}
							t.Logf("verified private Rust controller tasks=%d updates=%d activities=%d", tasks, updates, checks)
						}
						require.Equal(t, vid, first(version))
						require.Equal(t, cid, first(controller))
					}
				}
				t.Logf("verified %s actions=%v completed=%d failed=%d", build, actions, completions, failures)
			})
		}
	}
	require.Equal(t, initial, servers.PIDs())
}

func verifyScaling(t *testing.T, ctx context.Context, cli client.Client, owner, ns, name, build, parent, version, controller string, expected *compute.ComputeConfigSummary, createID string, sw *controllerSwitch) {
	t.Helper()
	key := name + "." + build
	current := func() string {
		info, err := cli.DescribeWorkflowExecution(ctx, version, "")
		require.NoError(t, err)
		return info.WorkflowExecutionInfo.Execution.RunId
	}
	for _, step := range []string{"add", "patch", "remove"} {
		prior := proto.Clone(expected).(*compute.ComputeConfigSummary)
		before := current()
		identity := "scaling-" + step
		req := &ws.UpdateWorkerDeploymentVersionComputeConfigRequest{Namespace: ns, DeploymentVersion: &deployment.WorkerDeploymentVersion{DeploymentName: name, BuildId: build}, Identity: identity, RequestId: uuid.NewString()}
		details, err := converter.GetDefaultDataConverter().ToPayload(map[string]any{"note": identity})
		require.NoError(t, err)
		types := []e.TaskQueueType{e.TASK_QUEUE_TYPE_ACTIVITY}
		if step == "remove" {
			req.RemoveComputeConfigScalingGroups = []string{"secondary"}
			delete(expected.ScalingGroups, "secondary")
		} else {
			change := &compute.ComputeConfigScalingGroupUpdate{ScalingGroup: &compute.ComputeConfigScalingGroup{Provider: &compute.ComputeProvider{Type: "test-invoke", Details: details}, Scaler: &compute.ComputeScaler{Type: "no-sync"}, TaskQueueTypes: types}}
			if step == "patch" {
				change.UpdateMask = &fieldmaskpb.FieldMask{Paths: []string{"provider.details"}}
			}
			req.ComputeConfigScalingGroups = map[string]*compute.ComputeConfigScalingGroupUpdate{"secondary": change}
			expected.ScalingGroups["secondary"] = &compute.ComputeConfigScalingGroupSummary{TaskQueueTypes: types, ProviderType: "test-invoke"}
		}
		interrupted := sw != nil && sw.provider != nil && step != "remove"
		if interrupted {
			sw.interrupt(ctx, step, req)
		} else {
			_, err = cli.WorkflowService().UpdateWorkerDeploymentVersionComputeConfig(ctx, req)
			require.NoError(t, err, step)
		}
		for deadline := time.Now().Add(40 * time.Second); ; {
			r, err := cli.QueryWorkflow(ctx, version, "", wd.QueryDescribeVersion)
			require.NoError(t, err)
			var v d.QueryDescribeVersionResponse
			require.NoError(t, r.Get(&v))
			r, err = cli.QueryWorkflow(ctx, parent, "", wd.QueryDescribeDeployment)
			require.NoError(t, err)
			var p d.QueryDescribeWorkerDeploymentResponse
			require.NoError(t, r.Get(&p))
			summary := p.State.Versions[key]
			if current() != before && v.VersionState.LastModifierIdentity == identity && proto.Equal(expected, v.VersionState.ComputeConfig) && proto.Equal(expected, summary.GetComputeConfig()) && summary.GetCreateRequestId() == createID {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s version %v parent %v", step, v.VersionState, summary)
			}
			time.Sleep(150 * time.Millisecond)
		}
		r, err := cli.QueryWorkflow(ctx, controller, "", wci.QueryDescribeWorkerControllerInstance)
		require.NoError(t, err)
		var live wci.QueryDescribeWorkerControllerInstanceResponse
		require.NoError(t, r.Get(&live))
		require.NotNil(t, live.ValidationStatus)
		require.Equal(t, "success", string(live.ValidationStatus.Status))
		require.False(t, live.ValidationStatus.LastValidationTime.IsZero())
		groups := live.Spec.ScalingGroupSpecs
		require.Len(t, groups, len(expected.ScalingGroups))
		require.Contains(t, groups, "primary")
		if step == "remove" {
			require.NotContains(t, groups, "secondary")
		} else {
			secondary := groups["secondary"]
			require.Equal(t, types, secondary.TaskTypes)
			require.Equal(t, "test-invoke", string(secondary.Compute.ProviderType))
			require.Equal(t, "no-sync", string(secondary.Scaling.ScalingAlgorithm))
			require.True(t, proto.Equal(details, secondary.Compute.Config), "%s provider details %v", step, secondary.Compute.Config)
		}
		it := cli.GetWorkflowHistory(ctx, version, before, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var scheduled, bootstrap int64
		var attempt int32
		var completed, signals, validation, after int
		for it.HasNext() {
			ev, err := it.Next()
			require.NoError(t, err)
			require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
			require.Nil(t, ev.GetActivityTaskFailedEventAttributes())
			// A validation signal and a successful initial status pull each
			// independently publish a summary, even before scaling completes.
			if a := ev.GetWorkflowExecutionSignaledEventAttributes(); a.GetSignalName() == "sync-validation-status" {
				validation++
			}
			if a := ev.GetActivityTaskScheduledEventAttributes(); a.GetActivityType().GetName() == "DescribeWorkerControllerInstanceStatus" {
				bootstrap = ev.EventId
			}
			if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil && a.ScheduledEventId == bootstrap && len(a.GetResult().GetPayloads()) > 0 {
				var status deployment.ComputeStatus
				require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Result, &status))
				if status.ProviderValidation != nil {
					validation++
				}
			}
			if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil && a.ActivityType.Name == "UpdateWorkerControllerInstance" {
				require.Zero(t, scheduled)
				scheduled = ev.EventId
				var input d.UpdateWorkerControllerInstanceInput
				require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &input))
				require.True(t, proto.Equal(&input, &d.UpdateWorkerControllerInstanceInput{Version: req.DeploymentVersion, Identity: identity, UpsertScalingGroups: req.ComputeConfigScalingGroups, RemoveScalingGroups: req.RemoveComputeConfigScalingGroups}))
			}
			if a := ev.GetActivityTaskStartedEventAttributes(); a != nil && a.ScheduledEventId == scheduled {
				attempt = a.Attempt
			}
			if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil && a.ScheduledEventId == scheduled {
				require.NotEmpty(t, a.Identity)
				require.Equal(t, owner == "rust", a.Identity == "rust-provision")
				completed++
			}
			if a := ev.GetSignalExternalWorkflowExecutionInitiatedEventAttributes(); a != nil && a.SignalName == wd.SyncVersionSummarySignal {
				require.Equal(t, parent, a.WorkflowExecution.WorkflowId)
				var published d.WorkerDeploymentVersionSummary
				require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &published))
				want := prior
				if completed == 1 {
					want = expected
					after++
				}
				require.True(t, proto.Equal(want, published.ComputeConfig), "%s event=%d want=%v got=%v", step, ev.EventId, want, published.ComputeConfig)
				signals++
			}
		}
		if interrupted {
			require.EqualValues(t, 2, attempt)
		}
		require.Equal(t, 1, completed)
		require.Positive(t, after)
		require.Equal(t, validation+1, signals)
		t.Logf("summary counts step=%s total=%d validation=%d", step, signals, validation)
		if sw != nil {
			sw.advance(map[string]string{"add": "rust-switch-patch", "patch": "go-switch-remove", "remove": "rust-switch-final"}[step])
		}
		t.Logf("verified scaling %s groups=%d completions=%d signals=%d", step, len(expected.ScalingGroups), completed, signals-validation)
	}
}
