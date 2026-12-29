package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/dgryski/go-farm"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	e "go.temporal.io/api/enums/v1"
	h "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	d "go.temporal.io/server/api/deployment/v1"
	m "go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/sdk"
	wd "go.temporal.io/server/service/worker/workerdeployment"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func deploymentTask(ctx workflow.Context) (string, error) {
	return workflow.GetInfo(ctx).TaskQueueName, nil
}

func TestDeploymentLive(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" {
		t.Fatal("disposable Actions only")
	}
	runTakeover(t, func(ctx context.Context, p deploymentProbe) {
		if !strings.HasPrefix(p.namespace, "evals-") {
			t.Fatal(p.namespace)
		}
		const name, build, key = "live-ramp", "build", "live-ramp.build"
		parent, version := wd.GenerateDeploymentWorkflowID(name), wd.GenerateVersionWorkflowID(name, build)
		cli := p.client
		owner := os.Getenv("DEPLOYMENT_AUTO_OWNER")
		startOwner, identity := p.startGo, goScheduler
		switch owner {
		case "", "go":
		case "rust":
			startOwner, identity = p.startRust, rustScheduler
		default:
			t.Fatal("unknown first deployment owner")
		}
		concurrent := os.Getenv("DEPLOYMENT_CONCURRENT") == "1"
		if concurrent && (owner == "" || os.Getenv("DEPLOYMENT_FROM_POLL") != "1") {
			t.Fatal("concurrent registration requires automatic creation")
		}
		stop := func() {}
		if !concurrent {
			stop = startOwner()
		}
		defer func() { stop() }()
		switchTo := func(start func() func()) { stop(); stop = func() {}; stop = start() }
		must := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		start := func(id, typ string, input any) string {
			run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: p.queue}, typ, input)
			must(err)
			return run.GetRunID()
		}
		current := func(id string) string {
			r, err := cli.DescribeWorkflowExecution(ctx, id, "")
			must(err)
			return r.WorkflowExecutionInfo.Execution.RunId
		}
		await := func(what string, ok func() bool) {
			t.Helper()
			deadline := time.Now().Add(40 * time.Second)
			for !ok() {
				if time.Now().After(deadline) {
					t.Fatalf("timeout waiting for %s", what)
				}
				time.Sleep(150 * time.Millisecond)
			}
		}
		update := func(id, op string, in, out any) {
			t.Helper()
			u, err := cli.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: id, UpdateName: op, Args: []any{in}, WaitForStage: client.WorkflowUpdateStageCompleted})
			must(err)
			must(u.Get(ctx, out))
		}
		state := func() *d.WorkerDeploymentLocalState {
			r, err := cli.QueryWorkflow(ctx, parent, "", wd.QueryDescribeDeployment)
			must(err)
			var resp d.QueryDescribeWorkerDeploymentResponse
			must(r.Get(&resp))
			return resp.State
		}
		fromPoll := os.Getenv("DEPLOYMENT_FROM_POLL") == "1"
		base, versionRev := int64(7), int64(4)
		batchSize, wantSignals := 1, 4
		families := []string{"live-z", "live-a"}
		first := map[string]string{}
		registrationID := func(q string) string {
			return fmt.Sprintf("%s%d-%d-%d", wd.AutoCreateRequestIDPrefix, farm.Fingerprint64([]byte(build)), farm.Fingerprint64([]byte(q)), e.TASK_QUEUE_TYPE_WORKFLOW)
		}
		creator := registrationID(families[0])
		var interrupted int64
		var originalParent string
		var token []byte
		const active = e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT
		if fromPoll {
			base, versionRev, batchSize, wantSignals = 1, 1, 2, 5
			var initial *d.WorkerDeploymentLocalState
			if owner == "" {
				first[parent] = start(parent, wd.WorkerDeploymentWorkflowType, &d.WorkerDeploymentWorkflowArgs{NamespaceName: p.namespace, NamespaceId: p.namespaceID, DeploymentName: name})
				initial = state()
				if len(initial.Versions) != 0 || initial.RoutingConfig.CurrentVersion != "__unversioned__" || initial.RoutingConfig.RevisionNumber != 0 || len(initial.ConflictToken) == 0 {
					t.Fatal(initial)
				}
				switchTo(p.startRust)
			} else {
				for _, id := range []string{parent, version} {
					_, err := cli.DescribeWorkflowExecution(ctx, id, "")
					var missing *serviceerror.NotFound
					if !errors.As(err, &missing) {
						t.Fatalf("expected %s absent before first poll, got %v", id, err)
					}
				}
			}
			newPoller := func(q string) worker.Worker {
				w := worker.New(cli, q, worker.Options{Identity: "poll-" + q, LocalActivityWorkerOnly: true, DeploymentOptions: worker.DeploymentOptions{UseVersioning: true, Version: worker.WorkerDeploymentVersion{DeploymentName: name, BuildID: build}, DefaultVersioningBehavior: workflow.VersioningBehaviorPinned}})
				w.RegisterWorkflow(deploymentTask)
				return w
			}
			if concurrent {
				gate := make(chan struct{})
				started := make(chan error, len(families))
				for _, q := range families {
					w := newPoller(q)
					defer w.Stop()
					go func() { <-gate; started <- w.Start() }()
				}
				close(gate)
				for range families {
					must(<-started)
				}
				// Reading the update registry does not submit requests. Require both SDK
				// registrations to reach the same parent before any Worker processes it.
				for _, q := range families {
					uid := registrationID(q)
					await("admission "+q, func() bool {
						resp, err := cli.WorkflowService().PollWorkflowExecutionUpdate(ctx, &ws.PollWorkflowExecutionUpdateRequest{
							Namespace: p.namespace, UpdateRef: &updatepb.UpdateRef{WorkflowExecution: &common.WorkflowExecution{WorkflowId: parent}, UpdateId: uid}, WaitPolicy: &updatepb.WaitPolicy{LifecycleStage: e.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED}})
						var missing *serviceerror.NotFound
						if errors.As(err, &missing) {
							return false
						}
						must(err)
						ref := resp.GetUpdateRef()
						run := ref.GetWorkflowExecution().GetRunId()
						if run == "" || (originalParent != "" && run != originalParent) || ref.GetUpdateId() != uid || resp.Stage != e.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED || resp.Outcome != nil {
							t.Fatal(resp)
						}
						originalParent = run
						return true
					})
				}
				// Simulate a lost Worker after receipt by abandoning exactly one task.
				pollCtx, cancel := context.WithTimeout(ctx, 35*time.Second)
				task, err := cli.WorkflowService().PollWorkflowTaskQueue(pollCtx, &ws.PollWorkflowTaskQueueRequest{Namespace: p.namespace, TaskQueue: &tq.TaskQueue{Name: p.queue}, Identity: "interrupted-registration"})
				cancel()
				must(err)
				if task.GetWorkflowExecution().GetRunId() != originalParent || task.Attempt != 1 || len(task.Messages) != 2 || task.StartedEventId == 0 {
					t.Fatalf("first task %v messages %d attempt %d", task.WorkflowExecution, len(task.Messages), task.Attempt)
				}
				interrupted = task.StartedEventId
				var input d.WorkerDeploymentWorkflowArgs
				must(sdk.PreferProtoDataConverter.FromPayloads(task.History.Events[0].GetWorkflowExecutionStartedEventAttributes().GetInput(), &input))
				creator = input.GetState().GetCreateRequestId()
				seen := map[string]bool{}
				for _, msg := range task.Messages {
					var request updatepb.Request
					must(msg.Body.UnmarshalTo(&request))
					if request.Input.Name != wd.RegisterWorkerInWorkerDeployment || request.Meta.UpdateId != msg.ProtocolInstanceId {
						t.Fatal(msg)
					}
					seen[msg.ProtocolInstanceId] = true
				}
				if !seen[creator] || !seen[registrationID(families[0])] || !seen[registrationID(families[1])] {
					t.Fatal(creator, seen)
				}
				t.Logf("admitted two updates on %s creator %s before abandoning task %d", originalParent, creator, interrupted)
				stop = startOwner()
			}
			for _, q := range families {
				if !concurrent {
					w := newPoller(q)
					must(w.Start())
					defer w.Stop()
				}
				await("inactive poller "+q, func() bool {
					r, err := p.matching.GetTaskQueueUserData(ctx, &m.GetTaskQueueUserDataRequest{NamespaceId: p.namespaceID, TaskQueue: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
					must(err)
					stored := r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[name]
					return stored.GetVersions()[build].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE && stored.GetRoutingConfig().GetRevisionNumber() == 0 && state().Versions[key].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE
				})
				if owner != "" && q == families[0] {
					info, err := cli.DescribeWorkflowExecution(ctx, parent, "")
					must(err)
					first[parent] = info.WorkflowExecutionInfo.FirstRunId
					if concurrent && first[parent] != originalParent {
						t.Fatal("parent replaced after timeout")
					}
					child, err := cli.DescribeWorkflowExecution(ctx, version, "")
					must(err)
					first[version] = child.WorkflowExecutionInfo.FirstRunId
					await("first registration continuation", func() bool {
						return current(parent) != first[parent] && current(version) != first[version]
					})
					initial = state()
					want := creator
					if first[parent] == "" || initial.CreateRequestId != want || initial.SyncBatchSize != 25 || len(initial.Versions) != 1 || len(initial.ConflictToken) == 0 || initial.RoutingConfig.RevisionNumber != 0 {
						t.Fatalf("invalid automatic parent %v", initial)
					}
					t.Logf("automatic parent created by %s with request %s", identity, want)
				}
			}
			info, err := cli.DescribeWorkflowExecution(ctx, version, "")
			must(err)
			if owner != "" && first[version] != info.WorkflowExecutionInfo.FirstRunId {
				t.Fatal("second registration replaced the version chain")
			}
			first[version] = info.WorkflowExecutionInfo.FirstRunId
			if first[version] == "" {
				t.Fatal("no first version run")
			}
			r, err := cli.QueryWorkflow(ctx, version, "", wd.QueryDescribeVersion)
			must(err)
			var resp d.QueryDescribeVersionResponse
			must(r.Get(&resp))
			v := resp.VersionState
			if v.Status != e.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE || v.RevisionNumber != 0 || v.SyncBatchSize != 25 || len(v.TaskQueueFamilies) != 2 || v.CurrentSinceTime != nil {
				t.Fatal(v)
			}
			for _, q := range families {
				if v.TaskQueueFamilies[q].GetTaskQueues()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)] == nil {
					t.Fatal("missing workflow family", q)
				}
			}
			before := state()
			if owner != "" {
				details, err := cli.DescribeWorkflowExecution(ctx, parent, "")
				must(err)
				if first[parent] != details.WorkflowExecutionInfo.FirstRunId || initial.CreateRequestId != before.CreateRequestId {
					t.Fatal("second registration replaced the parent")
				}
			}
			if before.RoutingConfig.CurrentVersion != "__unversioned__" || !bytes.Equal(initial.ConflictToken, before.ConflictToken) {
				t.Fatal(before)
			}
			if owner == "go" {
				switchTo(p.startRust)
			}
			var promoted d.SetCurrentVersionResponse
			update(parent, wd.SetCurrentVersion, &d.SetCurrentVersionArgs{Identity: "operator", Version: key, ConflictToken: before.ConflictToken}, &promoted)
			if promoted.PreviousVersion != "__unversioned__" || len(promoted.ConflictToken) == 0 || bytes.Equal(promoted.ConflictToken, before.ConflictToken) {
				t.Fatal(&promoted)
			}
			token = promoted.ConflictToken
			t.Log("registered two inactive workflow families by poll")
		} else {
			since := timestamppb.Now()
			cfg := &deployment.RoutingConfig{CurrentVersion: key, CurrentDeploymentVersion: &deployment.WorkerDeploymentVersion{DeploymentName: name, BuildId: build}, CurrentVersionChangedTime: since, RevisionNumber: 7}
			token = []byte("initial")
			first[parent] = start(parent, wd.WorkerDeploymentWorkflowType, &d.WorkerDeploymentWorkflowArgs{NamespaceName: p.namespace, NamespaceId: p.namespaceID, DeploymentName: name, State: &d.WorkerDeploymentLocalState{RoutingConfig: cfg, CreateTime: since, ConflictToken: token, Versions: map[string]*d.WorkerDeploymentVersionSummary{key: {Version: key, Status: active, CreateTime: since, FirstActivationTime: since, CurrentSinceTime: since, LastCurrentTime: since, RoutingUpdateTime: since}}}})
			first[version] = start(version, wd.WorkerDeploymentVersionWorkflowType, &d.WorkerDeploymentVersionWorkflowArgs{NamespaceName: p.namespace, NamespaceId: p.namespaceID, VersionState: &d.VersionLocalState{Version: &d.WorkerDeploymentVersion{DeploymentName: name, BuildId: build}, CreateTime: since, Status: active, FirstActivationTime: since, CurrentSinceTime: since, LastCurrentTime: since, RoutingUpdateTime: since, RevisionNumber: 4, SyncBatchSize: 1}})
			for _, q := range families {
				old := current(version)
				update(version, wd.RegisterWorkerInDeploymentVersion, &d.RegisterWorkerInVersionArgs{Version: key, TaskQueueName: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW, MaxTaskQueues: 10, RoutingConfig: cfg}, nil)
				await("registration", func() bool { return current(version) != old })
			}
		}
		check := func(rev int64, status e.WorkerDeploymentVersionStatus, versionRev int64) {
			t.Helper()
			await("settled routing", func() bool {
				s := state()
				if s.RoutingConfig.RevisionNumber != rev || len(s.PropagatingRevisions) != 0 || s.Versions[key].Status != status {
					return false
				}
				for _, q := range families {
					r, err := p.matching.GetTaskQueueUserData(ctx, &m.GetTaskQueueUserDataRequest{NamespaceId: p.namespaceID, TaskQueue: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
					must(err)
					stored := r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[name]
					v := stored.GetVersions()[build]
					if !proto.Equal(stored.GetRoutingConfig(), s.RoutingConfig) || v.GetStatus() != status || v.GetRevisionNumber() != versionRev {
						return false
					}
				}
				return true
			})
			t.Logf("settled two families routing=%d version=%d status=%v", rev, versionRev, status)
		}
		check(base, active, versionRev)
		if fromPoll {
			for _, q := range families {
				probe, cancel := context.WithTimeout(ctx, 30*time.Second)
				run, err := cli.ExecuteWorkflow(probe, client.StartWorkflowOptions{ID: "probe-" + q, TaskQueue: q}, deploymentTask)
				must(err)
				var delivered string
				err = run.Get(probe, &delivered)
				cancel()
				must(err)
				if delivered != q {
					t.Fatalf("delivery %q expected %q", delivered, q)
				}
				t.Logf("delivered by promoted poller %s", q)
			}
		}
		for i, percent := range []float32{25, 50, 0} {
			if i == 1 {
				switchTo(p.startGo)
			} else if i != 0 || !fromPoll {
				switchTo(p.startRust)
			}
			target := "__unversioned__"
			if percent == 0 {
				target = ""
			}
			old := current(version)
			var out d.SetRampingVersionResponse
			update(parent, wd.SetRampingVersion, &d.SetRampingVersionArgs{Identity: "operator", Version: target, Percentage: percent, ConflictToken: token}, &out)
			if len(out.ConflictToken) == 0 || bytes.Equal(token, out.ConflictToken) || out.PreviousPercentage != []float32{0, 25, 50}[i] {
				t.Fatalf("unexpected ramp response %v", &out)
			}
			token = out.ConflictToken
			await("propagation continuation", func() bool { return current(version) != old })
			check(base+1+int64(i), active, versionRev)
			s := state()
			if !bytes.Equal(s.ConflictToken, token) || s.RoutingConfig.RampingVersion != target || s.RoutingConfig.RampingVersionPercentage != percent || s.RoutingConfig.CurrentVersion != key {
				t.Fatalf("bad routing %v", s)
			}
		}
		var out d.SetCurrentVersionResponse
		update(parent, wd.SetCurrentVersion, &d.SetCurrentVersionArgs{Identity: "operator", Version: "__unversioned__", ConflictToken: token}, &out)
		check(base+4, e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED, versionRev+2)
		// The parent can publish Drained before the version receives its signal acknowledgement.
		// Follow the chain until the run that sent the summary has continued.
		cursor := first[version]
		await("closed summary sender", func() bool {
			for cursor != current(version) {
				events := cli.GetWorkflowHistory(ctx, version, cursor, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				sent := false
				next := ""
				for events.HasNext() {
					event, err := events.Next()
					must(err)
					if event.GetSignalExternalWorkflowExecutionInitiatedEventAttributes().GetSignalName() == "sync-version-summary" {
						sent = true
					}
					if a := event.GetWorkflowExecutionContinuedAsNewEventAttributes(); a != nil {
						next = a.NewExecutionRunId
					}
				}
				if next == "" || next == cursor {
					t.Fatal("broken version chain", cursor)
				}
				cursor = next
				if sent {
					return true
				}
			}
			return false
		})
		stop()
		stop = func() {}
		signals := map[string]int{}
		writes := map[int64][]string{}
		completed := map[int64]int{}
		registrations := map[string]int{}
		accepted := map[string]int{}
		recovered := map[string]int{}
		timeouts := 0
		redelivered := false
		chain := map[string]string{}
		for id, run := range first {
			last := current(id)
			chain[last] = id
			count := 0
			for run != last {
				if run == "" || count >= 25 {
					t.Fatal("invalid chain", id)
				}
				if _, exists := chain[run]; exists {
					t.Fatal("repeated run", run)
				}
				chain[run] = id
				events := cli.GetWorkflowHistory(ctx, id, run, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				history := &h.History{}
				firstRun := run == first[id]
				owners := map[int64]int64{}
				run = ""
				for events.HasNext() {
					event, err := events.Next()
					must(err)
					history.Events = append(history.Events, event)
					if concurrent {
						if a := event.GetWorkflowTaskTimedOutEventAttributes(); a != nil {
							if !firstRun || id != parent || a.StartedEventId != interrupted || a.TimeoutType != e.TIMEOUT_TYPE_START_TO_CLOSE {
								t.Fatal(a)
							}
							timeouts++
						}
						if firstRun && id == parent {
							if a := event.GetWorkflowTaskStartedEventAttributes(); a != nil && event.EventId == interrupted && a.Identity != "interrupted-registration" {
								t.Fatal(a)
							}
							if a := event.GetWorkflowTaskScheduledEventAttributes(); a != nil && a.Attempt == 2 && timeouts == 1 {
								redelivered = true
							}
							if a := event.GetWorkflowExecutionUpdateCompletedEventAttributes(); a != nil {
								if !redelivered || a.GetOutcome().GetSuccess() == nil {
									t.Fatal(a)
								}
								recovered[a.GetMeta().GetUpdateId()]++
							}
						}
					}
					if owner != "" && firstRun {
						if a := event.GetWorkflowExecutionStartedEventAttributes(); a != nil {
							if a.TaskQueue.GetName() != p.queue {
								t.Fatalf("unexpected start queue %v", a)
							}
							if id == parent {
								var input d.WorkerDeploymentWorkflowArgs
								must(sdk.PreferProtoDataConverter.FromPayloads(a.Input, &input))
								want := creator
								if a.Identity != "matching service" || a.WorkflowType.GetName() != wd.WorkerDeploymentWorkflowType || input.NamespaceName != p.namespace || input.NamespaceId != p.namespaceID || input.DeploymentName != name || input.GetState().GetCreateRequestId() != want || input.State.RoutingConfig != nil || len(input.State.Versions) != 0 {
									t.Fatalf("unexpected automatic start %v %v", a, &input)
								}
							}
						}
						if a := event.GetWorkflowTaskCompletedEventAttributes(); a != nil && a.Identity != identity {
							t.Fatalf("unexpected first workflow worker %s on %s", a.Identity, id)
						}
						if a := event.GetActivityTaskStartedEventAttributes(); a != nil && (a.Identity != identity || a.Attempt != 1) {
							t.Fatalf("unexpected registration activity %v", a)
						}
					}
					if event.GetWorkflowTaskFailedEventAttributes() != nil || event.GetActivityTaskFailedEventAttributes() != nil || event.GetSignalExternalWorkflowExecutionFailedEventAttributes() != nil {
						t.Fatal(event)
					}
					if a := event.GetWorkflowExecutionUpdateAcceptedEventAttributes(); fromPoll && a.GetAcceptedRequest().GetInput().GetName() == wd.RegisterWorkerInWorkerDeployment {
						request := a.AcceptedRequest
						var args d.RegisterWorkerInWorkerDeploymentArgs
						must(sdk.PreferProtoDataConverter.FromPayloads(request.Input.Args, &args))
						if owner != "" && (firstRun != (concurrent || args.TaskQueueName == families[0]) || request.Meta.Identity != "matching service") {
							t.Fatalf("unexpected registration origin %v", a)
						}
						want := fmt.Sprintf("%s%d-%d-%d", wd.AutoCreateRequestIDPrefix, farm.Fingerprint64([]byte(build)), farm.Fingerprint64([]byte(args.TaskQueueName)), e.TASK_QUEUE_TYPE_WORKFLOW)
						if id != parent || request.Meta.UpdateId != want || args.Version.GetDeploymentName() != name || args.Version.GetBuildId() != build || args.TaskQueueType != e.TASK_QUEUE_TYPE_WORKFLOW {
							t.Fatal(a)
						}
						accepted[args.TaskQueueName]++
					}
					if a := event.GetActivityTaskScheduledEventAttributes(); fromPoll && a.GetActivityType().GetName() == "RegisterWorkerInVersion" {
						var args d.RegisterWorkerInVersionArgs
						must(sdk.PreferProtoDataConverter.FromPayloads(a.Input, &args))
						if id != parent || args.Version != key || args.TaskQueueType != e.TASK_QUEUE_TYPE_WORKFLOW {
							t.Fatal(&args)
						}
						registrations[args.TaskQueueName]++
					}
					if a := event.GetActivityTaskScheduledEventAttributes(); a.GetActivityType().GetName() == "SyncDeploymentVersionUserData" {
						var req d.SyncDeploymentVersionUserDataRequest
						must(sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						rev := req.GetUpdateRoutingConfig().GetRevisionNumber()
						if rev > base && rev <= base+3 {
							if len(req.Sync) != batchSize {
								t.Fatal(&req)
							}
							for _, entry := range req.Sync {
								writes[rev] = append(writes[rev], entry.Name)
							}
							owners[event.EventId] = rev
						}
					}
					if done := event.GetActivityTaskCompletedEventAttributes(); done != nil {
						if rev, ok := owners[done.ScheduledEventId]; ok {
							want := rustScheduler
							if rev == base+2 {
								want = goScheduler
							}
							if done.Identity != want {
								t.Fatalf("revision %d unexpected writer %q", rev, done.Identity)
							}
							completed[rev]++
						}
					}
					if a := event.GetSignalExternalWorkflowExecutionInitiatedEventAttributes(); a != nil {
						if a.Header == nil || len(a.Header.Fields) != 0 {
							t.Fatal("external signal header", a)
						}
						signals[a.SignalName]++
					}
					if a := event.GetWorkflowExecutionContinuedAsNewEventAttributes(); a != nil {
						run = a.NewExecutionRunId
					}
				}
				replayer := worker.NewWorkflowReplayer()
				replayer.RegisterWorkflowWithOptions(evalDeployment, workflow.RegisterOptions{Name: wd.WorkerDeploymentWorkflowType})
				replayer.RegisterWorkflowWithOptions(evalDeploymentVersion, workflow.RegisterOptions{Name: wd.WorkerDeploymentVersionWorkflowType})
				must(replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), history))
				data, err := proto.Marshal(history)
				must(err)
				cmd := p.command("--replay")
				cmd.Stdin = bytes.NewReader(data)
				if output, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("Rust replay %s %d: %v %s", id, count, err, output)
				}
				must(os.WriteFile(fmt.Sprintf("%s/%s-%02d.pb", os.Getenv("RESULTS"), strings.ReplaceAll(id, ":", "_"), count), data, 0600))
				count++
			}
			t.Logf("dual replay %s %d closed histories", id, count)
		}
		if concurrent {
			if timeouts != 1 || !redelivered || len(recovered) != 2 || recovered[registrationID(families[0])] != 1 || recovered[registrationID(families[1])] != 1 {
				t.Fatal("incomplete recovery", timeouts, redelivered, recovered)
			}
			for id, original := range first {
				info, err := cli.DescribeWorkflowExecution(ctx, id, "")
				must(err)
				if info.WorkflowExecutionInfo.FirstRunId != original {
					t.Fatal("replaced chain", id)
				}
			}
			// Cross-check all persisted deployment runs with the two continuation chains,
			// including the open tails that are not replayed.
			await("visibility contains exactly both chains", func() bool {
				req := &ws.ListWorkflowExecutionsRequest{Namespace: p.namespace, PageSize: 50, Query: fmt.Sprintf("TemporalNamespaceDivision = '%s'", wd.WorkerDeploymentNamespaceDivision)}
				seen := map[string]bool{}
				for {
					page, err := cli.ListWorkflow(ctx, req)
					must(err)
					for _, entry := range page.Executions {
						run := entry.Execution.RunId
						if chain[run] != entry.Execution.WorkflowId || seen[run] {
							t.Fatalf("unexpected visibility execution %v", entry.Execution)
						}
						seen[run] = true
					}
					if len(page.NextPageToken) == 0 {
						break
					}
					req.NextPageToken = page.NextPageToken
				}
				return len(seen) == len(chain)
			})
			t.Log("recovered both updates once after one timeout with original parent and version chains")
		}
		if fromPoll && (len(accepted) != 2 || accepted["live-a"] != 1 || accepted["live-z"] != 1) {
			t.Fatal(accepted)
		}
		if fromPoll && (len(registrations) != 2 || registrations["live-a"] != 1 || registrations["live-z"] != 1) {
			t.Fatal(registrations)
		}
		for rev := base + 1; rev <= base+3; rev++ {
			if strings.Join(writes[rev], ",") != "live-a,live-z" || completed[rev] != 2/batchSize {
				t.Fatal(writes, completed)
			}
		}
		if signals["propagation-complete"] != wantSignals || signals["demote-version"] != 1 || signals["sync-version-summary"] != 1 {
			t.Fatal(signals)
		}
		t.Log("verified external signal headers", signals, writes)
	})
}
