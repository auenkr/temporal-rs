package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/stretchr/testify/require"
	e "go.temporal.io/api/enums/v1"
	h "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	d "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/sdk"
	wd "go.temporal.io/server/service/worker/workerdeployment"
	"google.golang.org/protobuf/proto"
)

func heldRamp(ctx workflow.Context) error {
	return workflow.Sleep(ctx, time.Hour)
}

func checkDemotion(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, services map[string]string, ns, parent, version string, first map[string]string, state func() *d.WorkerDeploymentLocalState, check func(string, e.WorkerDeploymentVersionStatus, int64), poll func(string, string) worker.Worker, queues matching.MatchingServiceClient, nsID string) {
	t.Helper()
	const key = "provider.build"
	const nextKey = "provider.next"
	replace := os.Getenv("DEPLOYMENT_REPLACE_RAMP") == "1"
	versioned := os.Getenv("DEPLOYMENT_VERSIONED_CURRENT") == "1"
	schedule := os.Getenv("DEPLOYMENT_ACK_SCHEDULE")
	equal := schedule == "serial" || schedule == "collision"
	if equal {
		require.True(t, versioned && replace)
	}
	currentKey, revision := "__unversioned__", int64(2)
	currentID := wd.GenerateVersionWorkflowID("provider", "current")
	ids := []string{parent, version}
	nextID := wd.GenerateVersionWorkflowID("provider", "next")
	families := []string{"provider-a", "provider-z"}
	oldQueues := append([]string(nil), families...)
	builds := []string{}
	if replace {
		builds = append(builds, "next")
	}
	if versioned {
		builds = append(builds, "current")
		currentKey, revision = "provider.current", 3
		// Exercise a second propagation batch on the outgoing version. With
		// identical batches both acknowledgements can race parent closure.
		for i := 0; !equal && i < 24; i++ {
			q := fmt.Sprintf("old-only-%02d", i)
			u, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
				WorkflowID: parent, UpdateName: wd.RegisterWorkerInWorkerDeployment, WaitForStage: client.WorkflowUpdateStageCompleted,
				Args: []any{&d.RegisterWorkerInWorkerDeploymentArgs{
					Version:       &d.WorkerDeploymentVersion{DeploymentName: "provider", BuildId: "build"},
					TaskQueueName: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW, MaxTaskQueues: 100,
				}},
			})
			require.NoError(t, err)
			require.NoError(t, u.Get(ctx, nil))
			oldQueues = append(oldQueues, q)
		}
	}
	for _, build := range builds {
		for _, q := range families {
			defer poll(q, build).Stop()
			require.Eventually(t, func() bool {
				r, err := queues.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: nsID, TaskQueue: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
				stored := r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()["provider"]
				return err == nil && stored.GetVersions()[build].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE
			}, 45*time.Second, time.Second)
		}
		id := wd.GenerateVersionWorkflowID("provider", build)
		first[id] = stateFirstRun(t, ctx, c, id)
		ids = append(ids, id)
	}
	identity := func() string {
		host, err := os.Hostname()
		require.NoError(t, err)
		if services["worker"] == cluster.Rust {
			host = fmt.Sprintf("rust-worker-%d", servers.PIDs()["worker"])
		}
		return "temporal-system@" + host + "@" + ns
	}
	swap := func() {
		before := servers.PIDs()
		require.NoError(t, servers.StopService("worker"))
		if services["worker"] == cluster.Go {
			services["worker"] = cluster.Rust
		} else {
			services["worker"] = cluster.Go
		}
		require.NoError(t, servers.StartService(ctx, "worker"))
		after := servers.PIDs()
		require.NotEqual(t, before["worker"], after["worker"])
		for _, service := range []string{"frontend", "matching", "history"} {
			require.Equal(t, before[service], after[service])
		}
		path, err := verifiedExecutable(after["worker"], services["worker"])
		require.NoError(t, err)
		for _, id := range ids {
			require.Equal(t, first[id], stateFirstRun(t, ctx, c, id))
		}
		t.Logf("takeover pid=%d binary=%s identity=%s", after["worker"], path, identity())
	}
	set := func(next, previous string) {
		before := state()
		if replace && next != "provider.current" {
			percentage := float32(25)
			if next == nextKey {
				percentage = 50
			}
			handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
				WorkflowID: parent, UpdateName: wd.SetRampingVersion, WaitForStage: client.WorkflowUpdateStageCompleted,
				Args: []any{&d.SetRampingVersionArgs{Version: next, Percentage: percentage, Identity: "operator", ConflictToken: before.ConflictToken}},
			})
			require.NoError(t, err)
			var out d.SetRampingVersionResponse
			require.NoError(t, handle.Get(ctx, &out))
			require.Equal(t, previous, out.PreviousVersion)
			require.Equal(t, before.RoutingConfig.RampingVersionPercentage, out.PreviousPercentage)
			require.NotEqual(t, before.ConflictToken, out.ConflictToken)
			require.Equal(t, out.ConflictToken, state().ConflictToken)
			return
		}
		handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
			WorkflowID: parent, UpdateName: wd.SetCurrentVersion, WaitForStage: client.WorkflowUpdateStageCompleted,
			Args: []any{&d.SetCurrentVersionArgs{Version: next, Identity: "operator", ConflictToken: before.ConflictToken}},
		})
		require.NoError(t, err)
		var out d.SetCurrentVersionResponse
		require.NoError(t, handle.Get(ctx, &out))
		require.Equal(t, previous, out.PreviousVersion)
		require.NotEqual(t, before.ConflictToken, out.ConflictToken)
		require.Equal(t, out.ConflictToken, state().ConflictToken)
	}
	var protected *d.WorkerDeploymentVersionSummary
	settled := func(current string, status e.WorkerDeploymentVersionStatus, rev int64) {
		for _, q := range families {
			check(q, status, rev)
			if replace {
				build, pct := "build", float32(25)
				if rev == revision {
					build, pct = "next", 50
				}
				require.Eventually(t, func() bool {
					r, err := queues.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: nsID, TaskQueue: q, TaskQueueType: e.TASK_QUEUE_TYPE_WORKFLOW})
					stored := r.GetUserData().GetData().GetPerType()[int32(e.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()["provider"]
					rc := stored.GetRoutingConfig()
					if versioned && (rc.GetCurrentDeploymentVersion().GetBuildId() != "current" ||
						stored.GetVersions()["current"].GetStatus() != e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT) {
						return false
					}
					return err == nil && rc.GetRevisionNumber() == rev && rc.GetRampingDeploymentVersion().GetBuildId() == build &&
						rc.GetRampingVersionPercentage() == pct && stored.GetVersions()[build].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING &&
						stored.GetVersions()["build"].GetStatus() == status
				}, 30*time.Second, time.Second)
			}
		}
		require.Eventually(t, func() bool {
			s := state()
			if versioned && !proto.Equal(protected, s.Versions[currentKey]) {
				return false
			}
			if replace && rev == revision {
				old := s.Versions[key]
				if s.RoutingConfig.RampingVersion != nextKey || s.RoutingConfig.RampingVersionPercentage != 50 ||
					s.Versions[nextKey].GetStatus() != e.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING || old.GetRampingSinceTime() != nil ||
					old.GetLastDeactivationTime() == nil || !proto.Equal(old.GetLastDeactivationTime(), s.RoutingConfig.RampingVersionChangedTime) {
					return false
				}
			}
			return s.RoutingConfig.CurrentVersion == current && s.RoutingConfig.RevisionNumber == rev &&
				s.Versions[key].GetStatus() == status && len(s.PropagatingRevisions) == 0
		}, 30*time.Second, time.Second)
	}
	var pinned client.WorkflowRun
	visible := func(build string, count int64) {
		require.Eventually(t, func() bool {
			r, err := c.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
				Namespace: ns, Query: "TemporalWorkerDeploymentVersion = 'provider:" + build + "' AND TemporalWorkflowVersioningBehavior = 'Pinned' AND ExecutionStatus = 'Running'",
			})
			return err == nil && r.Count == count
		}, 30*time.Second, time.Second)
	}
	var heldCurrent client.WorkflowRun
	if versioned {
		set(currentKey, "__unversioned__")
		require.Eventually(t, func() bool {
			s := state()
			return s.Versions[currentKey].GetStatus() == e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT && len(s.PropagatingRevisions) == 0
		}, 30*time.Second, time.Second)
		protected = state().Versions[currentKey]
		var err error
		heldCurrent, err = c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: "held-current-ramp", TaskQueue: families[1],
			VersioningOverride: &client.PinnedVersioningOverride{Version: worker.WorkerDeploymentVersion{DeploymentName: "provider", BuildID: "current"}},
		}, heldRamp)
		require.NoError(t, err)
		visible("current", 1)
	}
	if replace {
		set(key, "")
		settled(currentKey, e.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING, revision-1)
		var err error
		pinned, err = c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: "held-ramp", TaskQueue: families[0],
			VersioningOverride: &client.PinnedVersioningOverride{Version: worker.WorkerDeploymentVersion{DeploymentName: "provider", BuildID: "build"}},
		}, heldRamp)
		require.NoError(t, err)
		visible("build", 1)
	} else {
		set(key, "__unversioned__")
		settled(key, e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, 1)
	}
	swap()
	owner := identity()
	if replace {
		set(nextKey, key)
	} else {
		set("__unversioned__", key)
	}
	settled(currentKey, e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, revision)
	if versioned {
		before := state()
		for _, active := range []string{currentKey, nextKey} {
			u, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
				WorkflowID: parent, UpdateName: wd.DeleteVersion, WaitForStage: client.WorkflowUpdateStageCompleted,
				Args: []any{&d.DeleteVersionArgs{Identity: "operator", Version: active}},
			})
			if err == nil {
				err = u.Get(ctx, nil)
			}
			require.ErrorContains(t, err, "current or ramping")
		}
		require.True(t, proto.Equal(before, state()))
		t.Log("verified deletion refused for current and replacement")
	}
	if replace {
		firstCheck := naturalDrain(t, ctx, c, version, swap, e.VERSION_DRAINAGE_STATUS_DRAINING)
		require.Equal(t, identity(), firstCheck)
		require.NotEqual(t, owner, firstCheck)
		visible("build", 1)
		require.Eventually(t, func() bool {
			info := state().Versions[key].GetDrainageInfo()
			return info.GetLastCheckedTime() != nil && !proto.Equal(info.GetLastCheckedTime(), info.GetLastChangedTime())
		}, 30*time.Second, time.Second)
		settled(currentKey, e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, revision)
		require.NoError(t, c.TerminateWorkflow(ctx, pinned.GetID(), pinned.GetRunID(), "release old ramp"))
		visible("build", 0)
	}
	drainer := naturalDrain(t, ctx, c, version, swap, e.VERSION_DRAINAGE_STATUS_DRAINED)
	require.Equal(t, identity(), drainer)
	if !replace {
		require.NotEqual(t, owner, drainer)
	}
	settled(currentKey, e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED, revision)
	if versioned {
		visible("current", 1)
		for _, q := range oldQueues[len(families):] {
			check(q, e.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED, revision)
		}
		desc, err := c.DescribeWorkflowExecution(ctx, heldCurrent.GetID(), heldCurrent.GetRunID())
		require.NoError(t, err)
		require.Equal(t, e.WORKFLOW_EXECUTION_STATUS_RUNNING, desc.WorkflowExecutionInfo.Status)
		require.NoError(t, c.TerminateWorkflow(ctx, heldCurrent.GetID(), heldCurrent.GetRunID(), "end control"))
	}

	// Follow both continue-as-new chains. Replay the sender and receiver with
	// the flag off so the recorded decision must control the command stream.
	var sent, received int
	var writes, acks, checked []string
	var currentQueues []string
	var propagated []string
	var promotions int
	var ackRuns, collisions int
	var signal d.DemoteVersionSignalArgs
	for index, id := range ids {
		for cursor := first[id]; cursor != ""; {
			it := c.GetWorkflowHistory(ctx, id, cursor, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var history h.History
			var ackEvents []int64
			var rejection *h.HistoryEvent
			fileIndex := index
			var capture bool
			var write, activation, queueCheck int64
			var eligible bool
			var activated bool
			tasks := map[int64]string{}
			cursor = ""
			for it.HasNext() {
				event, err := it.Next()
				require.NoError(t, err)
				history.Events = append(history.Events, event)
				require.Nil(t, event.GetWorkflowTaskTimedOutEventAttributes())
				if failure := event.GetWorkflowTaskFailedEventAttributes(); failure != nil && schedule == "collision" && id == parent {
					require.Equal(t, e.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND, failure.Cause)
					require.Equal(t, owner, failure.Identity)
					require.Nil(t, rejection)
					require.Len(t, ackEvents, 1)
					rejection = event
					collisions++
				} else if failure != nil {
					for it.HasNext() {
						next, err := it.Next()
						require.NoError(t, err)
						history.Events = append(history.Events, next)
					}
					for _, item := range history.Events {
						t.Logf("%s event=%d type=%s signal=%s", id, item.EventId, item.EventType, item.GetWorkflowExecutionSignaledEventAttributes().GetSignalName())
					}
					data, err := proto.Marshal(&history)
					require.NoError(t, err)
					require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "failed-task.pb"), data, 0600))
					t.Fatalf("workflow task failed on %s: %v", id, failure)
				}
				require.Nil(t, event.GetActivityTaskFailedEventAttributes())
				require.Nil(t, event.GetSignalExternalWorkflowExecutionFailedEventAttributes())
				if a := event.GetWorkflowExecutionContinuedAsNewEventAttributes(); a != nil {
					cursor = a.NewExecutionRunId
				}
				if a := event.GetWorkflowTaskCompletedEventAttributes(); a != nil {
					tasks[event.EventId] = a.Identity
				}
				if a := event.GetSignalExternalWorkflowExecutionInitiatedEventAttributes(); a != nil && a.SignalName == wd.DemoteVersionSignalName {
					require.Equal(t, parent, id)
					require.Equal(t, version, a.WorkflowExecution.WorkflowId)
					require.Equal(t, owner, tasks[a.WorkflowTaskCompletedEventId])
					require.NotNil(t, a.Header)
					require.Empty(t, a.Header.Fields)
					require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &signal))
					require.Equal(t, revision, signal.RoutingConfig.RevisionNumber)
					require.Equal(t, currentKey, signal.RoutingConfig.CurrentVersion)
					if replace {
						require.True(t, activated)
						require.Equal(t, nextKey, signal.RoutingConfig.RampingVersion)
						require.Equal(t, float32(50), signal.RoutingConfig.RampingVersionPercentage)
					}
					sent++
					capture = true
				}
				if a := event.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
					switch a.SignalName {
					case wd.DemoteVersionSignalName:
						require.Equal(t, version, id)
						var got d.DemoteVersionSignalArgs
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &got))
						require.True(t, proto.Equal(&signal, &got))
						received++
						capture = true
					case "propagation-complete":
						var done d.PropagationCompletionInfo
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &done))
						if done.RevisionNumber == revision {
							require.Equal(t, parent, id)
							acks = append(acks, done.BuildId)
							ackEvents = append(ackEvents, event.EventId)
						}
					}
				}
				if a := event.GetActivityTaskScheduledEventAttributes(); a != nil {
					switch a.ActivityType.Name {
					case "IsVersionMissingTaskQueues":
						require.True(t, versioned)
						var req d.IsVersionMissingTaskQueuesArgs
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						require.Equal(t, currentKey, req.PrevCurrentVersion)
						checked = append(checked, req.NewCurrentVersion)
						queueCheck = event.EventId
						eligible = false
					case "SyncWorkerDeploymentVersion":
						var req d.SyncVersionStateActivityArgs
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						if versioned && req.Version != currentKey {
							require.True(t, eligible)
						}
						if replace && req.GetUpdateArgs().GetRoutingConfig().GetRevisionNumber() == revision {
							require.Equal(t, nextKey, req.Version)
							require.Zero(t, activation)
							activation = event.EventId
						} else {
							if versioned && req.Version == currentKey {
								require.Equal(t, int64(1), req.GetUpdateArgs().GetRoutingConfig().GetRevisionNumber())
							} else {
								require.Equal(t, revision-1, req.GetUpdateArgs().GetRoutingConfig().GetRevisionNumber())
							}
						}
					case "SyncDeploymentVersionUserData":
						var req d.SyncDeploymentVersionUserDataRequest
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Input, &req))
						if versioned && id == currentID {
							if req.GetUpdateRoutingConfig().GetRevisionNumber() == 0 {
								require.Len(t, req.Sync, 1)
								require.Equal(t, e.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE, req.GetUpsertVersionData().GetStatus())
								currentQueues = append(currentQueues, req.Sync[0].Name)
							} else {
								require.Equal(t, int64(1), req.GetUpdateRoutingConfig().GetRevisionNumber())
								require.Equal(t, e.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, req.GetUpsertVersionData().GetStatus())
								require.Len(t, req.Sync, 2)
								promotions++
								capture = true
							}
						}
						if req.GetUpdateRoutingConfig().GetRevisionNumber() == revision {
							if replace && id == nextID {
								capture = true
							} else {
								require.True(t, capture)
								require.Equal(t, version, id)
							}
							require.True(t, proto.Equal(signal.RoutingConfig, req.UpdateRoutingConfig))
							require.Equal(t, owner, tasks[a.WorkflowTaskCompletedEventId])
							if id == version {
								for _, entry := range req.Sync {
									propagated = append(propagated, entry.Name)
								}
							} else {
								require.Len(t, req.Sync, 2)
							}
							write = event.EventId
						}
					}
				}
				if a := event.GetActivityTaskCompletedEventAttributes(); a != nil {
					if a.ScheduledEventId == queueCheck {
						var result d.IsVersionMissingTaskQueuesResult
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(a.Result, &result))
						require.False(t, result.IsMissingTaskQueues)
						eligible = true
					}
					if a.ScheduledEventId == activation {
						require.Equal(t, owner, a.Identity)
						activated = true
					}
					if a.ScheduledEventId == write {
						require.Equal(t, owner, a.Identity)
						writes = append(writes, id)
					}
				}
			}
			if equal && len(ackEvents) > 0 {
				require.False(t, capture, "acknowledgements must follow the replacement run")
				fileIndex = 4 + ackRuns
				ackRuns++
				capture = true
				last := history.Events[len(history.Events)-1]
				can := last.GetWorkflowExecutionContinuedAsNewEventAttributes()
				require.NotNil(t, can)
				var carried d.WorkerDeploymentWorkflowArgs
				require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(can.Input, &carried))
				require.Equal(t, currentKey, carried.State.RoutingConfig.CurrentVersion)
				require.Equal(t, nextKey, carried.State.RoutingConfig.RampingVersion)
				require.Equal(t, revision, carried.State.RoutingConfig.RevisionNumber)
				require.Equal(t, float32(50), carried.State.RoutingConfig.RampingVersionPercentage)
				if schedule == "collision" {
					require.Len(t, ackEvents, 2)
					require.NotNil(t, rejection)
					require.Less(t, ackEvents[0], rejection.GetWorkflowTaskFailedEventAttributes().StartedEventId)
					require.Equal(t, rejection.EventId+1, ackEvents[1])
					recovered := 0
					for _, item := range history.Events {
						if a := item.GetWorkflowTaskCompletedEventAttributes(); a != nil && item.EventId > ackEvents[1] {
							require.Equal(t, owner, a.Identity)
							recovered++
						}
					}
					require.Equal(t, 1, recovered)
					t.Logf("buffered acknowledgement sequence first=%d rejection=%d second=%d close=%d owner=%s", ackEvents[0], rejection.EventId, ackEvents[1], last.EventId, owner)
				} else {
					require.Len(t, ackEvents, 1)
				}
				if len(acks) == 1 {
					require.Len(t, carried.State.PropagatingRevisions, 1)
					require.Equal(t, []int64{revision}, carried.State.PropagatingRevisions["build"].GetRevisionNumbers())
				} else {
					require.Empty(t, carried.State.PropagatingRevisions)
				}
			}
			if !capture {
				continue
			}
			require.NotEmpty(t, cursor)
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(evictionParent, workflow.RegisterOptions{Name: wd.WorkerDeploymentWorkflowType})
			replayer.RegisterWorkflowWithOptions(demotionVersion, workflow.RegisterOptions{Name: wd.WorkerDeploymentVersionWorkflowType})
			data, err := proto.Marshal(&history)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("demotion-%d.pb", fileIndex)), data, 0600))
			require.NoError(t, replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), &history))
		}
	}
	require.Equal(t, []int{1, 1}, []int{sent, received})
	require.ElementsMatch(t, oldQueues, propagated)
	targets := ids[1:]
	if versioned {
		targets = []string{version, version, nextID}
		if equal {
			targets = []string{version, nextID}
			require.Equal(t, []string{"next", "build"}, acks)
			if schedule == "collision" {
				require.Equal(t, 1, collisions)
				require.Equal(t, 1, ackRuns)
			} else {
				require.Zero(t, collisions)
				require.Equal(t, 2, ackRuns)
			}
			t.Logf("verified equal acknowledgements schedule=%s failures=%d runs=%d", schedule, collisions, ackRuns)
		}
		require.ElementsMatch(t, families, currentQueues)
		require.Equal(t, 1, promotions)
		require.Equal(t, []string{key, nextKey}, checked)
		t.Log("verified current protected=true pinned=1 queue-checks=2")
	}
	require.ElementsMatch(t, targets, writes)
	want := []string{"build"}
	if replace {
		want = append(want, "next")
	}
	require.ElementsMatch(t, want, acks)
	if replace {
		t.Logf("verified replacement ramp=25->50 writes=%d acknowledgements=2 pinned=1->0", len(writes))
	}
	t.Logf("verified demotion signal=1 received=1 revision=%d drained=true writer=%s drainer=%s", revision, owner, drainer)
}

func demotionVersion(ctx workflow.Context, args *d.WorkerDeploymentVersionWorkflowArgs) error {
	interval := func() time.Duration { return 3 * time.Minute }
	return wd.VersionWorkflow(ctx, func() wd.DeploymentWorkflowVersion {
		return wd.VersionDataRevisionNumber
	}, interval, interval, args)
}
