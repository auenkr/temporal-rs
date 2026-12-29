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
	enums "go.temporal.io/api/enums/v1"
	op "go.temporal.io/api/operatorservice/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	admin "go.temporal.io/server/api/adminservice/v1"
	restore "go.temporal.io/server/service/worker/restorenamespace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func checkRestoreRouting(t *testing.T, ctx context.Context, sys, scoped client.Client, dial func(string) client.Client, side string, start func() *restoreHosts) {
	must := func(err error) { t.Helper(); require.NoError(t, err) }
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(err)
	defer conn.Close()
	adm := admin.NewAdminServiceClient(conn)
	dc := converter.GetDefaultDataConverter()
	names := []string{"evals-restore-target", "evals-restore-second", "evals-restore-excluded"}
	get := func(i int) *admin.GetNamespaceResponse {
		resp, err := adm.GetNamespace(ctx, &admin.GetNamespaceRequest{Attributes: &admin.GetNamespaceRequest_Namespace{Namespace: names[i]}})
		must(err)
		return resp
	}
	before := make([]*admin.GetNamespaceResponse, len(names))
	jobs := make([]restore.RestoreJobInput, len(names))
	counts := []int64{1, 3, 2}
	compete := os.Getenv("RESTORE_CASE") == "compete"
	var seeds [2]map[string]string
	shared := os.Getenv("RESTORE_CASE") == "shared" || compete
	barrierDiscovery := os.Getenv("RESTORE_CASE") == "discovery"
	startupOverlap := os.Getenv("RESTORE_CASE") == "startup-overlap"
	discovery := barrierDiscovery || os.Getenv("RESTORE_PATH") == "startup-discovery"
	overlap := os.Getenv("RESTORE_CASE") == "overlap" || shared || barrierDiscovery || startupOverlap
	if startupOverlap {
		require.True(t, discovery)
		require.Equal(t, cluster.Rust, side)
	}
	var hosts *restoreHosts
	if overlap {
		counts = []int64{3, 5, 2}
	}
	for i, name := range names {
		if discovery && i == 1 {
			if side == cluster.Go {
				must(os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "target.id"), []byte(jobs[0].NamespaceID), 0600))
			}
			hosts = start()
			for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
				require.Eventually(t, func() bool {
					response, err := scoped.WorkflowService().DescribeTaskQueue(ctx, &wf.DescribeTaskQueueRequest{
						Namespace: "evals-restore-control", TaskQueue: &tq.TaskQueue{Name: "default-worker-tq"}, TaskQueueType: kind,
					})
					return err == nil && len(response.Pollers) == 1 && hosts.pids[response.Pollers[0].Identity] > 0
				}, 40*time.Second, 200*time.Millisecond)
			}
			_, err := adm.GetNamespace(ctx, &admin.GetNamespaceRequest{Attributes: &admin.GetNamespaceRequest_Namespace{Namespace: name}})
			require.Equal(t, codes.NotFound, status.Code(err), "late target must be absent while polling: %v", err)
			t.Logf("workflow and activity pollers=%v before registration of %s", hosts.pids, name)
		}
		dest := dial(name)
		defer dest.Close()
		for n := range counts[i] {
			// Deliberately reuse workflow IDs across namespaces.
			seed, err := dest.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: fmt.Sprintf("shared-%d", n), TaskQueue: "unpolled"}, "target")
			must(err)
			if i < 2 {
				if seeds[i] == nil {
					seeds[i] = map[string]string{}
				}
				seeds[i][seed.GetRunID()] = seed.GetID()
			}
		}
		require.Eventually(t, func() bool {
			r, err := dest.CountWorkflow(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: name})
			return err == nil && r.Count == counts[i]
		}, 30*time.Second, 200*time.Millisecond)
		_, err := op.NewOperatorServiceClient(conn).RestoreNamespace(ctx, &op.RestoreNamespaceRequest{Namespace: name})
		must(err)
		before[i] = get(i)
		b := before[i]
		require.Equal(t, enums.NAMESPACE_RESTORE_STATE_RUNNING, b.GetRestoreInfo().GetState())
		require.NotEmpty(t, b.RestoreInfo.RestoreId)
		original := restore.WorkflowID(b.Info.Id, b.RestoreInfo.RestoreId)
		events := sys.GetWorkflowHistory(ctx, original, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		e, err := events.Next()
		must(err)
		must(dc.FromPayloads(e.GetWorkflowExecutionStartedEventAttributes().Input, &jobs[i]))
		require.Equal(t, restore.RestoreJobInput{NamespaceID: b.Info.Id, RestoreID: b.RestoreInfo.RestoreId, RestoreVersion: b.ConfigVersion}, jobs[i])
	}
	if side == cluster.Go && !discovery {
		for i, file := range []string{"target.id", "second.id"} {
			must(os.WriteFile(filepath.Join(os.Getenv("RESULTS"), file), []byte(jobs[i].NamespaceID), 0600))
		}
	}
	if !discovery {
		hosts = start()
	}
	unchanged := func(i int) {
		now := get(i)
		require.True(t, proto.Equal(before[i].RestoreInfo, now.RestoreInfo))
		require.Equal(t, before[i].ConfigVersion, now.ConfigVersion)
	}
	submit := func(id string, job restore.RestoreJobInput) client.WorkflowRun {
		run, err := scoped.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "default-worker-tq"}, restore.WorkflowName, job)
		must(err)
		return run
	}
	var checkpoints [2]restore.RefreshHeartbeat
	verify := func(run client.WorkflowRun, job restore.RestoreJobInput, failure string, i int) {
		var result restore.RefreshStats
		err := run.Get(ctx, &result)
		want := []string{restore.RefreshExecutionsActivityName}
		if failure != "" {
			require.Error(t, err)
		} else {
			must(err)
			want = append(want, restore.CompleteRestoreActivityName)
			require.False(t, result.RefreshStartTime.IsZero())
			require.Equal(t, restore.RefreshStats{TotalEstimate: counts[i], ProcessedCount: counts[i], RefreshStartTime: result.RefreshStartTime}, result)
			if overlap {
				require.Equal(t, checkpoints[i].RefreshStartTime, result.RefreshStartTime)
			}
			desc, err := scoped.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
			must(err)
			var memo restore.RefreshStats
			must(dc.FromPayload(desc.WorkflowExecutionInfo.Memo.Fields[restore.StatsMemoKey], &memo))
			require.Equal(t, result, memo)
		}
		events := scoped.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var activities, owners []string
		started, completed, failed := 0, 0, 0
		for events.HasNext() {
			e, err := events.Next()
			must(err)
			require.Nil(t, e.GetWorkflowTaskFailedEventAttributes())
			if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
				require.Contains(t, hosts.pids, a.Identity)
			}
			if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
				require.Equal(t, "default-worker-tq", a.TaskQueue.Name)
				var got restore.RestoreJobInput
				must(dc.FromPayloads(a.Input, &got))
				require.Equal(t, job, got)
				activities = append(activities, a.ActivityType.Name)
			}
			if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
				require.Contains(t, hosts.pids, a.Identity)
				require.Equal(t, int32(1), a.Attempt)
				owners = append(owners, a.Identity)
				if overlap && failure == "" && started == 0 {
					require.Equal(t, hosts.refresh[i], a.Identity)
				}
				started++
			}
			if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
				info := a.Failure.GetApplicationFailureInfo()
				require.Equal(t, failure, info.GetType())
				require.True(t, info.GetNonRetryable())
				failed++
			}
			if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
				require.Equal(t, owners[completed], a.Identity)
				completed++
			}
		}
		require.Equal(t, want, activities)
		require.Equal(t, len(want), started)
		require.Equal(t, started, failed+completed)
		require.Equal(t, failure != "", failed == 1)
		t.Logf("activity owners=%v case=%s failure=%q processed=%d", owners, run.GetID(), failure, result.ProcessedCount)
	}
	if discovery {
		missing := jobs[1]
		missing.NamespaceID = "bc9b066a-f1a7-4770-ab57-c8f326edc890"
		verify(submit("missing-target", missing), missing, "NamespaceRestoreStopped", 1)
		if side == cluster.Rust {
			verify(submit("excluded-before-binding", jobs[2]), jobs[2], "InvalidArgument", 2)
		}
		for j := range jobs {
			unchanged(j)
		}
	}
	for i := range 2 {
		crossed := jobs[i]
		crossed.RestoreID = jobs[1-i].RestoreID
		verify(submit(fmt.Sprintf("crossed-%d", i), crossed), crossed, "NamespaceRestoreStopped", i)
		for j := range jobs {
			unchanged(j)
		}
	}
	if side == cluster.Rust {
		verify(submit("excluded", jobs[2]), jobs[2], "InvalidArgument", 2)
		for j := range jobs {
			unchanged(j)
		}
	}
	var runs [2]client.WorkflowRun
	var advance func(int)
	if overlap {
		for i := range runs {
			runs[i] = submit(names[i], jobs[i])
		}
		checkpoints, advance = restoreOverlap(t, ctx, hosts, runs, counts)
		if startupOverlap {
			// Both page gates remain closed until advance rechecks the SQL snapshot.
			verify(submit("excluded-in-flight", jobs[2]), jobs[2], "InvalidArgument", 2)
			for i := range runs {
				crossed := jobs[i]
				crossed.RestoreID = jobs[1-i].RestoreID
				verify(submit(fmt.Sprintf("crossed-in-flight-%d", i), crossed), crossed, "NamespaceRestoreStopped", i)
			}
		}
		if compete {
			for i, run := range runs {
				again, err := scoped.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: run.GetID(), TaskQueue: "default-worker-tq", WorkflowIDConflictPolicy: enums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING}, restore.WorkflowName, jobs[i])
				must(err)
				require.Equal(t, run.GetRunID(), again.GetRunID())
				t.Logf("duplicate submission retained run=%s", again.GetRunID())
			}
		} else if shared {
			checkSharedRestoreQueue(t, ctx, scoped, hosts, 0)
		}
		for j := range jobs {
			unchanged(j)
		}
	}
	for _, i := range []int{1, 0} {
		if overlap {
			advance(i)
		} else {
			runs[i] = submit(names[i], jobs[i])
		}
		verify(runs[i], jobs[i], "", i)
		if i == 1 {
			if startupOverlap {
				verify(submit("excluded-after-second", jobs[2]), jobs[2], "InvalidArgument", 2)
			}
			unchanged(0)
			if compete {
				checkSharedRestoreQueue(t, ctx, scoped, hosts, 0)
			}
		}
		unchanged(2)
		after := get(i)
		require.Equal(t, jobs[i].RestoreID, after.GetRestoreInfo().GetRestoreId())
		require.Equal(t, enums.NAMESPACE_RESTORE_STATE_COMPLETED, after.RestoreInfo.State)
		require.NotNil(t, after.RestoreInfo.CloseTime)
		require.Greater(t, after.ConfigVersion, before[i].ConfigVersion)
	}
	if overlap {
		advance(-1)
	}
	if startupOverlap {
		verify(submit("excluded-after-drain", jobs[2]), jobs[2], "InvalidArgument", 2)
		unchanged(2)
	}
	if compete {
		for round := 1; round <= 16 && !hosts.ready(); round++ {
			checkSharedRestoreQueue(t, ctx, scoped, hosts, round)
		}
		require.True(t, hosts.ready(), "DLQ ownership %v", hosts.seen)
		hosts.ledger(t, seeds)
	}
	for _, job := range jobs {
		id := restore.WorkflowID(job.NamespaceID, job.RestoreID)
		h := sys.GetWorkflowHistory(ctx, id, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for _, kind := range []enums.EventType{enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED} {
			e, err := h.Next()
			must(err)
			require.Equal(t, kind, e.EventType)
		}
		require.False(t, h.HasNext())
		must(sys.TerminateWorkflow(ctx, id, "", "end scoped routing test"))
	}
}
