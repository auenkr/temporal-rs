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
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	admin "go.temporal.io/server/api/adminservice/v1"
	restore "go.temporal.io/server/service/worker/restorenamespace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func checkRestoreRouting(t *testing.T, ctx context.Context, sys, scoped client.Client, dial func(string) client.Client, side string, start func() string) {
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
	shared := os.Getenv("RESTORE_CASE") == "shared"
	overlap := os.Getenv("RESTORE_CASE") == "overlap" || shared
	if overlap {
		counts = []int64{3, 5, 2}
	}
	for i, name := range names {
		dest := dial(name)
		defer dest.Close()
		for n := range counts[i] {
			// Deliberately reuse workflow IDs across namespaces.
			_, err := dest.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: fmt.Sprintf("shared-%d", n), TaskQueue: "unpolled"}, "target")
			must(err)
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
	if side == cluster.Go {
		for i, file := range []string{"target.id", "second.id"} {
			must(os.WriteFile(filepath.Join(os.Getenv("RESULTS"), file), []byte(jobs[i].NamespaceID), 0600))
		}
	}
	owner := start()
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
		var activities []string
		started, completed, failed := 0, 0, 0
		for events.HasNext() {
			e, err := events.Next()
			must(err)
			require.Nil(t, e.GetWorkflowTaskFailedEventAttributes())
			if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
				require.Equal(t, owner, a.Identity)
			}
			if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
				require.Equal(t, "default-worker-tq", a.TaskQueue.Name)
				var got restore.RestoreJobInput
				must(dc.FromPayloads(a.Input, &got))
				require.Equal(t, job, got)
				activities = append(activities, a.ActivityType.Name)
			}
			if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
				require.Equal(t, owner, a.Identity)
				require.Equal(t, int32(1), a.Attempt)
				started++
			}
			if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
				info := a.Failure.GetApplicationFailureInfo()
				require.Equal(t, failure, info.GetType())
				require.True(t, info.GetNonRetryable())
				failed++
			}
			if e.GetActivityTaskCompletedEventAttributes() != nil {
				completed++
			}
		}
		require.Equal(t, want, activities)
		require.Equal(t, len(want), started)
		require.Equal(t, started, failed+completed)
		require.Equal(t, failure != "", failed == 1)
		t.Logf("owner=%s case=%s failure=%q processed=%d", owner, run.GetID(), failure, result.ProcessedCount)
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
		checkpoints, advance = restoreOverlap(t, ctx, owner, runs, counts)
		if shared {
			checkSharedRestoreQueue(t, ctx, scoped, owner)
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
			unchanged(0)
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
