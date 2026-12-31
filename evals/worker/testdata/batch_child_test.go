package main

import (
	"context"
	"fmt"
	"os"
	"sort"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	batchpb "go.temporal.io/api/batch/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	batchspb "go.temporal.io/server/api/batch/v1"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/service/worker/batcher"
	"google.golang.org/grpc/codes"
)

const childSelector = `WorkflowId IN ('first','second')`

const childQueue = "eval-batch-child-v1"

type childMember struct{ ID, Run string }

func receiptWait(ctx workflow.Context) error {
	ctx.Done().Receive(ctx, nil)
	return ctx.Err()
}

func childCoordinator(ctx workflow.Context, input *batchspb.BatchOperationInput) (batcher.HeartBeatDetails, error) {
	var result batcher.HeartBeatDetails
	req := input.Request
	if req.GetCancellationOperation() == nil || req.JobId != "eval-job" {
		return result, fmt.Errorf("unexpected batch")
	}
	var members []childMember
	for _, x := range req.TargetExecutions {
		members = append(members, childMember{x.BusinessId, x.RunId})
	}
	if req.VisibilityQuery != "" {
		if len(members) != 0 || req.VisibilityQuery != childSelector {
			return result, fmt.Errorf("unexpected selector")
		}
		// Persist the selected run pairs as an activity result before any cancellation.
		opts := workflow.ActivityOptions{ScheduleToCloseTimeout: 30 * time.Second}
		if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), "selectMembers", req.VisibilityQuery).Get(ctx, &members); err != nil {
			return result, err
		}
	}
	if len(members) != 2 {
		return result, fmt.Errorf("expected two members, got %v", members)
	}
	opts := workflow.ChildWorkflowOptions{WorkflowID: "eval-child", TaskQueue: childQueue, ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_TERMINATE}
	child := workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, opts), "eval-cancel-v1", members)
	var execution workflow.Execution
	if err := child.GetChildWorkflowExecution().Get(ctx, &execution); err != nil {
		return result, err
	}
	reportOptions := workflow.ActivityOptions{StartToCloseTimeout: time.Minute, HeartbeatTimeout: 15 * time.Second}
	if req.Reason == "replacement probe" {
		reportOptions = workflow.ActivityOptions{StartToCloseTimeout: 3 * time.Minute, HeartbeatTimeout: 2 * time.Minute}
	}
	progress := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, reportOptions), "reportProgress", members, execution.RunID)
	err := child.Get(ctx, &result.SuccessCount)
	if err != nil {
		return result, err
	}
	if err := progress.Get(ctx, nil); err != nil {
		return result, err
	}
	result.TotalEstimate = int64(len(members))
	return result, workflow.UpsertMemo(ctx, map[string]any{batcher.BatchOperationStatsMemo: batcher.BatchOperationStats{NumSuccess: result.SuccessCount}})
}

func isolatedCancellation(ctx workflow.Context, members []childMember) (int, error) {
	if workflow.GetVersion(ctx, "eval-child-cancel", workflow.DefaultVersion, 1) != 1 {
		return 0, fmt.Errorf("missing child version")
	}
	for i, x := range members {
		if i == 1 {
			var release bool
			workflow.GetSignalChannel(ctx, "continue").Receive(ctx, &release)
		}
		if err := workflow.RequestCancelExternalWorkflow(ctx, x.ID, x.Run).Get(ctx, nil); err != nil {
			return 0, err
		}
	}
	// Count only verified winners. A successful external call can be a no-op.
	opts := workflow.ActivityOptions{StartToCloseTimeout: 15 * time.Second}
	var count int
	err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), "verifyChildWins", members, workflow.GetInfo(ctx).WorkflowExecution.RunID).Get(ctx, &count)
	return count, err
}

func TestBatchChild(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "query_ledger" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("requires disposable Actions PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	env, err := serverEnvironment()
	must(err)
	bins := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	impl := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": cluster.Go}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: bins, Impl: impl, Env: env, LogDir: t.TempDir()})
	must(err)
	defer servers.Kill()
	must(servers.StopService("worker"))
	for _, historySide := range []string{cluster.Go, cluster.Rust} {
		modes := []string{"stop-first", "heartbeat-first"}
		if historySide == cluster.Rust {
			must(servers.SwapQuotaFrontend(ctx, cluster.Go))
			// Each sequence starts and ends on Go History. Do not continue
			// after a failed arm with an unknown source process.
			for _, boundary := range modes {
				for _, pair := range [][2]string{{cluster.Go, cluster.Go}, {cluster.Go, cluster.Rust}, {cluster.Rust, cluster.Go}} {
					from, to := pair[0], pair[1]
					if !t.Run(from+"-to-"+to+"-"+boundary, func(t *testing.T) {
						testChildArm(t, ctx, servers, from, cluster.Go, boundary, to)
					}) {
						t.FailNow()
					}
				}
			}
			must(servers.SwapHistory(ctx, historySide))
			if os.Getenv("QUERY_CHILD") == "true" {
				modes = append(modes, "complete", "stop", "unpolled", "early", "early-unpolled")
			}
		} else {
			modes = append(modes, "complete", "stop", "unpolled", "early", "early-unpolled")
		}
		for _, side := range []string{cluster.Go, cluster.Rust} {
			if side == cluster.Rust {
				must(servers.SwapQuotaFrontend(ctx, side))
			}
			for role, owner := range map[string]string{"frontend": side, "history": historySide} {
				got, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", servers.PIDs()[role]))
				must(err)
				want, err := filepath.EvalSymlinks(bins[owner])
				must(err)
				if got != want {
					t.Fatalf("wrong %s %s", role, got)
				}
			}
			for _, mode := range modes {
				t.Run(historySide+"-"+side+"-"+mode, func(t *testing.T) {
					testChildArm(t, ctx, servers, historySide, side, mode, "")
				})
			}
		}
	}
}

func testChildArm(t *testing.T, ctx context.Context, servers *cluster.Cluster, historySide, side, mode, replacement string) {
	ctx, cancel := context.WithTimeout(ctx, 150*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	inflight := mode == "stop-first" || mode == "heartbeat-first"
	early := mode == "early" || mode == "early-unpolled"
	unpolled := mode == "unpolled" || mode == "early-unpolled"
	ns := "eval-child-" + historySide + "-" + side + "-" + mode
	if replacement != "" {
		ns += "-to-" + replacement
		for role, owner := range map[string]string{"history": historySide, "frontend": side} {
			actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", servers.PIDs()[role]))
			must(err)
			want, err := os.Stat(os.Getenv(map[string]string{cluster.Go: "GO_SERVER", cluster.Rust: "RUST_SERVER"}[owner]))
			must(err)
			if !os.SameFile(actual, want) {
				t.Fatalf("unexpected source %s", role)
			}
		}
	}
	setup, err := scenarios.SetupNamespace(ctx, servers, ns)
	must(err)
	defer setup.Close()
	c := setup.Client
	api := c.WorkflowService()
	parent := worker.New(c, primitives.PerNSWorkerTaskQueue, worker.Options{Identity: "eval-coordinator"})
	parent.RegisterWorkflowWithOptions(childCoordinator, workflow.RegisterOptions{Name: batcher.BatchWFTypeProtobufName})
	targets := worker.New(c, "eval-target", worker.Options{})
	targets.RegisterWorkflow(receiptWait)
	must(targets.Start())
	defer targets.Stop()
	history := func(ctx context.Context, x childMember) ([]*historypb.HistoryEvent, error) {
		it := c.GetWorkflowHistory(ctx, x.ID, x.Run, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var all []*historypb.HistoryEvent
		for it.HasNext() {
			e, err := it.Next()
			if err != nil {
				return nil, err
			}
			all = append(all, e)
		}
		return all, nil
	}
	queryCase := os.Getenv("QUERY_CHILD") == "true"
	selectMembers := func(ctx context.Context, query string) ([]childMember, error) {
		list := &workflowservice.ListWorkflowExecutionsRequest{Namespace: ns, PageSize: 1,
			Query: "(" + query + ") AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')"}
		var rows []childMember
		for {
			page, err := api.ListWorkflowExecutions(ctx, list)
			if err != nil {
				return nil, err
			}
			for _, row := range page.Executions {
				rows = append(rows, childMember{row.Execution.WorkflowId, row.Execution.RunId})
			}
			if len(page.NextPageToken) == 0 {
				break
			}
			list.NextPageToken = page.NextPageToken
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].ID < rows[j].ID })
		return rows, nil
	}
	if queryCase {
		parent.RegisterActivityWithOptions(selectMembers, activity.RegisterOptions{Name: "selectMembers"})
	}
	verifyChildWins := func(ctx context.Context, members []childMember, run string) (int, error) {
		h, err := history(ctx, childMember{"eval-child", run})
		if err != nil {
			return 0, err
		}
		issued := map[childMember]int64{}
		for _, e := range h {
			if a := e.GetRequestCancelExternalWorkflowExecutionInitiatedEventAttributes(); a != nil {
				issued[childMember{a.WorkflowExecution.WorkflowId, a.WorkflowExecution.RunId}] = e.EventId
			}
		}
		count := 0
		for _, x := range members {
			events, err := history(ctx, x)
			if err != nil {
				return 0, err
			}
			for _, e := range events {
				a := e.GetWorkflowExecutionCancelRequestedEventAttributes()
				if a != nil && issued[x] > 0 && a.ExternalInitiatedEventId == issued[x] && a.ExternalWorkflowExecution.GetWorkflowId() == "eval-child" && a.ExternalWorkflowExecution.GetRunId() == run {
					count++
					break
				}
			}
		}
		return count, nil
	}
	// Keep one pending activity on the parent for non-completed Describe.
	rpcDone := make(chan error, 1)
	held := make(chan struct{}, 1)
	release := make(chan struct{})
	// Keep the transport alive when Stop cancels the SDK activity context.
	armCtx := ctx
	report := func(ctx context.Context, members []childMember, run string) error {
		if early {
			// Hold every attempt before its first heartbeat through terminal Describe.
			select {
			case held <- struct{}{}:
			default:
			}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		for {
			count, err := verifyChildWins(ctx, members, run)
			if err != nil {
				return err
			}
			if count == len(members) {
				return nil
			}
			progress := batcher.HeartBeatDetails{TotalEstimate: int64(len(members)), SuccessCount: count}
			if inflight {
				// Only send the first RPC once the first target history proves its origin.
				if count == 1 {
					payloads, err := converter.GetDefaultDataConverter().ToPayloads(progress)
					if err != nil {
						return err
					}
					rpcCtx, cancelRPC := context.WithTimeout(armCtx, 10*time.Second)
					defer cancelRPC()
					resp, err := api.RecordActivityTaskHeartbeat(rpcCtx, &workflowservice.RecordActivityTaskHeartbeatRequest{
						Namespace: ns, TaskToken: activity.GetInfo(ctx).TaskToken, Identity: "eval-" + mode, Details: payloads,
					})
					if err == nil && (resp == nil || resp.CancelRequested || resp.ActivityPaused || resp.ActivityReset) {
						err = fmt.Errorf("unexpected heartbeat response %v", resp)
					}
					rpcDone <- err
					return activity.ErrResultPending
				}
			} else {
				activity.RecordHeartbeat(ctx, progress)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(250 * time.Millisecond):
			}
		}
	}
	parent.RegisterActivityWithOptions(report, activity.RegisterOptions{Name: "reportProgress"})
	must(parent.Start())
	defer parent.Stop()
	defer close(release)
	if !unpolled {
		child := worker.New(c, childQueue, worker.Options{Identity: "isolated-child"})
		child.RegisterWorkflowWithOptions(isolatedCancellation, workflow.RegisterOptions{Name: "eval-cancel-v1"})
		child.RegisterActivityWithOptions(verifyChildWins, activity.RegisterOptions{Name: "verifyChildWins"})
		must(child.Start())
		defer child.Stop()
	}
	req := &workflowservice.StartBatchOperationRequest{Namespace: ns, JobId: "eval-job", Reason: "child probe",
		Operation: &workflowservice.StartBatchOperationRequest_CancellationOperation{CancellationOperation: &batchpb.BatchOperationCancellation{Identity: "eval"}}}
	if replacement != "" {
		req.Reason = "replacement probe"
	}
	for _, id := range []string{"first", "second"} {
		r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "eval-target"}, receiptWait)
		must(err)
		req.TargetExecutions = append(req.TargetExecutions, &commonpb.Execution{Type: enumspb.EXECUTION_TYPE_WORKFLOW, BusinessId: id, RunId: r.GetRunID()})
	}
	wait := func(label string, ok func() bool) {
		end := time.Now().Add(35 * time.Second)
		for !ok() {
			if time.Now().After(end) || ctx.Err() != nil {
				t.Fatalf("timeout waiting for %s", label)
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	original := req.TargetExecutions
	checkEligible := func(removed int) {
		wait("eligible query membership", func() bool {
			rows, err := selectMembers(ctx, childSelector)
			must(err)
			if len(rows) != 2-removed {
				return false
			}
			for i, row := range rows {
				x := original[i+removed]
				if row.ID != x.BusinessId || row.Run != x.RunId {
					return false
				}
			}
			return true
		})
	}
	if queryCase {
		control, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "other", TaskQueue: "eval-target"}, receiptWait)
		must(err)
		original = append(original, &commonpb.Execution{BusinessId: "other", RunId: control.GetRunID()})
		req.TargetExecutions = nil
		req.VisibilityQuery = childSelector
		checkEligible(0)
	}
	_, err = api.StartBatchOperation(ctx, req)
	must(err)
	var childRun string
	wait("child start", func() bool {
		h, err := history(ctx, childMember{ID: req.JobId})
		must(err)
		for _, e := range h {
			if a := e.GetChildWorkflowExecutionStartedEventAttributes(); a != nil {
				childRun = a.WorkflowExecution.RunId
			}
		}
		return childRun != ""
	})
	childKey := childMember{"eval-child", childRun}
	if !unpolled {
		wait("first cancellation acknowledged", func() bool {
			h, err := history(ctx, childKey)
			must(err)
			for _, e := range h {
				if e.GetExternalWorkflowExecutionCancelRequestedEventAttributes() != nil {
					return true
				}
			}
			return false
		})
	}
	var barrier string
	if inflight {
		d, err := c.DescribeWorkflowExecution(ctx, req.JobId, "")
		must(err)
		barrier = filepath.Join(os.Getenv("RUNNER_TEMP"), "child-hb-"+d.WorkflowExecutionInfo.Execution.RunId)
		wait("History heartbeat barrier", func() bool {
			select {
			case err := <-rpcDone:
				t.Fatalf("heartbeat returned before stop: %v", err)
			default:
			}
			_, err := os.Stat(barrier + ".held")
			return err == nil
		})
	}
	partial := int64(1)
	if unpolled {
		partial = 0
	}
	total := int64(2)
	checkEmpty := func() {
		t.Helper()
		d, err := c.DescribeWorkflowExecution(ctx, req.JobId, "")
		must(err)
		if len(d.PendingActivities) != 1 || d.PendingActivities[0].HeartbeatDetails != nil || d.PendingActivities[0].Attempt != 1 {
			t.Fatalf("expected one first-attempt reporter without heartbeat: %v", d.PendingActivities)
		}
	}
	if early {
		select {
		case <-held:
		case <-ctx.Done():
			t.Fatal("reporter did not reach heartbeat barrier")
		}
		checkEmpty()
		partial, total = 0, 0
	} else if mode == "stop-first" {
		checkEmpty()
		partial, total = 0, 0
	} else {
		wait("persisted progress", func() bool {
			d, err := c.DescribeWorkflowExecution(ctx, req.JobId, "")
			must(err)
			if len(d.PendingActivities) != 1 || d.PendingActivities[0].HeartbeatDetails == nil {
				return false
			}
			var progress batcher.HeartBeatDetails
			must(converter.GetDefaultDataConverter().FromPayloads(d.PendingActivities[0].HeartbeatDetails, &progress))
			return int64(progress.SuccessCount) == partial && progress.TotalEstimate == 2 && progress.ErrorCount == 0
		})
	}
	describe := func(state enumspb.BatchOperationState, want int64) {
		d, err := api.DescribeBatchOperation(ctx, &workflowservice.DescribeBatchOperationRequest{Namespace: ns, JobId: req.JobId})
		must(err)
		if d.State != state || d.Query != req.VisibilityQuery || len(d.Executions) != len(req.TargetExecutions) || d.FailureOperationCount != 0 || d.OperationType != enumspb.BATCH_OPERATION_TYPE_CANCEL_WORKFLOW || d.CompleteOperationCount != want || d.TotalOperationCount != total {
			t.Fatalf("unexpected batch %v", d)
		}
		t.Logf("describe state=%s complete=%d total=%d", state, d.CompleteOperationCount, d.TotalOperationCount)
	}
	if queryCase && !unpolled && !inflight {
		checkEligible(1)
	}
	describe(enumspb.BATCH_OPERATION_STATE_RUNNING, partial)
	if replacement != "" {
		before := servers.PIDs()
		select {
		case err := <-rpcDone:
			t.Fatalf("heartbeat returned before crash: %v", err)
		default:
		}
		must(servers.CrashService("history"))
		// Drain the bounded caller before restart so retries cannot write
		// the missing heartbeat into the replacement's mutable state.
		select {
		case err := <-rpcDone:
			if err == nil {
				t.Fatal("held heartbeat unexpectedly succeeded")
			}
			t.Logf("lost heartbeat reply: %v", err)
		case <-ctx.Done():
			t.Fatal("heartbeat did not exit after crash")
		}
		must(servers.StartStoppedHistory(ctx, replacement))
		after := servers.PIDs()
		if before["history"] == after["history"] || before["frontend"] != after["frontend"] || before["matching"] != after["matching"] {
			t.Fatalf("unexpected service replacement %v -> %v", before, after)
		}
		d, err := c.DescribeWorkflowExecution(ctx, req.JobId, "")
		must(err)
		if len(d.PendingActivities) != 1 || d.PendingActivities[0].Attempt != 1 || filepath.Join(os.Getenv("RUNNER_TEMP"), "child-hb-"+d.WorkflowExecutionInfo.Execution.RunId) != barrier {
			t.Fatalf("unexpected recovered parent %v", d)
		}
		if mode == "stop-first" {
			checkEmpty()
		}
		describe(enumspb.BATCH_OPERATION_STATE_RUNNING, partial)
	}
	status := enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
	state := enumspb.BATCH_OPERATION_STATE_FAILED
	expected := 1
	if mode == "complete" {
		must(c.SignalWorkflow(ctx, childKey.ID, childRun, "continue", true))
		status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
		state = enumspb.BATCH_OPERATION_STATE_COMPLETED
		expected = 2
	} else {
		_, err := api.StopBatchOperation(ctx, &workflowservice.StopBatchOperationRequest{Namespace: ns, JobId: req.JobId, Reason: "stop child probe", Identity: "eval-stop"})
		must(err)
		if unpolled {
			expected = 0
		}
	}
	for _, x := range []childMember{{ID: req.JobId}, childKey} {
		wait("terminal "+x.ID, func() bool {
			d, err := c.DescribeWorkflowExecution(ctx, x.ID, x.Run)
			must(err)
			return d.WorkflowExecutionInfo.Status == status
		})
	}
	if inflight && replacement == "" {
		// The parent and child are closed, but History has not replied yet.
		select {
		case err := <-rpcDone:
			t.Fatalf("heartbeat returned before release: %v", err)
		default:
		}
		describe(state, partial)
		must(os.WriteFile(barrier+".release", nil, 0600))
		select {
		case err := <-rpcDone:
			want := codes.OK
			if mode == "stop-first" {
				want = codes.NotFound
			}
			if serviceerror.ToStatus(err).Code() != want {
				t.Fatalf("heartbeat expected %v, got %v", want, err)
			}
			t.Logf("history=%s frontend=%s mode=%s heartbeat=%v", historySide, side, mode, want)
		case <-ctx.Done():
			t.Fatal("heartbeat did not return")
		}
	}
	if early || mode == "stop-first" {
		checkEmpty()
		describe(state, 0)
	} else {
		describe(state, int64(expected))
	}
	h, err := history(ctx, childKey)
	must(err)
	start := h[0].GetWorkflowExecutionStartedEventAttributes()
	if start.TaskQueue.Name != childQueue || start.ParentWorkflowExecution.GetWorkflowId() != req.JobId {
		t.Fatalf("wrong child %v", start)
	}
	for i, x := range original {
		h, err := history(ctx, childMember{x.BusinessId, x.RunId})
		must(err)
		n := 0
		for _, e := range h {
			if a := e.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
				if a.ExternalWorkflowExecution.GetRunId() != childRun || a.ExternalInitiatedEventId <= 0 {
					t.Fatalf("wrong origin %v", a)
				}
				n++
			}
		}
		if (i < expected && n != 1) || (i >= expected && n != 0) {
			t.Fatalf("target=%s requests=%d", x.BusinessId, n)
		}
	}
	if queryCase {
		checkEligible(expected)
		d, err := c.DescribeWorkflowExecution(ctx, "other", original[2].RunId)
		must(err)
		if d.WorkflowExecutionInfo.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			t.Fatal("untargeted control closed")
		}
		t.Logf("query history=%s frontend=%s mode=%s replacement=%s eligible=%d control=running", historySide, side, mode, replacement, 2-expected)
	}
	if replacement != "" {
		t.Logf("replacement=%s-to-%s boundary=%s complete=%d total=%d requests=%d stranded=0", historySide, replacement, mode, partial, total, expected)
		return
	}
	t.Logf("history=%s frontend=%s mode=%s child=%s requests=%d stranded=0", historySide, side, mode, childRun, expected)
}
