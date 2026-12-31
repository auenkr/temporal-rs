package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	batchspb "go.temporal.io/server/api/batch/v1"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/service/worker/batcher"
	wd "go.temporal.io/server/service/worker/workerdeployment"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const childQueue = "eval-batch-child-v1"
const pinAddress = "127.0.0.1:9233"
const registrationNS = "evals-deployment-batchpin"

type childMember struct{ ID, Run string }

func childCoordinator(ctx workflow.Context, input *batchspb.BatchOperationInput) (batcher.HeartBeatDetails, error) {
	var result batcher.HeartBeatDetails
	req := input.Request
	if req.GetCancellationOperation() == nil || len(req.TargetExecutions) != 2 || req.JobId != "eval-job" {
		return result, fmt.Errorf("unexpected batch")
	}
	var members []childMember
	for _, x := range req.TargetExecutions {
		members = append(members, childMember{x.BusinessId, x.RunId})
	}
	opts := workflow.ChildWorkflowOptions{WorkflowID: "eval-child", TaskQueue: childQueue, ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_TERMINATE}
	err := workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, opts), "eval-cancel-v1", members).Get(ctx, &result.SuccessCount)
	if err != nil {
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
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	env, err := serverEnvironment()
	must(err)
	replay := os.Getenv("PARENT_REPLAY") == "true"
	pin := os.Getenv("PIN_SERVER")
	registration := os.Getenv("RUST_REGISTRATION") == "true"
	if pin != "" {
		worker.SetStickyWorkflowCacheSize(0)
		if registration {
			env = append(env, "TEMPORAL_WORKER_BATCH_NAMESPACE="+registrationNS, "TEMPORAL_WORKER_DEPLOYMENT_REGISTRATION_EVAL="+registrationNS)
		} else {
			env = append(env, "TEMPORAL_WORKER_BATCH_NAMESPACE=eval-child-rust-pin")
		}
	}
	if replay {
		worker.SetStickyWorkflowCacheSize(0)
		env = append(env, "TEMPORAL_WORKER_BATCH_NAMESPACE=eval-child-rust-replay")
	}
	bins := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	impl := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": cluster.Go}
	if registration {
		impl["worker"] = cluster.Rust
	}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: bins, Impl: impl, Env: env, LogDir: t.TempDir()})
	must(err)
	defer servers.Kill()
	if pin != "" {
		must(servers.StopService("frontend"))
		bins[cluster.Go] = pin
		must(servers.StartService(ctx, "frontend"))
		bins[cluster.Go] = os.Getenv("GO_SERVER")
		if registration {
			testChildArm(t, ctx, servers, cluster.Rust, "pin")
			return
		}
		if binary := os.Getenv("RUST_PIN_SERVER"); binary != "" {
			cmd := exec.CommandContext(ctx, binary, "--allow-no-auth", "start", "--service", "frontend")
			cmd.Env = append(env[:len(env):len(env)], "FRONTEND_GRPC_PORT=9233", "FRONTEND_MEMBERSHIP_PORT=9933", "FRONTEND_HTTP_PORT=9243")
			cmd.Stderr = os.Stderr
			must(cmd.Start())
			defer func() {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}()
			must(servers.ExpectSecondFrontend(ctx, pinAddress))
			for pid, want := range map[int]string{cmd.Process.Pid: binary, servers.PIDs()["frontend"]: pin} {
				actual, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
				must(err)
				if actual != want {
					t.Fatalf("wrong frontend %s expected %s", actual, want)
				}
				t.Logf("live frontend pid=%d binary=%s", pid, actual)
			}
			t.Run("go-control", func(t *testing.T) {
				testChildArm(t, ctx, servers, cluster.Go, "control")
			})
		}
		t.Run("pinned-stop", func(t *testing.T) {
			testChildArm(t, ctx, servers, cluster.Go, "pinstop")
		})
		for _, side := range []string{cluster.Go, cluster.Rust} {
			// Keep Go registration services until the first child cancellation.
			impl["worker"] = side
			t.Run("pinned-"+side, func(t *testing.T) {
				testChildArm(t, ctx, servers, side, "pin")
			})
		}
		return
	}
	must(servers.StopService("worker"))
	for _, side := range []string{cluster.Go, cluster.Rust} {
		if replay {
			impl["worker"] = side
			t.Run("takeover-"+side, func(t *testing.T) {
				testChildArm(t, ctx, servers, side, "replay")
			})
			continue
		}
		if side == cluster.Rust {
			must(servers.SwapQuotaFrontend(ctx, side))
		}
		got, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", servers.PIDs()["frontend"]))
		must(err)
		want, err := filepath.EvalSymlinks(bins[side])
		must(err)
		if got != want {
			t.Fatalf("wrong frontend %s", got)
		}
		for _, mode := range []string{"complete", "stop", "unpolled"} {
			t.Run(side+"-"+mode, func(t *testing.T) {
				testChildArm(t, ctx, servers, side, mode)
			})
		}
	}
}

func testChildArm(t *testing.T, ctx context.Context, servers *cluster.Cluster, side, mode string) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ns := "eval-child-" + side + "-" + mode
	registration := os.Getenv("RUST_REGISTRATION") == "true"
	if registration {
		ns = registrationNS
	}
	setup, err := scenarios.SetupNamespace(ctx, servers, ns)
	must(err)
	defer setup.Close()
	c := setup.Client
	api := c.WorkflowService()
	pinned := mode == "pin" || mode == "pinstop" || mode == "control"
	var peer workflowservice.WorkflowServiceClient
	if os.Getenv("RUST_PIN_SERVER") != "" {
		conn, err := grpc.NewClient("passthrough:///"+pinAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		must(err)
		defer conn.Close()
		peer = workflowservice.NewWorkflowServiceClient(conn)
		if mode != "control" {
			api, peer = peer, api
		}
	}
	launch := func(identity string) worker.Worker {
		opts := worker.Options{Identity: identity}
		if pinned {
			opts.DeploymentOptions = worker.DeploymentOptions{
				UseVersioning: true, DefaultVersioningBehavior: workflow.VersioningBehaviorPinned,
				Version: worker.WorkerDeploymentVersion{DeploymentName: "batchprobe", BuildID: "v1"},
			}
		}
		w := worker.New(c, primitives.PerNSWorkerTaskQueue, opts)
		w.RegisterWorkflowWithOptions(childCoordinator, workflow.RegisterOptions{Name: batcher.BatchWFTypeProtobufName})
		must(w.Start())
		return w
	}
	ids := []string{wd.GenerateDeploymentWorkflowID("batchprobe"), wd.GenerateVersionWorkflowID("batchprobe", "v1")}
	if registration {
		for _, id := range ids {
			_, err := c.DescribeWorkflowExecution(ctx, id, "")
			var missing *serviceerror.NotFound
			if !errors.As(err, &missing) {
				t.Fatalf("expected absent deployment %s: %v", id, err)
			}
		}
	}
	parent := launch("eval-coordinator")
	defer func() {
		if parent != nil {
			parent.Stop()
		}
	}()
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
	if mode != "unpolled" {
		child := worker.New(c, childQueue, worker.Options{Identity: "isolated-child"})
		child.RegisterWorkflowWithOptions(isolatedCancellation, workflow.RegisterOptions{Name: "eval-cancel-v1"})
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
		child.RegisterActivityWithOptions(verifyChildWins, activity.RegisterOptions{Name: "verifyChildWins"})
		must(child.Start())
		defer child.Stop()
	}
	req := &workflowservice.StartBatchOperationRequest{Namespace: ns, JobId: "eval-job", Reason: "child probe",
		Operation: &workflowservice.StartBatchOperationRequest_CancellationOperation{CancellationOperation: &batchpb.BatchOperationCancellation{Identity: "eval"}}}
	for _, id := range []string{"first", "second"} {
		r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "eval-target"}, receiptWait)
		must(err)
		req.TargetExecutions = append(req.TargetExecutions, &commonpb.Execution{Type: enumspb.EXECUTION_TYPE_WORKFLOW, BusinessId: id, RunId: r.GetRunID()})
	}
	for deadline := time.Now().Add(time.Minute); ; {
		_, err = api.StartBatchOperation(ctx, req)
		if !pinned || err == nil || !strings.Contains(err.Error(), "Pinned version 'batchprobe:v1'") || time.Now().After(deadline) {
			must(err)
			break
		}
		time.Sleep(time.Second)
	}
	if pinned {
		d, err := c.DescribeWorkflowExecution(ctx, req.JobId, "")
		must(err)
		v := d.WorkflowExecutionInfo.GetVersioningInfo().GetVersioningOverride().GetPinned().GetVersion()
		if v.GetDeploymentName() != "batchprobe" || v.GetBuildId() != "v1" {
			t.Fatalf("missing admission pin %v", v)
		}
		t.Logf("admitted %v on %s", v, d.ExecutionConfig.TaskQueue.Name)
		if peer != nil {
			t.Logf("paired admission arm=%s-%s", side, mode)
		}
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
	if mode != "unpolled" {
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
	describe := func(state enumspb.BatchOperationState) {
		d, err := api.DescribeBatchOperation(ctx, &workflowservice.DescribeBatchOperationRequest{Namespace: ns, JobId: req.JobId})
		must(err)
		if d.State != state || len(d.Executions) != 2 || d.FailureOperationCount != 0 || d.OperationType != enumspb.BATCH_OPERATION_TYPE_CANCEL_WORKFLOW || (state == enumspb.BATCH_OPERATION_STATE_COMPLETED && (d.CompleteOperationCount != 2 || d.TotalOperationCount != 2)) {
			t.Fatalf("unexpected batch %v", d)
		}
		t.Logf("describe state=%s complete=%d total=%d", state, d.CompleteOperationCount, d.TotalOperationCount)
		if peer != nil {
			other, err := peer.DescribeBatchOperation(ctx, &workflowservice.DescribeBatchOperationRequest{Namespace: ns, JobId: req.JobId})
			must(err)
			if other.State != d.State || other.JobId != req.JobId || d.JobId != req.JobId || other.OperationType != d.OperationType || other.CompleteOperationCount != d.CompleteOperationCount || other.TotalOperationCount != d.TotalOperationCount || other.FailureOperationCount != d.FailureOperationCount || len(other.Executions) != 2 {
				t.Fatalf("paired describe mismatch %v vs %v", d, other)
			}
			for i, x := range req.TargetExecutions {
				for _, got := range []*commonpb.Execution{d.Executions[i], other.Executions[i]} {
					if got.BusinessId != x.BusinessId || got.RunId != x.RunId {
						t.Fatalf("execution mismatch %v vs %v", x, got)
					}
				}
			}
		}
	}
	describe(enumspb.BATCH_OPERATION_STATE_RUNNING)
	var fresh []*commonpb.Execution
	if registration {
		pids := servers.PIDs()
		want := fmt.Sprintf("temporal-system@rust-worker-%d@%s", pids["worker"], ns)
		for _, id := range ids {
			d, err := c.DescribeWorkflowExecution(ctx, id, "")
			must(err)
			first := d.WorkflowExecutionInfo.FirstRunId
			if first == "" {
				t.Fatal("missing first deployment run")
			}
			// Matching can admit the pin before the parent's first task completes.
			for deadline := time.Now().Add(35*time.Second); ; {
				events, err := history(ctx, childMember{ID: id, Run: first})
				must(err)
				completed := 0
				for _, e := range events {
					if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
						if a.Identity != want {
							t.Fatalf("unexpected registration owner %v", a)
						}
						completed++
					}
					if e.GetWorkflowTaskFailedEventAttributes() != nil {
						t.Errorf("registration failed %v", e)
						break
					}
				}
				if completed > 0 {
					t.Logf("registered id=%s first=%s owner=%s completions=%d", id, first, want, completed)
					break
				}
				if time.Now().After(deadline) {
					t.Errorf("no registration tasks for %s first=%s events=%v", id, first, events)
					break
				}
				time.Sleep(500*time.Millisecond)
			}
		}
	}
	status := enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
	state := enumspb.BATCH_OPERATION_STATE_FAILED
	expected := 1
	startStock := func() {
		must(servers.StartService(ctx, "worker"))
		actual, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", servers.PIDs()["worker"]))
		must(err)
		want, err := filepath.EvalSymlinks(os.Getenv(strings.ToUpper(side) + "_SERVER"))
		must(err)
		if actual != want {
			t.Fatalf("wrong worker %s", actual)
		}
		t.Logf("stock=%s binary=%s", side, actual)
	}
	if pinned {
		parent.Stop()
		parent = nil
		if registration {
			// The cluster binary map was restored after launching the pin overlay.
			before := servers.PIDs()["frontend"]
			actual, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", before))
			must(err)
			if actual != os.Getenv("PIN_SERVER") {
				t.Fatal("missing pinned frontend")
			}
			must(servers.SwapNamespaceFrontend(ctx, cluster.Go))
			after := servers.PIDs()["frontend"]
			actual, err = os.Readlink(fmt.Sprintf("/proc/%d/exe", after))
			must(err)
			if before == after || actual != os.Getenv("GO_SERVER") {
				t.Fatalf("incorrect rollback binary %s", actual)
			}
			wait("open pinned batch", func() bool {
				r, err := c.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: ns, Query: batcher.OpenBatchOperationQuery})
				must(err)
				return r.Count == 1
			})
			for _, id := range []string{"rollback-first", "rollback-second"} {
				r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "eval-target"}, receiptWait)
				must(err)
				fresh = append(fresh, &commonpb.Execution{Type: enumspb.EXECUTION_TYPE_WORKFLOW, BusinessId: id, RunId: r.GetRunID()})
			}
			_, err = api.StartBatchOperation(ctx, &workflowservice.StartBatchOperationRequest{Namespace: ns, JobId: "rollback-job", Reason: req.Reason, TargetExecutions: fresh, Operation: req.Operation})
			var busy *serviceerror.ResourceExhausted
			if !errors.As(err, &busy) || busy.Cause != enumspb.RESOURCE_EXHAUSTED_CAUSE_CONCURRENT_LIMIT {
				t.Fatalf("expected concurrency guard, got %v", err)
			}
			d, err := c.DescribeWorkflowExecution(ctx, req.JobId, "")
			must(err)
			v := d.WorkflowExecutionInfo.GetVersioningInfo().GetVersioningOverride().GetPinned().GetVersion()
			if v.GetDeploymentName() != "batchprobe" || v.GetBuildId() != "v1" || d.WorkflowExecutionInfo.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
				t.Fatalf("rollback changed active pin %v", d)
			}
			describe(enumspb.BATCH_OPERATION_STATE_RUNNING)
			t.Logf("active rollback frontend=%d->%d busy=%s", before, after, busy.Cause)
		}
		if mode == "pin" {
			must(servers.StopService("worker"))
			startStock()
		}
	}
	if mode == "complete" || mode == "replay" || mode == "pin" {
		if mode == "replay" {
			parent.Stop()
			parent = nil
		}
		must(c.SignalWorkflow(ctx, childKey.ID, childRun, "continue", true))
		if mode == "pin" {
			must(c.GetWorkflow(ctx, childKey.ID, childRun).Get(ctx, nil))
			wait("pending parent", func() bool {
				h, err := history(ctx, childMember{ID: req.JobId})
				must(err)
				return h[len(h)-1].GetWorkflowTaskScheduledEventAttributes() != nil
			})
			time.Sleep(10 * time.Second)
			h, err := history(ctx, childMember{ID: req.JobId})
			must(err)
			if h[len(h)-1].GetWorkflowTaskScheduledEventAttributes() == nil {
				t.Fatalf("stock took pinned task %v", h[len(h)-1])
			}
			describe(enumspb.BATCH_OPERATION_STATE_RUNNING)
			parent = launch("eval-drain")
		}
		if mode == "replay" {
			must(c.GetWorkflow(ctx, childKey.ID, childRun).Get(ctx, nil))
			startStock()
			defer func() {
				if servers.PIDs()["worker"] != 0 {
					if err := servers.StopService("worker"); err != nil {
						t.Error(err)
					}
				}
			}()
			wait("stock replay failure", func() bool {
				h, err := history(ctx, childMember{ID: req.JobId})
				must(err)
				for _, e := range h {
					if a := e.GetWorkflowTaskFailedEventAttributes(); a != nil {
						msg := a.GetFailure().GetMessage()
						t.Logf("stock=%s cause=%s identity=%s error=%s", side, a.Cause, a.Identity, msg)
						if !strings.Contains(msg, "TMPRL1100") && a.Cause != enumspb.WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR {
							t.Fatalf("unexpected replay failure %v", a)
						}
						return true
					}
				}
				return false
			})
			describe(enumspb.BATCH_OPERATION_STATE_RUNNING)
			must(servers.StopService("worker"))
			parent = launch("eval-drain")
		}
		status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
		state = enumspb.BATCH_OPERATION_STATE_COMPLETED
		expected = 2
	} else {
		_, err := api.StopBatchOperation(ctx, &workflowservice.StopBatchOperationRequest{Namespace: ns, JobId: req.JobId, Reason: "stop child probe", Identity: "eval-stop"})
		must(err)
		if mode == "unpolled" {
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
	describe(state)
	h, err := history(ctx, childKey)
	must(err)
	start := h[0].GetWorkflowExecutionStartedEventAttributes()
	if start.TaskQueue.Name != childQueue || start.ParentWorkflowExecution.GetWorkflowId() != req.JobId {
		t.Fatalf("wrong child %v", start)
	}
	for i, x := range req.TargetExecutions {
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
	if mode == "pinstop" || mode == "control" {
		t.Log("pinned stop=terminated requests=1")
		return
	}
	if mode == "replay" || mode == "pin" {
		parent.Stop()
		parent = nil
		h, err := history(ctx, childMember{ID: req.JobId})
		must(err)
		children := 0
		drained := false
		for _, e := range h {
			if mode == "pin" {
				if a := e.GetWorkflowTaskStartedEventAttributes(); a != nil {
					if a.Identity != "eval-coordinator" && a.Identity != "eval-drain" {
						t.Fatalf("unexpected poller %v", a)
					}
					drained = drained || a.Identity == "eval-drain"
				}
				if e.GetWorkflowTaskFailedEventAttributes() != nil || e.GetWorkflowTaskTimedOutEventAttributes() != nil {
					t.Fatalf("pinned task failure %v", e)
				}
			}
			if e.GetChildWorkflowExecutionStartedEventAttributes() != nil {
				children++
			}
			if e.GetActivityTaskScheduledEventAttributes() != nil {
				t.Fatal("legacy activity on child parent")
			}
		}
		if children != 1 {
			t.Fatalf("started %d children", children)
		}
		if mode == "replay" {
			startStock()
		} else if !drained {
			t.Fatal("replacement did not drain pinned run")
		}
		req.JobId = "rollback-job"
		req.TargetExecutions = fresh
		for _, id := range []string{"rollback-first", "rollback-second"} {
			if registration {
				break
			}
			r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "eval-target"}, receiptWait)
			must(err)
			req.TargetExecutions = append(req.TargetExecutions, &commonpb.Execution{Type: enumspb.EXECUTION_TYPE_WORKFLOW, BusinessId: id, RunId: r.GetRunID()})
		}
		wait("visibility drain", func() bool {
			r, err := c.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: ns, Query: batcher.OpenBatchOperationQuery})
			must(err)
			return r.Count == 0
		})
		_, err = api.StartBatchOperation(ctx, req)
		must(err)
		var result batcher.HeartBeatDetails
		must(c.GetWorkflow(ctx, req.JobId, "").Get(ctx, &result))
		describe(enumspb.BATCH_OPERATION_STATE_COMPLETED)
		h, err = history(ctx, childMember{ID: req.JobId})
		must(err)
		legacy := 0
		for _, e := range h {
			if registration {
				if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil && a.Identity != fmt.Sprintf("temporal-system@rust-worker-%d@%s", servers.PIDs()["worker"], ns) {
					t.Fatalf("wrong legacy owner %v", a)
				}
			}
			if a := e.GetActivityTaskScheduledEventAttributes(); a != nil && a.ActivityType.Name == "BatchActivityWithProtobuf" {
				legacy++
			}
			if e.GetStartChildWorkflowExecutionInitiatedEventAttributes() != nil {
				t.Fatal("rollback started a child")
			}
		}
		if legacy != 1 || result.SuccessCount != 2 || result.ErrorCount != 0 {
			t.Fatalf("rollback activities=%d result=%+v", legacy, result)
		}
		if registration {
			d, err := c.DescribeWorkflowExecution(ctx, req.JobId, "")
			must(err)
			if d.WorkflowExecutionInfo.GetVersioningInfo().GetVersioningOverride() != nil {
				t.Fatal("fresh admission inherited pin")
			}
			t.Log("registration=rust active=blocked pin=retained fresh=unversioned")
		}
		if mode == "pin" {
			t.Logf("pinned=%s excluded=true drained=2 rollback=2", side)
		} else {
			t.Logf("takeover=%s rejected=true drained=2 rollback=2", side)
		}
		return
	}
	t.Logf("frontend=%s mode=%s child=%s requests=%d stranded=0", side, mode, childRun, expected)
}
