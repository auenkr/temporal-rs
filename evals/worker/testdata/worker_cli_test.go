package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	batchpb "go.temporal.io/api/batch/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/service/worker/batcher"
	"go.temporal.io/server/service/worker/scanner"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestWorkerCLI(t *testing.T) {
	// Each pair has the same Frontend, History and Matching implementations.
	// No SDK worker polls these queues. Only the Rust candidate is crashed.
	for _, frontend := range []string{cluster.Go, cluster.Rust} {
		for _, history := range []string{cluster.Go, cluster.Rust} {
			for _, matching := range []string{cluster.Go, cluster.Rust} {
				name := fmt.Sprintf("frontend-%s_history-%s_matching-%s", frontend, history, matching)
				t.Run(name, func(t *testing.T) {
					want := runBatchCLI(t, cluster.Go, frontend, history, matching)
					got := runBatchCLI(t, cluster.Rust, frontend, history, matching)
					if !slices.Equal(got, want) {
						t.Fatalf("per-target signal counts: Go %v Rust %v", want, got)
					}
				})
			}
		}
	}
}

func workerProcess(t *testing.T, c *cluster.Cluster, binary string) int {
	t.Helper()
	return serviceProcess(t, c, "worker", binary)
}

func serviceProcess(t *testing.T, c *cluster.Cluster, service, binary string) int {
	t.Helper()
	pid := c.PIDs()[service]
	exe, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.Stat(binary)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(exe, want) {
		t.Fatalf("PID %d not executing %s", pid, binary)
	}
	cmd, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(cmd), "start\x00--service\x00"+service+"\x00") {
		t.Fatalf("unexpected %s command %q", service, cmd)
	}
	t.Logf("%s PID %d runs %q", service, pid, cmd)
	return pid
}

func runBatchCLI(t *testing.T, impl, frontend, history, matching string) []int {
	return runBatchReplacement(t, impl, impl, frontend, history, matching)
}

func TestBatchWorkerSwap(t *testing.T) {
	if os.Getenv("BATCH_SWAP_TEST") != "1" || os.Getenv("GITHUB_ACTIONS") != "true" {
		t.Skip("requires disposable Actions batch fixture")
	}
	if os.Getenv("STANDARD_WORKER_TEST") == "1" {
		env, err := serverEnvironment()
		if err != nil {
			t.Fatal(err)
		}
		for _, scope := range []string{"", "temporal-system", "evals-*", "evals-a,b", "default"} {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			cmd := exec.CommandContext(ctx, os.Getenv("RUST_SERVER"), "--allow-no-auth", "start", "--service", "worker")
			cmd.Env = slices.Clone(env)
			if scope != "" {
				cmd.Env = append(cmd.Env, "TEMPORAL_WORKER_BATCH_NAMESPACE="+scope)
			}
			output, err := cmd.CombinedOutput()
			cancel()
			if err == nil || !bytes.Contains(output, []byte("not implemented in the Rust server: worker")) {
				t.Fatalf("scope %q did not fail closed: %v %s", scope, err, output)
			}
			t.Logf("standard Worker refused scope %q", scope)
		}
	}
	for _, pair := range [][2]string{{cluster.Go, cluster.Rust}, {cluster.Rust, cluster.Go}} {
		t.Run(pair[0]+"-to-"+pair[1], func(t *testing.T) {
			runBatchReplacement(t, pair[0], pair[1], cluster.Go, cluster.Go, cluster.Go)
		})
	}
}

func runBatchReplacement(t *testing.T, impl, replacement, frontend, history, matching string) []int {
	swap := impl != replacement
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	namespace := "evals-" + uuid.NewString()
	serverEnv, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	serverEnv = append(serverEnv, "TEMPORAL_WORKER_BATCH_NAMESPACE="+namespace,
		"TEMPORAL_WORKER_FRONTEND_URL=http://"+cluster.FrontendAddress, "TEMPORAL_WORKER_BATCH_PAGE_SIZE=2")
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	services := map[string]string{"frontend": frontend, "history": history, "matching": matching, "worker": impl}
	logDir := t.TempDir()
	barrier := swap && os.Getenv("BATCH_FIRST_WRITER") == "1"
	if barrier {
		serverEnv = append(serverEnv, "BATCH_GATE_DIR="+logDir)
	}
	c, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: services, Env: serverEnv, LogDir: logDir})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Kill()
	for _, service := range []string{"frontend", "matching", "history"} {
		serviceProcess(t, c, service, binaries[services[service]])
	}
	pid := workerProcess(t, c, binaries[impl])
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: namespace})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	svc := cli.WorkflowService()
	_, err = svc.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	wait := func(what string, ready func() bool) {
		t.Helper()
		for !ready() {
			select {
			case <-ctx.Done():
				t.Fatalf("timeout waiting for %s (%s)", what, impl)
			case <-time.After(150 * time.Millisecond):
			}
		}
	}
	wait("namespace", func() bool {
		_, err := cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: namespace})
		return err == nil
	})
	// This namespace is active for the entire job but excluded from Rust polling.
	other := namespace + "-excluded"
	if impl == cluster.Rust && !swap {
		if _, err := svc.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
			Namespace: other, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		wait("excluded namespace", func() bool {
			_, err := svc.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: other})
			return err == nil
		})
	}
	// A partial final page avoids a backend-specific empty terminal page.
	const count = 15
	var targets []client.WorkflowRun
	for i := range count {
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: fmt.Sprintf("target-%02d", i), TaskQueue: "no-pollers"}, pinnedExecution)
		if err != nil {
			t.Fatal(err)
		}
		targets = append(targets, run)
	}
	const query = "WorkflowType = 'pinnedExecution'"
	wait("all targets", func() bool {
		n, err := cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: namespace, Query: query})
		return err == nil && n.Count == count
	})
	const job = "batch-checkpoint"
	var held *commonpb.WorkflowExecution
	if barrier {
		page, err := svc.ListWorkflowExecutions(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Namespace: namespace, Query: "(" + query + ") AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')", PageSize: count,
		})
		if err != nil || len(page.GetExecutions()) != count {
			t.Fatalf("select last batch target: %v", err)
		}
		held = page.Executions[count-1].Execution
		if err := os.WriteFile(filepath.Join(logDir, "target"), []byte(held.RunId), 0600); err != nil {
			t.Fatal(err)
		}
	}
	data, err := converter.GetDefaultDataConverter().ToPayloads("checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	_, err = svc.StartBatchOperation(ctx, &workflowservice.StartBatchOperationRequest{
		Namespace: namespace, JobId: job, Reason: "page recovery", VisibilityQuery: query, MaxOperationsPerSecond: 1,
		Operation: &workflowservice.StartBatchOperationRequest_SignalOperation{
			SignalOperation: &batchpb.BatchOperationSignal{Signal: "check", Identity: "checkpoint-eval", Input: data},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	first := fmt.Sprintf("temporal-system@rust-worker-%d@%s", pid, namespace)
	if impl == cluster.Go {
		host, err := os.Hostname()
		if err != nil {
			t.Fatal(err)
		}
		first = "temporal-system@" + host + "@" + namespace
	}
	last := first
	var resumeToken []byte
	var frontendLog string
	var offset int64
	if impl == cluster.Rust || swap {
		if barrier {
			wait("last page blocked before History", func() bool {
				_, err := os.Stat(filepath.Join(logDir, "blocked"))
				return err == nil
			})
		}
		wait("durable partial batch page", func() bool {
			resp, err := svc.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: job},
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, a := range resp.PendingActivities {
				if a.HeartbeatDetails == nil {
					continue
				}
				var progress batcher.HeartBeatDetails
				if err := converter.GetDefaultDataConverter().FromPayloads(a.HeartbeatDetails, &progress); err != nil {
					t.Fatal(err)
				}
				if progress.CurrentPage < 1 || len(progress.PageToken) == 0 {
					continue
				}
				if a.LastWorkerIdentity != first || a.Attempt != 1 || progress.SuccessCount != 2*progress.CurrentPage || progress.SuccessCount >= count || progress.ErrorCount != 0 || progress.TotalEstimate != count {
					t.Fatalf("invalid checkpoint from %s: %+v", a.LastWorkerIdentity, progress)
				}
				t.Logf("crashing %s after page %d with %d completed targets", first, progress.CurrentPage, progress.SuccessCount)
				return true
			}
			return false
		})
		peers := c.PIDs()
		if err := c.CrashService("worker"); err != nil {
			t.Fatal(err)
		}
		if swap {
			resp, err := svc.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: job},
			})
			if err != nil || len(resp.GetPendingActivities()) != 1 {
				t.Fatalf("missing checkpoint with Worker down: %v", err)
			}
			var persisted batcher.HeartBeatDetails
			pending := resp.PendingActivities[0]
			if err := converter.GetDefaultDataConverter().FromPayloads(pending.HeartbeatDetails, &persisted); err != nil {
				t.Fatal(err)
			}
			if pending.Attempt != 1 || pending.LastWorkerIdentity != first || persisted.CurrentPage < 1 || len(persisted.PageToken) == 0 || persisted.SuccessCount != 2*persisted.CurrentPage || persisted.SuccessCount >= count || persisted.TotalEstimate != count || persisted.ErrorCount != 0 {
				t.Fatalf("invalid durable progress: %+v", persisted)
			}
			resumeToken = persisted.PageToken
			if barrier {
				wait("first Worker request canceled", func() bool {
					_, err := os.Stat(filepath.Join(logDir, "aborted"))
					return err == nil
				})
				events := cli.GetWorkflowHistory(ctx, held.WorkflowId, held.RunId, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				started := false
				for events.HasNext() {
					event, err := events.Next()
					if err != nil {
						t.Fatal(err)
					}
					if event.GetWorkflowExecutionSignaledEventAttributes() != nil {
						t.Fatal("held target already signaled before replacement")
					}
					started = started || event.GetWorkflowExecutionStartedEventAttributes() != nil
				}
				if !started {
					t.Fatal("held target history missing")
				}
				if err := os.WriteFile(filepath.Join(logDir, "released"), nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			logs, err := filepath.Glob(filepath.Join(logDir, "*-frontend-go.log"))
			if err != nil || len(logs) != 1 {
				t.Fatalf("frontend logs: %v %v", logs, err)
			}
			frontendLog = logs[0]
			info, err := os.Stat(frontendLog)
			if err != nil {
				t.Fatal(err)
			}
			offset = info.Size()
			services["worker"] = replacement
		}
		if err := c.StartService(ctx, "worker"); err != nil {
			t.Fatal(err)
		}
		second := workerProcess(t, c, binaries[replacement])
		if second == pid {
			t.Fatal("expected replacement worker PID")
		}
		last = fmt.Sprintf("temporal-system@rust-worker-%d@%s", second, namespace)
		if replacement == cluster.Go {
			host, err := os.Hostname()
			if err != nil {
				t.Fatal(err)
			}
			last = "temporal-system@" + host + "@" + namespace
		}
		for _, peer := range []string{"frontend", "history", "matching"} {
			if c.PIDs()[peer] != peers[peer] {
				t.Fatalf("peer %s replaced", peer)
			}
		}
	}
	run := cli.GetWorkflow(ctx, job, "")
	var details batcher.HeartBeatDetails
	if err := run.Get(ctx, &details); err != nil {
		t.Fatal(err)
	}
	if details.SuccessCount != count || details.TotalEstimate != count || details.ErrorCount != 0 || len(details.PageToken) != 0 {
		t.Fatalf("batch progress: %+v", details)
	}
	if (impl == cluster.Rust || swap) && details.CurrentPage != (count+1)/2 {
		t.Fatalf("wrong page count: %+v", details)
	}
	desc, err := svc.DescribeBatchOperation(ctx, &workflowservice.DescribeBatchOperationRequest{Namespace: namespace, JobId: job})
	if err != nil || desc.GetCompleteOperationCount() != count || desc.GetFailureOperationCount() != 0 || desc.GetState() != enumspb.BATCH_OPERATION_STATE_COMPLETED {
		t.Fatalf("batch after restart: %v %v", desc, err)
	}
	full := &historypb.History{}
	events := cli.GetWorkflowHistory(ctx, job, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var workflowIdentities []string
	var activityIdentity string
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		full.Events = append(full.Events, event)
		if w := event.GetWorkflowTaskStartedEventAttributes(); w != nil {
			workflowIdentities = append(workflowIdentities, w.Identity)
		}
		if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
			activityIdentity = a.Identity
			if (impl == cluster.Rust && a.Attempt < 2) || (swap && a.Attempt != 2) {
				t.Fatalf("missing activity retry: %v", a)
			}
		}
	}
	t.Logf("%s workflow consumers %v activity consumer %s", impl, workflowIdentities, activityIdentity)
	if len(workflowIdentities) < 2 || activityIdentity == "" {
		t.Fatal("missing worker identities")
	}
	if workflowIdentities[0] != first || workflowIdentities[len(workflowIdentities)-1] != last || activityIdentity != last {
		t.Fatal("unexpected batch consumer")
	}
	for _, identity := range workflowIdentities {
		if identity != first && identity != last {
			t.Fatalf("unexpected workflow consumer %q", identity)
		}
	}
	if impl == cluster.Rust && !swap {
		for _, kind := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
			response, err := svc.DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{
				Namespace: other, TaskQueue: &taskqueuepb.TaskQueue{Name: primitives.PerNSWorkerTaskQueue}, TaskQueueType: kind,
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(response.Pollers) != 0 {
				t.Fatalf("excluded namespace has %s pollers: %v", kind, response.Pollers)
			}
		}
	}
	replayHistory(t, ctx, full, impl)
	var heldRequest string
	if barrier {
		records, err := os.ReadFile(filepath.Join(logDir, "requests"))
		if err != nil {
			t.Fatal(err)
		}
		attempts := map[string]int{}
		heldAttempts := map[string]int{}
		for _, record := range strings.Split(strings.TrimSpace(string(records)), "\n") {
			fields := strings.Fields(record)
			if len(fields) != 4 || (fields[0] != "first" && fields[0] != "replacement") {
				t.Fatal("invalid batch attempt")
			}
			attempts[fields[0]]++
			if fields[2] == held.RunId {
				if fields[1] != held.WorkflowId || (heldRequest != "" && heldRequest != fields[3]) {
					t.Fatal("held target or deterministic request ID changed")
				}
				heldRequest = fields[3]
				heldAttempts[fields[0]]++
			}
		}
		t.Logf("batch attempts %s->%s total=%v held=%v", impl, replacement, attempts, heldAttempts)
		if heldAttempts["first"] != 1 || heldAttempts["replacement"] != 1 {
			t.Fatal("expected one blocked and one replacement attempt")
		}
	}
	out := make([]int, count)
	heldDelivered := false
	for i, target := range targets {
		events := cli.GetWorkflowHistory(ctx, target.GetID(), target.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			if signal := event.GetWorkflowExecutionSignaledEventAttributes(); signal != nil {
				if signal.SignalName != "check" || signal.Identity != "checkpoint-eval" || !proto.Equal(signal.Input, data) {
					t.Fatalf("target %d wrong signal %v", i, signal)
				}
				out[i]++
				if barrier && target.GetRunID() == held.RunId {
					if signal.GetRequestId() != heldRequest {
						t.Fatal("signal event did not match replacement request")
					}
					heldDelivered = true
				}
			}
		}
		if out[i] != 1 {
			t.Fatalf("target %d received %d signals", i, out[i])
		}
	}
	if swap {
		logs, err := os.ReadFile(frontendLog)
		if err != nil || int64(len(logs)) < offset {
			t.Fatalf("frontend observation failed: %v", err)
		}
		_, suffix, found := strings.Cut(string(logs[offset:]), "batch-list "+namespace+" token=")
		token, _, _ := strings.Cut(suffix, "\n")
		if !found || token != fmt.Sprintf("%x", resumeToken) {
			t.Fatal("first replacement list did not resume the durable checkpoint")
		}
		t.Logf("batch swap %s->%s token=matched attempt=2 pages=8 targets=15 duplicate=0 skipped=0", impl, replacement)
		if barrier {
			if !heldDelivered {
				t.Fatal("replacement did not deliver the held signal")
			}
			t.Logf("first writer %s->%s blocked=1 outage=0 replacement=1 linked=true", impl, replacement)
		}
	}
	return out
}

// A single real Rust server process must own the workflow, dedicated DLQ
// activities and parent-close processor. Never target a production namespace.
func TestGlobalWorkerCLI(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	ns := "evals-global-" + uuid.NewString()
	env, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns)
	scan := os.Getenv("GLOBAL_SCANNER_TEST") == "1"
	if scan {
		if os.Getenv("DBNAME") != "temporal_global_scanner_eval" {
			t.Fatal("scanner requires its own disposable store")
		}
		env = append(env, "TEMPORAL_WORKER_SCANNER_EVAL=1")
	}
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	c, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": cluster.Rust}, Env: env, LogDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Kill()
	pid := workerProcess(t, c, binaries[cluster.Rust])
	identity := fmt.Sprintf("temporal-system@rust-global-%d@%s", pid, ns)
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	svc := cli.WorkflowService()
	_, err = svc.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err = cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: ns}); err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	const parentQueue = "temporal-sys-processor-parent-close-policy"
	queueOwner := func(queue string) string {
		if queue == parentQueue {
			return "temporal-system@127.0.0.1:7239"
		}
		return identity
	}
	verify := func(run client.WorkflowRun, queue string) *historypb.History {
		identity := queueOwner(queue)
		history := &historypb.History{}
		t.Helper()
		events := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		workflows, activities := 0, 0
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			history.Events = append(history.Events, event)
			if failed := event.GetWorkflowTaskFailedEventAttributes(); failed != nil {
				t.Fatal(failed)
			}
			if a := event.GetWorkflowTaskCompletedEventAttributes(); a != nil {
				if a.Identity != identity {
					t.Fatalf("workflow owner %q", a.Identity)
				}
				workflows++
			}
			if a := event.GetActivityTaskScheduledEventAttributes(); a != nil {
				if a.TaskQueue.Name != queue || a.Header == nil || len(a.Header.Fields) != 0 {
					t.Fatalf("unexpected activity queue or header %v", a)
				}
			}
			if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
				if a.Identity != identity || a.Attempt != 1 {
					t.Fatalf("activity %v", a)
				}
				activities++
			}
		}
		if workflows < 2 || activities != 1 {
			t.Fatalf("missing tasks on %s workflows=%d activities=%d", queue, workflows, activities)
		}
		t.Logf("%s served %s workflow and %s activity", identity, run.GetID(), queue)
		return history
	}
	run, err := cli.SignalWithStartWorkflow(ctx, "eval-parent", "ParentClosePolicyProcessorChannelName", map[string]any{"Executions": []any{}}, client.StartWorkflowOptions{TaskQueue: parentQueue}, "temporal-sys-parent-close-policy-workflow")
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	verify(run, parentQueue)
	// An unknown category has a deterministic, terminal Go History response.
	// This exercises the actual History routing without reading any real DLQ.
	job, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "eval-merge", TaskQueue: primitives.DefaultWorkerTaskQueue}, "temporal-sys-dlq-workflow", map[string]any{"WorkflowType": "merge", "MergeParams": map[string]any{"TaskCategoryID": -77, "SourceCluster": ns, "TargetCluster": ns, "BatchSize": 1}})
	if err != nil {
		t.Fatal(err)
	}
	if err := job.Get(ctx, nil); err == nil || !strings.Contains(err.Error(), "Invalid task category id: -77") {
		t.Fatalf("unexpected DLQ outcome %v", err)
	}
	verify(job, primitives.DLQActivityTQ)
	const scannerQueue = "temporal-sys-tq-scanner-taskqueue-0"
	if scan {
		const scannerID = "temporal-sys-tq-scanner"
		const scannerType = "temporal-sys-tq-scanner-workflow"
		for {
			state, err := cli.DescribeWorkflowExecution(ctx, scannerID, "")
			if err == nil {
				event, err := cli.GetWorkflowHistory(ctx, scannerID, state.WorkflowExecutionInfo.Execution.RunId, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
				if err != nil {
					t.Fatal(err)
				}
				a := event.GetWorkflowExecutionStartedEventAttributes()
				if a.GetIdentity() != identity || a.GetCronSchedule() != "0 */12 * * *" || a.GetTaskQueue().GetName() != scannerQueue ||
					a.GetWorkflowType().GetName() != scannerType || a.GetWorkflowRunTimeout().AsDuration() != 5*24*time.Hour {
					t.Fatalf("unexpected server scanner start %v", a)
				}
				t.Logf("server scanner %s cron %s", identity, a.CronSchedule)
				break
			}
			if ctx.Err() != nil {
				t.Fatal(err)
			}
			time.Sleep(200 * time.Millisecond)
		}
		// Exercise the real cron timer without changing the server's twelve-hour schedule.
		const probe = "eval-scanner-cron"
		first, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: probe, TaskQueue: scannerQueue, CronSchedule: "@every 3s"}, scannerType)
		if err != nil {
			t.Fatal(err)
		}
		id := first.GetRunID()
		for i := 0; i < 2; i++ {
			events := cli.GetWorkflowHistory(ctx, probe, id, true, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
			// Go History can rewrite a close-only response into ContinuedAsNew
			// for clients without FollowsNextRunID. Verify the actual close in
			// the unfiltered history, including the successful completion.
			if _, err := events.Next(); err != nil {
				t.Fatal(err)
			}
			history := verify(cli.GetWorkflow(ctx, probe, id), scannerQueue)
			closeEvent := history.Events[len(history.Events)-1]
			next := closeEvent.GetWorkflowExecutionCompletedEventAttributes().GetNewExecutionRunId()
			if next == "" || next == id {
				t.Fatalf("missing cron successor %v", closeEvent)
			}
			a := history.Events[0].GetWorkflowExecutionStartedEventAttributes()
			if i == 1 && (a.GetInitiator() != enumspb.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE || a.GetContinuedExecutionRunId() != first.GetRunID()) {
				t.Fatalf("second run was not started by cron %v", a)
			}
			replayer := worker.NewWorkflowReplayer()
			scanner.RegisterForEval(replayer)
			if err := replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), history); err != nil {
				t.Fatalf("Go cron replay: %v", err)
			}
			encoded, err := proto.Marshal(history)
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(ctx, os.Getenv("SCANNER_WORKER"), "--replay")
			cmd.Env = append(os.Environ(), "TEMPORAL_NAMESPACE="+ns)
			cmd.Stdin = bytes.NewReader(encoded)
			if output, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("Rust cron replay: %v %s", err, output)
			}
			t.Logf("scanner cron run %d %s successor %s", i+1, id, next)
			id = next
		}
		if err := cli.TerminateWorkflow(ctx, probe, "", "cron comparison complete"); err != nil {
			t.Fatal(err)
		}
	}
	for _, queue := range []string{parentQueue, primitives.DefaultWorkerTaskQueue, primitives.DLQActivityTQ, scannerQueue} {
		identity := queueOwner(queue)
		for _, kind := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
			local, err := svc.DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: &taskqueuepb.TaskQueue{Name: queue}, TaskQueueType: kind})
			if err != nil {
				t.Fatal(err)
			}
			want := 1
			if (queue == primitives.DLQActivityTQ && kind == enumspb.TASK_QUEUE_TYPE_WORKFLOW) || (queue == scannerQueue && !scan) {
				want = 0
			}
			if len(local.Pollers) != want || (want == 1 && local.Pollers[0].Identity != identity) {
				t.Fatalf("queue %s %v expected %d owners with identity %q, got %v", queue, kind, want, identity, local.Pollers)
			}
			t.Logf("global queue %s %v owners=%d", queue, kind, want)
			response, err := svc.DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{Namespace: "temporal-system", TaskQueue: &taskqueuepb.TaskQueue{Name: queue}, TaskQueueType: kind})
			if err != nil {
				t.Fatal(err)
			}
			if len(response.Pollers) != 0 {
				t.Fatalf("unexpected system pollers %v", response.Pollers)
			}
		}
	}
}

// A removed scope must leave its job untouched for the next explicit owner.
// Reuse IDs across namespaces to detect accidental cross-namespace dispatch.
func TestIsolatedWorkerScopes(t *testing.T) {
	if os.Getenv("STANDARD_WORKER_TEST") != "1" || os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Skip("requires the disposable standard Worker fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	env, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	a, b, d := "evals-"+uuid.NewString(), "evals-"+uuid.NewString(), "evals-"+uuid.NewString()
	const selector = "TEMPORAL_WORKER_BATCH_NAMESPACES="
	for _, list := range []string{a + "," + a, a + ",", a + ",temporal-system", a + ", " + b} {
		negative, stop := context.WithTimeout(ctx, 10*time.Second)
		cmd := exec.CommandContext(negative, os.Getenv("RUST_SERVER"), "--allow-no-auth", "start", "--service", "worker")
		cmd.Env = append(slices.Clone(env), selector+list)
		output, err := cmd.CombinedOutput()
		stop()
		if err == nil || !bytes.Contains(output, []byte("not implemented in the Rust server: worker")) {
			t.Fatalf("accepted invalid list %q: %v %s", list, err, output)
		}
	}
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	roles := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": cluster.Rust}
	logDir := t.TempDir()
	template, err := os.ReadFile(filepath.Join(os.Getenv("GITHUB_WORKSPACE"), "rust/crates/temporal-config/src/config_template_embedded.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(logDir, "worker.yaml")
	dynamic := filepath.Join(logDir, "count.yaml")
	server := strings.Replace(string(template), `pollInterval: "60s"`, `pollInterval: "5s"`, 1)
	if server == string(template) {
		t.Fatal("missing dynamic configuration polling interval")
	}
	if err := os.WriteFile(config, []byte(server), 0600); err != nil {
		t.Fatal(err)
	}
	setCount := func(count int) {
		t.Helper()
		// D has a positive count throughout but is outside the first allowlist.
		data := fmt.Sprintf("worker.perNamespaceWorkerCount:\n  - value: %d\n    constraints:\n      namespace: %s\n  - value: 1\n    constraints:\n      namespace: %s\n", count, a, d)
		if err := os.WriteFile(dynamic+".new", []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(dynamic+".new", dynamic); err != nil {
			t.Fatal(err)
		}
	}
	setCount(1)
	scopes := map[string][]string{"worker": {selector + a + "," + b, "TEMPORAL_SERVER_CONFIG_FILE_PATH=" + config, "DYNAMIC_CONFIG_FILE_PATH=" + dynamic}}
	c, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: roles, Env: env, ServiceEnv: scopes, LogDir: logDir})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Kill()
	peers := c.PIDs()
	pid := workerProcess(t, c, binaries[cluster.Rust])
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	drain := func() {
		t.Helper()
		if err := c.StopService("worker"); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(fmt.Sprintf("/proc/%d", pid)); !os.IsNotExist(err) {
			t.Fatalf("source PID %d not reaped", pid)
		}
		t.Logf("drained %s PID %d", roles["worker"], pid)
	}
	replace := func(impl string, names ...string) {
		t.Helper()
		drain()
		delete(scopes, "worker")
		if impl == cluster.Rust {
			scopes["worker"] = []string{selector + strings.Join(names, ",")}
		}
		roles["worker"] = impl
		if err := c.StartService(ctx, "worker"); err != nil {
			t.Fatal(err)
		}
		pid = workerProcess(t, c, binaries[impl])
		for _, peer := range []string{"frontend", "history", "matching"} {
			if peers[peer] != c.PIDs()[peer] {
				t.Fatalf("changed peer %s", peer)
			}
		}
	}
	clients := map[string]client.Client{}
	register := func(ns string) {
		t.Helper()
		cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cli.Close)
		clients[ns] = cli
		_, err = cli.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
		if err != nil {
			t.Fatal(err)
		}
		for {
			if _, err := cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: ns}); err == nil {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(200 * time.Millisecond):
			}
		}
	}
	type work struct {
		ns, job string
		target  client.WorkflowRun
	}
	var all []work
	submit := func(ns, id string) work {
		t.Helper()
		cli := clients[ns]
		target, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "target-" + id, TaskQueue: "no-pollers"}, pinnedExecution)
		if err != nil {
			t.Fatal(err)
		}
		w := work{ns, "job-" + id, target}
		_, err = cli.WorkflowService().StartBatchOperation(ctx, &workflowservice.StartBatchOperationRequest{
			Namespace: ns, JobId: w.job, Reason: "isolated scope turnover",
			TargetExecutions: []*commonpb.Execution{{BusinessId: target.GetID(), RunId: target.GetRunID(), Type: enumspb.EXECUTION_TYPE_WORKFLOW}},
			Operation: &workflowservice.StartBatchOperationRequest_SignalOperation{
				SignalOperation: &batchpb.BatchOperationSignal{Signal: "scope", Identity: "scope-eval"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, w)
		return w
	}
	verify := func(w work, pending bool) {
		t.Helper()
		cli := clients[w.ns]
		if !pending {
			var result batcher.HeartBeatDetails
			if err := cli.GetWorkflow(ctx, w.job, "").Get(ctx, &result); err != nil || result.SuccessCount != 1 || result.ErrorCount != 0 {
				t.Fatalf("job %s: %+v %v", w.job, result, err)
			}
		}
		owner := fmt.Sprintf("rust-worker-%d", pid)
		if roles["worker"] == cluster.Go {
			owner = host
		}
		want := "temporal-system@" + owner + "@" + w.ns
		events := cli.GetWorkflowHistory(ctx, w.job, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		starts, activities, workflows := 0, 0, 0
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			if event.GetWorkflowExecutionStartedEventAttributes() != nil {
				starts++
			}
			if task := event.GetWorkflowTaskStartedEventAttributes(); task != nil {
				workflows++
				if task.Identity != want {
					t.Fatalf("workflow owner %q want %q", task.Identity, want)
				}
			}
			if task := event.GetActivityTaskStartedEventAttributes(); task != nil {
				activities++
				if task.Identity != want {
					t.Fatalf("activity owner %q want %q", task.Identity, want)
				}
			}
		}
		if starts != 1 || (pending && workflows+activities != 0) || (!pending && (workflows == 0 || activities != 1)) {
			t.Fatalf("job %s pending=%v starts=%d workflows=%d activities=%d", w.job, pending, starts, workflows, activities)
		}
		t.Logf("scope %s job %s pending=%v owner=%s tasks=%d/%d", w.ns, w.job, pending, owner, workflows, activities)
	}
	register(a)
	verify(submit(a, "first"), false)
	register(b)
	verify(submit(b, "first"), false)
	register(d)
	outside := submit(d, "second")
	setCount(0)
	logs, err := filepath.Glob(filepath.Join(logDir, "*-worker-rust.log"))
	if err != nil || len(logs) != 1 {
		t.Fatalf("worker logs %v: %v", logs, err)
	}
	deadline := time.Now().Add(45 * time.Second)
	for {
		output, err := os.ReadFile(logs[0])
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(output, []byte("Drained isolated Worker for "+a)) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("missing drain acknowledgement: %s", output)
		}
		time.Sleep(100 * time.Millisecond)
	}
	paused := submit(a, "paused")
	verify(submit(b, "control"), false)
	verify(paused, true)
	verify(outside, true)
	setCount(1)
	verify(paused, false)
	verify(outside, true)
	if workerProcess(t, c, binaries[cluster.Rust]) != pid {
		t.Fatal("in-process refresh replaced the Worker")
	}
	t.Logf("in-process refresh PID=%d disabled=1 resumed=1 outside=0", pid)
	replace(cluster.Rust, b, d)
	held := submit(a, "removed")
	verify(outside, false)
	verify(submit(b, "second"), false)
	verify(held, true)
	replace(cluster.Go)
	verify(held, false)
	verify(submit(b, "go"), false)
	replace(cluster.Rust, a, d)
	verify(submit(a, "return"), false)
	verify(submit(d, "return"), false)
	drain()
	for _, w := range all {
		events := clients[w.ns].GetWorkflowHistory(ctx, w.target.GetID(), w.target.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		signals := 0
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			if signal := event.GetWorkflowExecutionSignaledEventAttributes(); signal != nil {
				if signal.SignalName != "scope" || signal.Identity != "scope-eval" {
					t.Fatalf("unexpected signal %v", signal)
				}
				signals++
			}
		}
		if signals != 1 {
			t.Fatalf("%s/%s signals=%d", w.ns, w.job, signals)
		}
	}
	t.Logf("isolated scopes targets=%d duplicate=0 skipped=0 drains=4", len(all))
}
