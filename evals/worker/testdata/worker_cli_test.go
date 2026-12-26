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
	// No SDK worker polls these queues.
	for _, frontend := range []string{cluster.Go, cluster.Rust} {
		for _, history := range []string{cluster.Go, cluster.Rust} {
			for _, matching := range []string{cluster.Go, cluster.Rust} {
				name := fmt.Sprintf("frontend-%s_history-%s_matching-%s", frontend, history, matching)
				t.Run(name, func(t *testing.T) {
					want := runBatchCLI(t, cluster.Go, "", frontend, history, matching)
					got := runBatchCLI(t, cluster.Rust, cluster.Rust, frontend, history, matching)
					if !slices.Equal(got, want) {
						t.Fatalf("per-target signal counts: Go %v Rust %v", want, got)
					}
				})
			}
		}
	}
	for _, pair := range [][2]string{{cluster.Go, cluster.Rust}, {cluster.Rust, cluster.Go}} {
		t.Run("visibility-"+pair[0]+"-to-"+pair[1], func(t *testing.T) {
			runBatchCLI(t, pair[0], pair[1], cluster.Go, cluster.Go, cluster.Go)
		})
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

func runBatchCLI(t *testing.T, impl, replacement, frontend, history, matching string) []int {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	namespace := "evals-" + uuid.NewString()
	serverEnv, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	serverEnv = append(serverEnv, "TEMPORAL_WORKER_BATCH_NAMESPACE="+namespace,
		"TEMPORAL_WORKER_FRONTEND_URL=http://"+cluster.FrontendAddress)
	handoff := replacement != "" && replacement != impl
	if handoff {
		settings := filepath.Join(t.TempDir(), "dynamicconfig.yaml")
		if err := os.WriteFile(settings, []byte("frontend.visibilityMaxPageSize:\n  - value: 2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		for index, entry := range serverEnv {
			if strings.HasPrefix(entry, "DYNAMIC_CONFIG_FILE_PATH=") {
				serverEnv[index] = "DYNAMIC_CONFIG_FILE_PATH=" + settings
			}
		}
	} else {
		serverEnv = append(serverEnv, "TEMPORAL_WORKER_BATCH_PAGE_SIZE=2")
	}
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	services := map[string]string{"frontend": frontend, "history": history, "matching": matching, "worker": impl}
	c, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: services, Env: serverEnv, LogDir: t.TempDir()})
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
	if impl == cluster.Rust {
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
	consumer := func(language string, workerPID int) string {
		if language == cluster.Rust {
			return fmt.Sprintf("temporal-system@rust-worker-%d@%s", workerPID, namespace)
		}
		host, err := os.Hostname()
		if err != nil {
			t.Fatal(err)
		}
		return "temporal-system@" + host + "@" + namespace
	}
	first := consumer(impl, pid)
	last := first
	checkExcluded := func() {
		t.Helper()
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
	if replacement != "" {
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
				if handoff {
					page, err := svc.ListWorkflowExecutions(ctx, &workflowservice.ListWorkflowExecutionsRequest{
						Namespace: namespace, Query: "(" + query + ") AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')",
						PageSize: 1000, NextPageToken: progress.PageToken,
					})
					if err != nil || len(page.GetExecutions()) != min(2, count-progress.SuccessCount) {
						t.Fatalf("visibility rejected checkpoint from %s: page=%v error=%v", first, page, err)
					}
				}
				t.Logf("crashing %s after page %d with %d completed targets", first, progress.CurrentPage, progress.SuccessCount)
				return true
			}
			return false
		})
		if impl == cluster.Rust && handoff {
			checkExcluded()
		}
		if err := c.CrashService("worker"); err != nil {
			t.Fatal(err)
		}
		services["worker"] = replacement
		if err := c.StartService(ctx, "worker"); err != nil {
			t.Fatal(err)
		}
		second := workerProcess(t, c, binaries[replacement])
		if second == pid {
			t.Fatal("expected replacement worker PID")
		}
		last = consumer(replacement, second)
	}
	run := cli.GetWorkflow(ctx, job, "")
	var details batcher.HeartBeatDetails
	if err := run.Get(ctx, &details); err != nil {
		t.Fatal(err)
	}
	if details.SuccessCount != count || details.TotalEstimate != count || details.ErrorCount != 0 || len(details.PageToken) != 0 {
		t.Fatalf("batch progress: %+v", details)
	}
	if replacement != "" && details.CurrentPage != (count+1)/2 {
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
			if replacement != "" && a.Attempt < 2 {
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
	if impl == cluster.Rust && replacement == cluster.Rust {
		checkExcluded()
	}
	t.Logf("%s to %s final batch progress %+v", first, last, details)
	replayHistory(t, ctx, full, first+" to "+last)
	out := make([]int, count)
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
			}
		}
		if out[i] != 1 {
			t.Fatalf("target %d received %d signals", i, out[i])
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
	verify := func(run client.WorkflowRun, queue string) *historypb.History {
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
	const parentQueue = "temporal-sys-processor-parent-close-policy"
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
