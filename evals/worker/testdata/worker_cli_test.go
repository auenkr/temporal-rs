package main

import (
	"context"
	"fmt"
	"os"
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
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/service/worker/batcher"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestWorkerCLI(t *testing.T) {
	// Separate clusters. No Go SDK worker polls any queue in this test.
	want := runBatchCLI(t, cluster.Go, cluster.Go, cluster.Go)
	got := runBatchCLI(t, cluster.Rust, cluster.Go, cluster.Go)
	if !slices.Equal(got, want) {
		t.Fatalf("per-target signal counts: Go %v Rust %v", want, got)
	}
	t.Run("rust-matching", func(t *testing.T) {
		got := runBatchCLI(t, cluster.Rust, cluster.Rust, cluster.Go)
		if !slices.Equal(got, want) {
			t.Fatalf("per-target signal counts with Rust Matching: Go %v Rust %v", want, got)
		}
	})
	t.Run("all-rust", func(t *testing.T) {
		got := runBatchCLI(t, cluster.Rust, cluster.Rust, cluster.Rust)
		if !slices.Equal(got, want) {
			t.Fatalf("per-target signal counts with all Rust services: Go %v Rust %v", want, got)
		}
	})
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

func runBatchCLI(t *testing.T, impl, matching, history string) []int {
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
	services := map[string]string{"frontend": cluster.Rust, "history": history, "matching": matching, "worker": impl}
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
	first := fmt.Sprintf("temporal-system@rust-worker-%d@%s", pid, namespace)
	last := first
	if impl == cluster.Rust {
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
		if err := c.CrashService("worker"); err != nil {
			t.Fatal(err)
		}
		if err := c.StartService(ctx, "worker"); err != nil {
			t.Fatal(err)
		}
		second := workerProcess(t, c, binaries[impl])
		if second == pid {
			t.Fatal("expected replacement worker PID")
		}
		last = fmt.Sprintf("temporal-system@rust-worker-%d@%s", second, namespace)
	}
	run := cli.GetWorkflow(ctx, job, "")
	var details batcher.HeartBeatDetails
	if err := run.Get(ctx, &details); err != nil {
		t.Fatal(err)
	}
	if details.SuccessCount != count || details.TotalEstimate != count || details.ErrorCount != 0 || len(details.PageToken) != 0 {
		t.Fatalf("batch progress: %+v", details)
	}
	if impl == cluster.Rust && details.CurrentPage != (count+1)/2 {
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
			if impl == cluster.Rust && a.Attempt < 2 {
				t.Fatalf("missing activity retry: %v", a)
			}
		}
	}
	t.Logf("%s workflow consumers %v activity consumer %s", impl, workflowIdentities, activityIdentity)
	if len(workflowIdentities) < 2 || activityIdentity == "" {
		t.Fatal("missing worker identities")
	}
	if impl == cluster.Rust && (workflowIdentities[0] != first || workflowIdentities[len(workflowIdentities)-1] != last || activityIdentity != last) {
		t.Fatal("unexpected batch consumer")
	}
	replayHistory(t, ctx, full, impl)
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
