package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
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
	"google.golang.org/protobuf/types/known/durationpb"
)

// TestBatchFailedAttempt fails a page fetch while the newest checkpoint is buffered in the Worker
// or in flight, replaces the Worker before the retry and requires the replacement to go on from
// what the server has. A failed attempt sends a buffered checkpoint. The Go SDK gives up one that
// its heartbeat timer already sent, so that attempt leaves the checkpoint before it. The same goes
// for a heartbeat that gets no answer until the server times the attempt out. A Worker that is told
// to stop also ends the attempt. The Go SDK cancels the delivery of the checkpoint right after it
// started, so only the Rust Worker has to deliver it.
func TestBatchFailedAttempt(t *testing.T) {
	if os.Getenv("BATCH_FLUSH_TEST") != "1" || os.Getenv("GITHUB_ACTIONS") != "true" {
		t.Skip("requires disposable Actions batch fixture")
	}
	for _, mode := range []string{"buffered", "inflight", "timeout", "stop"} {
		for _, pair := range [][2]string{
			{cluster.Go, cluster.Go}, {cluster.Go, cluster.Rust}, {cluster.Rust, cluster.Go}, {cluster.Rust, cluster.Rust},
		} {
			t.Run(mode+"-"+pair[0]+"-to-"+pair[1], func(t *testing.T) { failBatchAttempt(t, mode, pair[0], pair[1]) })
		}
	}
}

func failBatchAttempt(t *testing.T, mode, impl, replacement string) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	namespace := "evals-" + uuid.NewString()
	serverEnv, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	serverEnv = append(serverEnv, "TEMPORAL_WORKER_BATCH_NAMESPACE="+namespace, "BATCH_FLUSH_DIR="+dir, "BATCH_FLUSH_MODE="+mode,
		"TEMPORAL_WORKER_FRONTEND_URL=http://"+cluster.FrontendAddress, "TEMPORAL_WORKER_BATCH_PAGE_SIZE=2")
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	services := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": impl}
	c, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: services, Env: serverEnv, LogDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Kill()
	identity := func(kind string) (string, int) {
		pid := workerProcess(t, c, binaries[kind])
		if kind == cluster.Rust {
			return fmt.Sprintf("temporal-system@rust-worker-%d@%s", pid, namespace), pid
		}
		host, err := os.Hostname()
		if err != nil {
			t.Fatal(err)
		}
		return "temporal-system@" + host + "@" + namespace, pid
	}
	first, pid := identity(impl)
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: namespace})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	svc := cli.WorkflowService()
	if _, err := svc.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
		Namespace: namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	wait := func(what string, ready func() bool) {
		t.Helper()
		for !ready() {
			select {
			case <-ctx.Done():
				t.Fatalf("timeout waiting for %s (%s)", what, impl)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	exists := func(name string) bool {
		_, err := os.Stat(filepath.Join(dir, name))
		return err == nil
	}
	wait("namespace", func() bool {
		_, err := cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: namespace})
		return err == nil
	})

	// Nobody polls for the targets, so a requested cancellation leaves them open and visible.
	// Unlike with targets that close, the exact count does not depend on the shared
	// undercount in doc/memory/worker-batch-count-parity.md.
	const count = 11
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
	const job, reason = "batch-failed-attempt", "failed attempt recovery"
	if _, err := svc.StartBatchOperation(ctx, &workflowservice.StartBatchOperationRequest{
		Namespace: namespace, JobId: job, Reason: reason, VisibilityQuery: query, MaxOperationsPerSecond: 1,
		Operation: &workflowservice.StartBatchOperationRequest_CancellationOperation{
			CancellationOperation: &batchpb.BatchOperationCancellation{Identity: "checkpoint-eval"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	var saved batcher.HeartBeatDetails
	var savedData []byte
	if mode == "stop" {
		wait("held page fetch", func() bool { return exists("list-held") })
		if err := c.StopService("worker"); err != nil {
			t.Fatal(err)
		}
	}
	report := "failed"
	wait("failed first attempt", func() bool {
		resp, err := svc.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: job},
		})
		if err != nil {
			t.Fatal(err)
		}
		if exists("list-expired") {
			t.Fatal("no heartbeat arrived during the held page fetch")
		}
		if resp.GetWorkflowExecutionInfo().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			t.Fatalf("batch ended early: %v", resp.GetWorkflowExecutionInfo().GetStatus())
		}
		if len(resp.PendingActivities) != 1 || resp.PendingActivities[0].Attempt < 2 {
			return false
		}
		pending := resp.PendingActivities[0]
		if pending.Attempt != 2 || pending.State != enumspb.PENDING_ACTIVITY_STATE_SCHEDULED || pending.LastWorkerIdentity != first {
			t.Fatalf("retry started before the replacement: %v", pending)
		}
		failure := pending.GetLastFailure()
		if failure.GetTimeoutFailureInfo().GetTimeoutType() == enumspb.TIMEOUT_TYPE_HEARTBEAT {
			report = "timeout"
		}
		expected := map[string]string{"timeout": "", "stop": "cancel"}
		reason, found := expected[mode]
		if !found {
			reason = "eval page fetch"
		}
		if (mode == "timeout") != (report == "timeout") && mode != "stop" || report == "failed" && !strings.Contains(failure.GetMessage(), reason) {
			t.Fatalf("attempt failed for another reason: %v", failure)
		}
		t.Logf("%s %s first attempt: report=%s %q", impl, mode, report, failure.GetMessage())
		payloads := pending.GetHeartbeatDetails().GetPayloads()
		if len(payloads) != 1 {
			t.Fatal("no checkpoint after the failed attempt")
		}
		savedData = payloads[0].Data
		if err := converter.GetDefaultDataConverter().FromPayloads(pending.HeartbeatDetails, &saved); err != nil {
			t.Fatal(err)
		}
		return true
	})
	peers := c.PIDs()
	if mode != "stop" {
		if err := c.CrashService("worker"); err != nil {
			t.Fatal(err)
		}
	}
	race := mode == "stop" && impl == cluster.Go
	if !exists("held") && !race {
		t.Fatalf("%s lost its %s checkpoint: no heartbeat before the failure, saved %s", impl, mode, savedData)
	}
	var held []byte
	if exists("held") {
		wait("end of the last heartbeat", func() bool { return exists("forwarded") || exists("abandoned") })
		held, err = os.ReadFile(filepath.Join(dir, "held"))
		if err != nil {
			t.Fatal(err)
		}
	}
	outcome := "kept"
	if mode == "inflight" || mode == "timeout" || race && string(held) != string(savedData) {
		outcome = "dropped"
	}
	if mode == "stop" && !race && report != "failed" {
		t.Fatalf("%s did not report the attempt that it ended", impl)
	}
	if dropped := outcome == "dropped"; !race && (exists("abandoned") != dropped || (string(held) != string(savedData)) != dropped) {
		t.Fatalf("%s %s checkpoint not %s: last %s, saved %s, abandoned=%t", impl, mode, outcome, held, savedData, exists("abandoned"))
	}
	if saved.CurrentPage < 1 || len(saved.PageToken) == 0 || saved.SuccessCount != 2*saved.CurrentPage || saved.ErrorCount != 0 || saved.TotalEstimate != count {
		t.Fatalf("invalid checkpoint: %+v", saved)
	}

	logs, err := filepath.Glob(filepath.Join(dir, "*-frontend-go.log"))
	if err != nil || len(logs) != 1 {
		t.Fatalf("frontend logs: %v %v", logs, err)
	}
	info, err := os.Stat(logs[0])
	if err != nil {
		t.Fatal(err)
	}
	services["worker"] = replacement
	if err := c.StartService(ctx, "worker"); err != nil {
		t.Fatal(err)
	}
	last, second := identity(replacement)
	if second == pid {
		t.Fatal("expected a replacement process")
	}
	for _, peer := range []string{"frontend", "history", "matching"} {
		if c.PIDs()[peer] != peers[peer] {
			t.Fatalf("peer %s replaced", peer)
		}
	}
	var details batcher.HeartBeatDetails
	if err := cli.GetWorkflow(ctx, job, "").Get(ctx, &details); err != nil {
		t.Fatal(err)
	}
	if details.SuccessCount != count || details.ErrorCount != 0 || details.TotalEstimate != count || details.CurrentPage != (count+1)/2 || len(details.PageToken) != 0 {
		t.Fatalf("batch result: %+v", details)
	}
	desc, err := svc.DescribeBatchOperation(ctx, &workflowservice.DescribeBatchOperationRequest{Namespace: namespace, JobId: job})
	if err != nil || desc.GetCompleteOperationCount() != count || desc.GetFailureOperationCount() != 0 || desc.GetState() != enumspb.BATCH_OPERATION_STATE_COMPLETED {
		t.Fatalf("public batch result: %v %v", desc, err)
	}

	output, err := os.ReadFile(logs[0])
	if err != nil || int64(len(output)) < info.Size() {
		t.Fatalf("frontend log: %v", err)
	}
	_, suffix, found := strings.Cut(string(output[info.Size():]), "batch-list "+namespace+" token=")
	token, _, _ := strings.Cut(suffix, "\n")
	if !found || token != fmt.Sprintf("%x", saved.PageToken) {
		t.Fatalf("replacement listed from %q instead of %x", token, saved.PageToken)
	}
	full := &historypb.History{}
	events := cli.GetWorkflowHistory(ctx, job, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	started := 0
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		full.Events = append(full.Events, event)
		if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
			started++
			if a.Identity != last || a.Attempt != 2 {
				t.Fatalf("unexpected activity start: %v", a)
			}
		}
	}
	if started != 1 {
		t.Fatalf("%d activity starts", started)
	}
	replayHistory(t, ctx, full, impl)
	for _, target := range targets {
		requests := 0
		events := cli.GetWorkflowHistory(ctx, target.GetID(), target.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			if a := event.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
				requests++
				if a.Identity != "checkpoint-eval" || a.Cause != reason {
					t.Fatalf("unexpected cancellation: %v", a)
				}
			}
		}
		if requests != 1 {
			t.Fatalf("%s has %d cancellation requests", target.GetID(), requests)
		}
	}
	t.Logf("batch failed attempt %s %s->%s checkpoint=%s report=%s attempt=2 saved=%d total=%d errors=0", mode, impl, replacement, outcome, report, saved.SuccessCount, count)
}
