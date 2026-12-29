package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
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
// started, so only the Rust Worker has to deliver it. With a stop timeout both deliver it when they
// start to stop, so it survives the end of the timeout (grace) and also a crash before that end
// (gracekill).
func TestBatchFailedAttempt(t *testing.T) {
	if os.Getenv("BATCH_FLUSH_TEST") != "1" || os.Getenv("GITHUB_ACTIONS") != "true" {
		t.Skip("requires disposable Actions batch fixture")
	}
	for _, mode := range []string{"buffered", "inflight", "timeout", "stop", "grace", "gracekill"} {
		for _, pair := range [][2]string{
			{cluster.Go, cluster.Go}, {cluster.Go, cluster.Rust}, {cluster.Rust, cluster.Go}, {cluster.Rust, cluster.Rust},
		} {
			t.Run(mode+"-"+pair[0]+"-to-"+pair[1], func(t *testing.T) { failBatchAttempt(t, mode, pair[0], pair[1]) })
		}
	}
}

// batchFixture is a cluster of Go services and one Worker that cancels count targets.
type batchFixture struct {
	ctx       context.Context
	namespace string
	dir       string
	services  map[string]string
	binaries  map[string]string
	c         *cluster.Cluster
	cli       client.Client
	svc       workflowservice.WorkflowServiceClient
	targets   []client.WorkflowRun
}

const (
	batchTargets = 11
	batchJob     = "batch-failed-attempt"
	batchReason  = "failed attempt recovery"
)

func (f *batchFixture) wait(t *testing.T, what string, ready func() bool) {
	t.Helper()
	for !ready() {
		select {
		case <-f.ctx.Done():
			t.Fatalf("timeout waiting for %s", what)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (f *batchFixture) exists(name string) bool {
	_, err := os.Stat(filepath.Join(f.dir, name))
	return err == nil
}

// identity returns what the running Worker calls itself, and its process.
func (f *batchFixture) identity(t *testing.T) (string, int) {
	t.Helper()
	kind := f.services["worker"]
	pid := workerProcess(t, f.c, f.binaries[kind])
	if kind == cluster.Rust {
		return fmt.Sprintf("temporal-system@rust-worker-%d@%s", pid, f.namespace), pid
	}
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	return "temporal-system@" + host + "@" + f.namespace, pid
}

// lists returns the page tokens that the Frontends were asked for, in order.
func (f *batchFixture) lists(t *testing.T) []string {
	t.Helper()
	logs, err := filepath.Glob(filepath.Join(f.dir, "*-frontend-go.log"))
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(logs)
	var tokens []string
	for _, name := range logs {
		output, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		for line := range strings.Lines(string(output)) {
			if _, token, found := strings.Cut(line, "batch-list "+f.namespace+" token="); found {
				tokens = append(tokens, strings.TrimSpace(token))
			}
		}
	}
	return tokens
}

func startBatchFixture(t *testing.T, mode, impl string, rps float32, env ...string) *batchFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	t.Cleanup(cancel)
	namespace := "evals-" + uuid.NewString()
	serverEnv, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	serverEnv = append(serverEnv, "TEMPORAL_WORKER_BATCH_NAMESPACE="+namespace, "BATCH_FLUSH_DIR="+dir, "BATCH_FLUSH_MODE="+mode,
		"TEMPORAL_WORKER_FRONTEND_URL=http://"+cluster.FrontendAddress, "TEMPORAL_WORKER_BATCH_PAGE_SIZE=2")
	serverEnv = append(serverEnv, env...)
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	services := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": impl}
	c, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: services, Env: serverEnv, LogDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Kill)
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: namespace})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cli.Close)
	svc := cli.WorkflowService()
	f := &batchFixture{ctx: ctx, namespace: namespace, dir: dir, services: services, binaries: binaries, c: c, cli: cli, svc: svc}
	if _, err := svc.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
		Namespace: namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	f.wait(t, "namespace", func() bool {
		_, err := cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: namespace})
		return err == nil
	})

	// Nobody polls for the targets, so a requested cancellation leaves them open and visible.
	// Unlike with targets that close, the exact count does not depend on the shared
	// undercount in doc/memory/worker-batch-count-parity.md.
	for i := range batchTargets {
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: fmt.Sprintf("target-%02d", i), TaskQueue: "no-pollers"}, pinnedExecution)
		if err != nil {
			t.Fatal(err)
		}
		f.targets = append(f.targets, run)
	}
	const query = "WorkflowType = 'pinnedExecution'"
	f.wait(t, "all targets", func() bool {
		n, err := cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: namespace, Query: query})
		return err == nil && n.Count == batchTargets
	})
	if _, err := svc.StartBatchOperation(ctx, &workflowservice.StartBatchOperationRequest{
		Namespace: namespace, JobId: batchJob, Reason: batchReason, VisibilityQuery: query, MaxOperationsPerSecond: rps,
		Operation: &workflowservice.StartBatchOperationRequest_CancellationOperation{
			CancellationOperation: &batchpb.BatchOperationCancellation{Identity: "checkpoint-eval"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	return f
}

// verifyResult requires count successes, no errors and one cancellation request in each target.
func (f *batchFixture) verifyResult(t *testing.T) {
	t.Helper()
	const count = batchTargets
	var details batcher.HeartBeatDetails
	if err := f.cli.GetWorkflow(f.ctx, batchJob, "").Get(f.ctx, &details); err != nil {
		t.Fatal(err)
	}
	if details.SuccessCount != count || details.ErrorCount != 0 || details.TotalEstimate != count || details.CurrentPage != (count+1)/2 || len(details.PageToken) != 0 {
		t.Fatalf("batch result: %+v", details)
	}
	desc, err := f.svc.DescribeBatchOperation(f.ctx, &workflowservice.DescribeBatchOperationRequest{Namespace: f.namespace, JobId: batchJob})
	if err != nil || desc.GetCompleteOperationCount() != count || desc.GetFailureOperationCount() != 0 || desc.GetState() != enumspb.BATCH_OPERATION_STATE_COMPLETED {
		t.Fatalf("public batch result: %v %v", desc, err)
	}
	for _, target := range f.targets {
		requests := 0
		events := f.cli.GetWorkflowHistory(f.ctx, target.GetID(), target.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			if a := event.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
				requests++
				if a.Identity != "checkpoint-eval" || a.Cause != batchReason {
					t.Fatalf("unexpected cancellation: %v", a)
				}
			}
		}
		if requests != 1 {
			t.Fatalf("%s has %d cancellation requests", target.GetID(), requests)
		}
	}
}

// verifyStart requires that the attempt with this number was the one that completed, and replays.
func (f *batchFixture) verifyStart(t *testing.T, worker string, attempt int32, impl string) *historypb.ActivityTaskStartedEventAttributes {
	t.Helper()
	full := &historypb.History{}
	events := f.cli.GetWorkflowHistory(f.ctx, batchJob, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var started []*historypb.ActivityTaskStartedEventAttributes
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		full.Events = append(full.Events, event)
		if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
			started = append(started, a)
		}
	}
	if len(started) != 1 || started[0].Identity != worker || started[0].Attempt != attempt {
		t.Fatalf("expected attempt %d by %s: %v", attempt, worker, started)
	}
	replayHistory(t, f.ctx, full, impl)
	return started[0]
}

func failBatchAttempt(t *testing.T, mode, impl, replacement string) {
	rps := float32(1)
	var env []string
	switch mode {
	case "grace":
		env = []string{"BATCH_STOP_TIMEOUT=3"}
	case "gracekill":
		// Heartbeats are 16 seconds apart, so that the crash comes long before the next one.
		rps = 0.5
		env = []string{"BATCH_STOP_TIMEOUT=30", "BATCH_HEARTBEAT_TIMEOUT=20s"}
	}
	f := startBatchFixture(t, mode, impl, rps, env...)
	ctx, namespace, dir, c, svc := f.ctx, f.namespace, f.dir, f.c, f.svc
	first, pid := f.identity(t)

	var saved batcher.HeartBeatDetails
	var savedData []byte
	switch mode {
	case "stop", "grace":
		f.wait(t, "held page fetch", func() bool { return f.exists("list-held") })
		if err := c.StopService("worker"); err != nil {
			t.Fatal(err)
		}
	case "gracekill":
		f.wait(t, "held page fetch", func() bool { return f.exists("list-held") })
		signal := time.Now()
		if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		for !f.exists("forwarded") && time.Since(signal) < 4*time.Second {
			time.Sleep(20 * time.Millisecond)
		}
		t.Logf("%s sent what it held: %t, %s after SIGTERM", impl, f.exists("forwarded"), time.Since(signal).Round(time.Millisecond))
		// History has to have it too.
		time.Sleep(500 * time.Millisecond)
		if err := c.CrashService("worker"); err != nil {
			t.Fatal(err)
		}
	}
	// Go closes its connection right after it cancels the activity.
	unreported := impl == cluster.Go && (mode == "stop" || mode == "grace")
	report := "failed"
	f.wait(t, "failed first attempt", func() bool {
		resp, err := svc.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: batchJob},
		})
		if err != nil {
			t.Fatal(err)
		}
		if f.exists("list-expired") {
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
		reason := "eval page fetch"
		if mode == "stop" || mode == "grace" {
			reason = "cancel"
		}
		if (mode == "timeout" || mode == "gracekill") != (report == "timeout") && !unreported || report == "failed" && !strings.Contains(failure.GetMessage(), reason) {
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
	if peers["worker"] != 0 {
		if err := c.CrashService("worker"); err != nil {
			t.Fatal(err)
		}
	}
	race := mode == "stop" && impl == cluster.Go
	if !f.exists("held") && !race {
		t.Fatalf("%s lost its %s checkpoint: no heartbeat before the failure, saved %s", impl, mode, savedData)
	}
	var held []byte
	if f.exists("held") {
		f.wait(t, "end of the last heartbeat", func() bool { return f.exists("forwarded") || f.exists("abandoned") })
		var err error
		held, err = os.ReadFile(filepath.Join(dir, "held"))
		if err != nil {
			t.Fatal(err)
		}
	}
	outcome := "kept"
	if mode == "inflight" || mode == "timeout" || race && string(held) != string(savedData) {
		outcome = "dropped"
	}
	if mode == "stop" && !unreported && report != "failed" {
		t.Fatalf("%s did not report the attempt that it ended", impl)
	}
	if dropped := outcome == "dropped"; !race && (f.exists("abandoned") != dropped || (string(held) != string(savedData)) != dropped) {
		t.Fatalf("%s %s checkpoint not %s: last %s, saved %s, abandoned=%t", impl, mode, outcome, held, savedData, f.exists("abandoned"))
	}
	if saved.CurrentPage < 1 || len(saved.PageToken) == 0 || saved.SuccessCount != 2*saved.CurrentPage || saved.ErrorCount != 0 || saved.TotalEstimate != batchTargets {
		t.Fatalf("invalid checkpoint: %+v", saved)
	}

	listed := len(f.lists(t))
	f.services["worker"] = replacement
	if err := c.StartService(ctx, "worker"); err != nil {
		t.Fatal(err)
	}
	last, second := f.identity(t)
	if second == pid {
		t.Fatal("expected a replacement process")
	}
	for _, peer := range []string{"frontend", "history", "matching"} {
		if c.PIDs()[peer] != peers[peer] {
			t.Fatalf("peer %s replaced", peer)
		}
	}
	f.verifyResult(t)
	tokens := f.lists(t)
	if len(tokens) <= listed || tokens[listed] != fmt.Sprintf("%x", saved.PageToken) {
		t.Fatalf("replacement listed %q instead of %x", tokens[min(listed, len(tokens)):], saved.PageToken)
	}
	f.verifyStart(t, last, 2, impl)
	t.Logf("batch failed attempt %s %s->%s checkpoint=%s report=%s attempt=2 saved=%d total=%d errors=0", mode, impl, replacement, outcome, report, saved.SuccessCount, batchTargets)
}

// TestBatchRunningWorker is about a Worker that goes on. It outlives a crash of the Frontend that
// lasts longer than a heartbeat may take, without another attempt (outage). Or the server times
// the attempt out and gives the next one to the same Worker, while the first one waits for a page
// (alive) or still cancels targets until a heartbeat tells it to end (late).
func TestBatchRunningWorker(t *testing.T) {
	if os.Getenv("BATCH_FLUSH_TEST") != "1" || os.Getenv("GITHUB_ACTIONS") != "true" {
		t.Skip("requires disposable Actions batch fixture")
	}
	for _, impl := range []string{cluster.Go, cluster.Rust} {
		t.Run("outage-"+impl, func(t *testing.T) { outliveFrontend(t, impl) })
		for _, mode := range []string{"alive", "late"} {
			t.Run(mode+"-"+impl, func(t *testing.T) { repeatBatchAttempt(t, mode, impl) })
		}
	}
}

func outliveFrontend(t *testing.T, impl string) {
	// The first heartbeat comes after 15 seconds. The server waits 60 seconds for one.
	f := startBatchFixture(t, "outage", impl, 1, "BATCH_HEARTBEAT_TIMEOUT=60s")
	worker, pid := f.identity(t)
	// An attempt fails if it cannot fetch a page. That can still happen after the Frontend is back,
	// because the client of the Go Worker backs off, so all pages are fetched before the crash. The
	// last targets then wait for the Frontend.
	f.wait(t, "last page", func() bool { return len(f.lists(t)) == (batchTargets+1)/2 })
	if err := f.c.CrashService("frontend"); err != nil {
		t.Fatal(err)
	}
	crashed := time.Now()
	logs, err := filepath.Glob(filepath.Join(f.dir, "*-worker-*.log"))
	if err != nil || len(logs) != 1 {
		t.Fatalf("worker logs: %v %v", logs, err)
	}
	gaveUp := func() int {
		output, err := os.ReadFile(logs[0])
		if err != nil {
			t.Fatal(err)
		}
		return strings.Count(string(output), "RecordActivityHeartbeat with error")
	}
	f.wait(t, "end of the first heartbeat", func() bool { return gaveUp() > 0 })
	t.Logf("%s gave a heartbeat up %s after the crash", impl, time.Since(crashed).Round(time.Millisecond))
	if err := f.c.StartService(f.ctx, "frontend"); err != nil {
		t.Fatal(err)
	}
	outage := time.Since(crashed)
	f.verifyResult(t)
	if _, now := f.identity(t); now != pid {
		t.Fatal("the Worker was replaced")
	}
	f.verifyStart(t, worker, 1, impl)
	t.Logf("batch outage %s attempt=1 heartbeats-lost=%d total=%d errors=0 (frontend away for %s)", impl, gaveUp(), batchTargets, outage.Round(time.Second))
}

func repeatBatchAttempt(t *testing.T, mode, impl string) {
	rps := float32(1)
	if mode == "late" {
		// The first page is done before the first heartbeat, and the last one is not listed before
		// the first attempt has to end.
		rps = 0.45
	}
	f := startBatchFixture(t, mode, impl, rps)
	worker, pid := f.identity(t)
	f.verifyResult(t)
	if _, now := f.identity(t); now != pid {
		t.Fatal("the Worker was replaced")
	}
	started := f.verifyStart(t, worker, 2, impl)
	if started.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType() != enumspb.TIMEOUT_TYPE_HEARTBEAT {
		t.Fatalf("the first attempt did not time out: %v", started.GetLastFailure())
	}
	data, err := os.ReadFile(filepath.Join(f.dir, "first"))
	if err != nil {
		t.Fatal(err)
	}
	var saved batcher.HeartBeatDetails
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	if end := map[string]string{"alive": "abandoned", "late": "forwarded"}[mode]; !f.exists(end) {
		t.Fatalf("the second heartbeat was not %s", end)
	}
	if saved.CurrentPage < 1 || len(saved.PageToken) == 0 || saved.SuccessCount != 2*saved.CurrentPage {
		t.Fatalf("invalid checkpoint: %+v", saved)
	}
	// The second attempt lists again from the checkpoint. From there on nothing repeats, so the
	// first attempt has ended.
	const pages = (batchTargets + 1) / 2
	tokens := f.lists(t)
	resumed := fmt.Sprintf("%x", saved.PageToken)
	before := slices.Index(tokens, resumed) + 1
	next := slices.Index(tokens[before:], resumed)
	if before == 0 || next < 0 {
		t.Fatalf("no attempt went on from %s: %q", resumed, tokens)
	}
	before += next
	if before >= pages || len(tokens)-before != pages-saved.CurrentPage {
		t.Fatalf("the first attempt listed %d pages and the second one %d after page %d", before, len(tokens)-before, saved.CurrentPage)
	}
	t.Logf("batch running worker %s %s report=timeout attempt=2 saved=%d pages=%d+%d total=%d errors=0", mode, impl, saved.SuccessCount, before, len(tokens)-before, batchTargets)
}

// TestBatchDrain stops a Worker whose stop timeout is long enough for its batch. It has to send
// the checkpoint that it held, finish the attempt and leave only the workflow to its successor.
func TestBatchDrain(t *testing.T) {
	if os.Getenv("BATCH_FLUSH_TEST") != "1" || os.Getenv("GITHUB_ACTIONS") != "true" {
		t.Skip("requires disposable Actions batch fixture")
	}
	for _, pair := range [][2]string{
		{cluster.Go, cluster.Go}, {cluster.Go, cluster.Rust}, {cluster.Rust, cluster.Go}, {cluster.Rust, cluster.Rust},
	} {
		t.Run("drain-"+pair[0]+"-to-"+pair[1], func(t *testing.T) {
			impl, replacement := pair[0], pair[1]
			f := startBatchFixture(t, "drain", impl, 1, "BATCH_STOP_TIMEOUT=40")
			first, _ := f.identity(t)
			f.wait(t, "held page fetch", func() bool { return f.exists("list-held") })
			signal := time.Now()
			if err := f.c.StopService("worker"); err != nil {
				t.Fatal(err)
			}
			stopped := time.Since(signal)
			if !f.exists("forwarded") || f.exists("list-expired") {
				t.Fatalf("%s did not send what it held", impl)
			}
			listed := len(f.lists(t))
			f.services["worker"] = replacement
			if err := f.c.StartService(f.ctx, "worker"); err != nil {
				t.Fatal(err)
			}
			f.verifyResult(t)
			if n := len(f.lists(t)); n != listed {
				t.Fatalf("the replacement listed %d pages", n-listed)
			}
			f.verifyStart(t, first, 1, impl)
			t.Logf("batch drain %s->%s attempt=1 total=%d errors=0 (stopped in %s)", impl, replacement, batchTargets, stopped.Round(100*time.Millisecond))
		})
	}
}
