package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	batchpb "go.temporal.io/api/batch/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/types/known/durationpb"
)

// No application poller runs. Each batch must signal the same target exactly once.
func TestWorkerHistoryExecutor(t *testing.T) {
	if os.Getenv("EVALS_SCENARIO") != "worker_history_executor" {
		t.Skip("isolated Worker comparison")
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != "temporal_executor" {
		t.Fatal("requires disposable Actions PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	other := map[string]string{cluster.Go: cluster.Rust, cluster.Rust: cluster.Go}
	w, h := os.Getenv("INITIAL_WORKER"), os.Getenv("INITIAL_HISTORY")
	if other[w] == "" || other[h] == "" {
		t.Fatal("invalid initial owners")
	}
	ns := "evals-" + uuid.NewString()
	env, err := serverEnvironment()
	must(err)
	env = append(env, "TEMPORAL_WORKER_BATCH_NAMESPACE="+ns, "TEMPORAL_WORKER_FRONTEND_URL=http://"+cluster.FrontendAddress)
	impl := map[string]string{"frontend": cluster.Go, "matching": cluster.Go, "history": h, "worker": w}
	c, err := cluster.Start(ctx, cluster.Config{Impl: impl, Env: env, LogDir: os.Getenv("RESULTS"),
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}})
	must(err)
	defer c.Kill()
	initial := c.PIDs()
	verify := func() string {
		pids := c.PIDs()
		for service, kind := range impl {
			pid := pids[service]
			path, err := verifiedExecutable(pid, kind)
			must(err)
			cmd, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
			must(err)
			if !strings.Contains(string(cmd), "start\x00--service\x00"+service+"\x00") || ((pid != initial[service]) != (service == "worker" && w != impl[service] || service == "history" && h != impl[service])) {
				t.Fatalf("unexpected %s process %d", service, pid)
			}
			t.Logf("service=%s impl=%s pid=%d exe=%s", service, kind, pid, path)
		}
		host, err := os.Hostname()
		must(err)
		if impl["worker"] == cluster.Rust {
			host = fmt.Sprintf("rust-worker-%d", pids["worker"])
		}
		return "temporal-system@" + host + "@" + ns
	}
	owner := verify()
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	must(err)
	defer cli.Close()
	svc := cli.WorkflowService()
	_, err = svc.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	must(err)
	wait := func(query string, want int64) {
		for {
			count, err := cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: ns, Query: query})
			if err == nil && count.Count == want {
				return
			}
			must(ctx.Err())
			time.Sleep(250 * time.Millisecond)
		}
	}
	wait("", 0)
	target, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: "no-pollers"}, "executor-target")
	must(err)
	query := fmt.Sprintf("WorkflowId = %q", target.GetID())
	wait(query, 1)
	checkSignals := func(want int) {
		it := cli.GetWorkflowHistory(ctx, target.GetID(), target.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		seen := 0
		for it.HasNext() {
			e, err := it.Next()
			must(err)
			if a := e.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
				var payload string
				must(converter.GetDefaultDataConverter().FromPayloads(a.Input, &payload))
				if payload != fmt.Sprintf("phase-%d", seen) || a.SignalName != "executor" {
					t.Fatalf("unexpected signal %d: %q", seen, payload)
				}
				seen++
			}
		}
		if seen != want {
			t.Fatalf("got %d signals, want %d", seen, want)
		}
	}
	for phase := range 2 {
		if phase == 1 {
			wait("TemporalNamespaceDivision = 'TemporalBatcher' AND ExecutionStatus = 1", 0)
			must(c.StopService("worker"))
		}
		job := uuid.NewString()
		input, err := converter.GetDefaultDataConverter().ToPayloads(fmt.Sprintf("phase-%d", phase))
		must(err)
		_, err = svc.StartBatchOperation(ctx, &workflowservice.StartBatchOperationRequest{
			Namespace: ns, JobId: job, Reason: "executor comparison", VisibilityQuery: query,
			Operation: &workflowservice.StartBatchOperationRequest_SignalOperation{SignalOperation: &batchpb.BatchOperationSignal{Signal: "executor", Input: input, Identity: "evals"}},
		})
		must(err)
		if phase == 1 {
			checkSignals(1)
			must(c.SwapHistory(ctx, other[h]))
			checkSignals(1)
			impl["worker"] = other[w]
			must(c.StartService(ctx, "worker"))
			owner = verify()
		}
		must(cli.GetWorkflow(ctx, job, "").Get(ctx, nil))
		must(scenarios.CheckBatchWire(ctx, cli, job, 1))
		it := cli.GetWorkflowHistory(ctx, job, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		workflows, activities := 0, 0
		for it.HasNext() {
			e, err := it.Next()
			must(err)
			if a := e.GetWorkflowTaskStartedEventAttributes(); a != nil {
				if a.Identity != owner {
					t.Fatalf("unexpected workflow executor %q, want %q", a.Identity, owner)
				}
				workflows++
			}
			if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
				if a.Identity != owner || a.Attempt != 1 {
					t.Fatalf("unexpected activity executor %q attempt %d", a.Identity, a.Attempt)
				}
				activities++
			}
		}
		if workflows < 2 || activities != 1 || verify() != owner {
			t.Fatalf("workflow starts=%d activity starts=%d", workflows, activities)
		}
		checkSignals(phase + 1)
		t.Logf("phase=%d history=%s worker=%s owner=%s job=%s workflow_starts=%d activity_starts=%d signals=%d", phase, impl["history"], impl["worker"], owner, job, workflows, activities, phase+1)
	}
}
