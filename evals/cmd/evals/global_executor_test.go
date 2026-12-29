package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Queue work in the incoming namespace before the outgoing Worker stops.
func TestGlobalHistoryExecutor(t *testing.T) {
	if os.Getenv("EVALS_SCENARIO") != "global_history_executor" {
		t.Skip("isolated Worker comparison")
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != "temporal_global_executor" {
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
	ns := "evals-global-" + uuid.NewString()
	env, err := serverEnvironment()
	must(err)
	env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns)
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
		if impl["worker"] == cluster.Go {
			return "temporal-system@127.0.0.1:7239"
		}
		return fmt.Sprintf("temporal-system@rust-global-%d@%s", pids["worker"], ns)
	}
	owner := verify()
	clients := map[string]client.Client{}
	for kind, name := range map[string]string{cluster.Go: primitives.SystemLocalNamespace, cluster.Rust: ns} {
		cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: name})
		must(err)
		defer cli.Close()
		if kind == cluster.Rust {
			_, err := cli.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
			must(err)
		}
		for {
			if _, err := cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: name}); err == nil {
				break
			}
			must(ctx.Err())
			time.Sleep(250 * time.Millisecond)
		}
		clients[kind] = cli
	}
	const parent = "temporal-sys-processor-parent-close-policy"
	type job struct {
		cli      client.Client
		run      client.WorkflowRun
		workflow string
		activity string
	}
	queue := func(kind string) []job {
		cli := clients[kind]
		closeRun, err := cli.SignalWithStartWorkflow(ctx, uuid.NewString(), "ParentClosePolicyProcessorChannelName", map[string]any{"Executions": []any{}}, client.StartWorkflowOptions{TaskQueue: parent}, "temporal-sys-parent-close-policy-workflow")
		must(err)
		// A nonexistent category reaches History without touching real DLQ data.
		merge, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: primitives.DefaultWorkerTaskQueue}, "temporal-sys-dlq-workflow", map[string]any{"WorkflowType": "merge", "MergeParams": map[string]any{"TaskCategoryID": -77, "SourceCluster": ns, "TargetCluster": ns, "BatchSize": 1}})
		must(err)
		return []job{{cli, closeRun, parent, parent}, {cli, merge, primitives.DefaultWorkerTaskQueue, primitives.DLQActivityTQ}}
	}
	inspect := func(j job, phase int, pending bool) {
		t.Helper()
		dlq := j.activity == primitives.DLQActivityTQ
		expectedOwner := owner
		if !dlq {
			expectedOwner = "temporal-system@127.0.0.1:7239"
		}
		// Go worker.HostInfoProvider uses the hostname, while parent-close uses ring membership.
		if dlq && impl["worker"] == cluster.Go {
			host, err := os.Hostname()
			must(err)
			expectedOwner = "temporal-system@" + host
		}
		if !pending {
			err := j.run.Get(ctx, nil)
			if dlq {
				if err == nil || !strings.Contains(err.Error(), "Invalid task category id: -77") {
					t.Fatalf("unexpected DLQ result: %v", err)
				}
			} else {
				must(err)
			}
		}
		it := j.cli.GetWorkflowHistory(ctx, j.run.GetID(), j.run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var starts, completed, scheduled, activities, terminals int
		var activityID int64
		for it.HasNext() {
			e, err := it.Next()
			must(err)
			if e.EventId == 1 && e.GetWorkflowExecutionStartedEventAttributes().GetTaskQueue().GetName() != j.workflow {
				t.Fatalf("unexpected workflow queue: %v", e)
			}
			if pending && e.EventType != enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED && e.EventType != enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED && e.EventType != enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED {
				t.Fatalf("incoming work progressed early: %v", e.EventType)
			}
			if e.EventType == enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED {
				scheduled++
			}
			if a := e.GetWorkflowTaskStartedEventAttributes(); a != nil {
				if a.Identity != expectedOwner {
					t.Fatalf("workflow start %q want %q", a.Identity, expectedOwner)
				}
				starts++
			}
			if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
				if a.Identity != expectedOwner {
					t.Fatalf("workflow completion %q want %q", a.Identity, expectedOwner)
				}
				completed++
			}
			if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
				if activityID != 0 || a.TaskQueue.Name != j.activity {
					t.Fatalf("unexpected activity schedule %v", a)
				}
				activityID = e.EventId
			}
			if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
				if a.Identity != expectedOwner || a.Attempt != 1 || a.ScheduledEventId != activityID {
					t.Fatalf("activity start %v want %q", a, expectedOwner)
				}
				activities++
			}
			if a := e.GetActivityTaskFailedEventAttributes(); a != nil && dlq && a.ScheduledEventId == activityID {
				terminals++
			}
			if a := e.GetActivityTaskCompletedEventAttributes(); a != nil && !dlq && a.ScheduledEventId == activityID {
				terminals++
			}
		}
		if pending {
			if scheduled != 1 {
				t.Fatalf("expected a queued workflow task, got %d", scheduled)
			}
			t.Logf("queued job=%s run=%s history=%s", j.run.GetID(), j.run.GetRunID(), impl["history"])
			return
		}
		if starts < 2 || scheduled != starts || completed != starts || activities != 1 || terminals != 1 || activityID == 0 || owner != verify() {
			t.Fatalf("scheduled=%d starts=%d completed=%d activities=%d terminals=%d", scheduled, starts, completed, activities, terminals)
		}
		t.Logf("phase=%d history=%s worker=%s owner=%s job=%s run=%s workflow_queue=%s activity_queue=%s workflow_starts=%d activity_starts=%d", phase, impl["history"], impl["worker"], expectedOwner, j.run.GetID(), j.run.GetRunID(), j.workflow, j.activity, starts, activities)
	}
	incoming := queue(other[w])
	for _, j := range queue(w) {
		inspect(j, 0, false)
	}
	for _, j := range incoming {
		inspect(j, 1, true)
	}
	must(c.StopService("worker"))
	must(c.SwapHistory(ctx, other[h]))
	for _, j := range incoming {
		inspect(j, 1, true)
	}
	impl["worker"] = other[w]
	must(c.StartService(ctx, "worker"))
	owner = verify()
	for _, j := range incoming {
		inspect(j, 1, false)
	}
}
