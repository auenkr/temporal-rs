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
	batchpb "go.temporal.io/api/batch/v1"
	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestWorkerLifecycle(t *testing.T) {
	if os.Getenv("EVALS_SCENARIO") != "worker_lifecycle" {
		t.Skip("isolated Worker lifecycle comparison")
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != "temporal_lifecycle" {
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
	owner := os.Getenv("WORKER_IMPL")
	if owner != cluster.Go && owner != cluster.Rust {
		t.Fatal("invalid worker")
	}
	global, local := "temporal-system", "evals-local-"+uuid.NewString()
	env, err := serverEnvironment()
	must(err)
	if owner == cluster.Rust {
		global = "evals-global-" + uuid.NewString()
		env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+global, "TEMPORAL_WORKER_BATCH_NAMESPACE="+local)
	}
	services := map[string]string{"frontend": cluster.Go, "matching": cluster.Go, "history": cluster.Go, "worker": owner}
	servers, err := cluster.Start(ctx, cluster.Config{Impl: services, Env: env, LogDir: os.Getenv("RESULTS"),
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}})
	must(err)
	defer servers.Kill()
	initial := servers.PIDs()
	dial := func(namespace string) client.Client {
		connection, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: namespace})
		must(err)
		if namespace != "temporal-system" {
			_, err = connection.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
				Namespace: namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
			})
			must(err)
		}
		for {
			if _, err := connection.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: namespace}); err == nil {
				return connection
			}
			must(ctx.Err())
			time.Sleep(200 * time.Millisecond)
		}
	}
	system, tenant := dial(global), dial(local)
	defer system.Close()
	defer tenant.Close()
	for phase := range 2 {
		if phase == 1 {
			must(servers.StopService("worker"))
			must(servers.StartService(ctx, "worker"))
		}
		pids := servers.PIDs()
		for service, impl := range services {
			pid := pids[service]
			path, err := verifiedExecutable(pid, impl)
			must(err)
			args, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
			must(err)
			if !strings.Contains(string(args), "start\x00--service\x00"+service+"\x00") || (pid != initial[service]) != (phase == 1 && service == "worker") {
				t.Fatalf("unexpected %s process %d", service, pid)
			}
			t.Logf("%s pid=%d exe=%s", service, pid, path)
		}
		host, err := os.Hostname()
		must(err)
		if owner == cluster.Rust {
			host = fmt.Sprintf("rust-worker-%d", pids["worker"])
		}
		identity := "temporal-system@" + host + "@" + local
		target, err := tenant.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: "no-pollers"}, "lifecycle-target")
		must(err)
		job := uuid.NewString()
		_, err = tenant.WorkflowService().StartBatchOperation(ctx, &workflowservice.StartBatchOperationRequest{
			Namespace: local, JobId: job, Reason: "worker lifecycle",
			TargetExecutions: []*commonpb.Execution{{BusinessId: target.GetID(), RunId: target.GetRunID(), Type: enums.EXECUTION_TYPE_WORKFLOW}},
			Operation: &workflowservice.StartBatchOperationRequest_TerminationOperation{
				TerminationOperation: &batchpb.BatchOperationTermination{Identity: "lifecycle"},
			},
		})
		must(err)
		parent, err := system.SignalWithStartWorkflow(ctx, uuid.NewString(), "ParentClosePolicyProcessorChannelName", map[string]any{"Executions": []any{}},
			client.StartWorkflowOptions{TaskQueue: "temporal-sys-processor-parent-close-policy"}, "temporal-sys-parent-close-policy-workflow")
		must(err)
		must(parent.Get(ctx, nil))
		events := system.GetWorkflowHistory(ctx, parent.GetID(), parent.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		completed := 0
		for events.HasNext() {
			event, err := events.Next()
			must(err)
			if activity := event.GetActivityTaskStartedEventAttributes(); activity != nil {
				if activity.Attempt != 1 || !strings.HasPrefix(activity.Identity, "temporal-system@") ||
					(owner == cluster.Rust && activity.Identity != fmt.Sprintf("temporal-system@rust-global-%d@%s", pids["worker"], global)) {
					t.Fatalf("unexpected global activity %v", activity)
				}
			}
			if event.GetActivityTaskCompletedEventAttributes() != nil {
				completed++
			}
			if event.GetWorkflowTaskFailedEventAttributes() != nil || event.GetActivityTaskFailedEventAttributes() != nil {
				t.Fatalf("failed global task %v", event)
			}
		}
		if completed != 1 {
			t.Fatalf("global completions %d", completed)
		}
		must(tenant.GetWorkflow(ctx, job, "").Get(ctx, nil))
		if err := target.Get(ctx, nil); !temporal.IsTerminatedError(err) {
			t.Fatalf("target outcome: %v", err)
		}
		events = tenant.GetWorkflowHistory(ctx, job, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		tasks, starts, finishes := 0, 0, 0
		for events.HasNext() {
			event, err := events.Next()
			must(err)
			if task := event.GetWorkflowTaskStartedEventAttributes(); task != nil {
				if task.Identity != identity {
					t.Fatalf("unexpected namespace owner %q, want %q", task.Identity, identity)
				}
				tasks++
			}
			if activity := event.GetActivityTaskStartedEventAttributes(); activity != nil {
				if activity.Identity != identity || activity.Attempt != 1 {
					t.Fatalf("unexpected batch activity %v", activity)
				}
				starts++
			}
			if event.GetActivityTaskCompletedEventAttributes() != nil {
				finishes++
			}
			if event.GetWorkflowTaskFailedEventAttributes() != nil || event.GetActivityTaskFailedEventAttributes() != nil {
				t.Fatalf("failed batch task %v", event)
			}
		}
		if tasks < 2 || starts != 1 || finishes != 1 {
			t.Fatalf("batch tasks=%d starts=%d finishes=%d", tasks, starts, finishes)
		}
		t.Logf("phase=%d worker=%s global_activity=1 batch_termination=1 owner=%s", phase, owner, identity)
	}
	must(servers.StopService("worker"))
}
