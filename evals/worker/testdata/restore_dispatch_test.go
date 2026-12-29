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
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	restore "go.temporal.io/server/service/worker/restorenamespace"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestRestoreDispatch(t *testing.T) {
	if os.Getenv("EVALS_SCENARIO") != "restore_dispatch" {
		t.Skip("isolated Worker lifecycle comparison")
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != "temporal_restore_dispatch" {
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
	if owner != cluster.Rust {
		t.Fatal("invalid worker")
	}
	global := "evals-restore-" + uuid.NewString()
	env, err := serverEnvironment()
	must(err)
	env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+global)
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
	system := dial(global)
	defer system.Close()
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
		identity := fmt.Sprintf("temporal-system@rust-global-%d@%s", pids["worker"], global)
		for _, mode := range []string{"success", "early", "late"} {
			input := restore.RestoreJobInput{NamespaceID: "mock-only", RestoreID: mode, RestoreVersion: 9007199254740993}
			run, err := system.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: "default-worker-tq", WorkflowExecutionTimeout: 90 * time.Second}, restore.WorkflowName, input)
			must(err)
			var result restore.RefreshStats
			err = run.Get(ctx, &result)
			want := restore.RefreshStats{TotalEstimate: 12, ProcessedCount: 11, SkippedCount: 2, RefreshStartTime: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
			if mode == "success" {
				must(err)
				require.Equal(t, want, result)
			} else {
				require.ErrorContains(t, err, mode+" stop")
			}
			events := system.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var order []string
			tasks := 0
			for events.HasNext() {
				e, err := events.Next()
				must(err)
				if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
					require.Equal(t, identity, a.Identity)
					tasks++
				}
				if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
					var got restore.RestoreJobInput
					must(converter.GetDefaultDataConverter().FromPayloads(a.Input, &got))
					require.Equal(t, input, got)
					order = append(order, a.ActivityType.Name)
				}
				if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
					require.Equal(t, identity, a.Identity)
					require.Equal(t, int32(1), a.Attempt)
					order = append(order, "started")
				}
				if e.GetActivityTaskCompletedEventAttributes() != nil {
					order = append(order, "done")
				}
				if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
					require.Equal(t, enums.RETRY_STATE_NON_RETRYABLE_FAILURE, a.RetryState)
					require.Equal(t, "NamespaceRestoreStopped", a.Failure.GetApplicationFailureInfo().Type)
					order = append(order, "failed")
				}
				if a := e.GetWorkflowPropertiesModifiedEventAttributes(); a != nil {
					var stats restore.RefreshStats
					must(converter.GetDefaultDataConverter().FromPayload(a.UpsertedMemo.Fields[restore.StatsMemoKey], &stats))
					require.Equal(t, want, stats)
					order = append(order, "memo")
				}
				require.Nil(t, e.GetWorkflowTaskFailedEventAttributes())
				require.Nil(t, e.GetWorkflowTaskTimedOutEventAttributes())
				require.Nil(t, e.GetActivityTaskTimedOutEventAttributes())
			}
			expected := []string{"RefreshExecutions", "started", "done", "memo", "CompleteRestore", "started", "done"}
			if mode == "early" {
				expected = []string{"RefreshExecutions", "started", "failed"}
			} else if mode == "late" {
				expected[6] = "failed"
			}
			require.Equal(t, expected, order)
			require.Equal(t, map[bool]int{true: 2, false: 3}[mode == "early"], tasks)
			t.Logf("verified restore phase=%d mode=%s identity=%s run=%s events=%v", phase, mode, identity, run.GetRunID(), order)
		}
	}
}
