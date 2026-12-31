package main

import (
	"context"
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func queryLedgerWait(ctx workflow.Context) error {
	ctx.Done().Receive(ctx, nil)
	return ctx.Err()
}

func TestQueryLedger(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "query_ledger" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("requires disposable Actions PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	serverEnv, err := serverEnvironment()
	must(err)
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: impl, Env: serverEnv, LogDir: t.TempDir()})
	must(err)
	defer servers.Kill()
	verify := func(side string) {
		pid := servers.PIDs()["history"]
		actual, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
		must(err)
		want, err := filepath.EvalSymlinks(binaries[side])
		must(err)
		if actual != want {
			t.Fatalf("History %s expected %s", actual, want)
		}
		t.Logf("History pid=%d executable=%s", pid, actual)
	}
	verify(cluster.Go)
	for _, next := range []string{cluster.Rust, cluster.Go} {
		name := "ledger-to-" + next
		env, err := scenarios.SetupNamespace(ctx, servers, name)
		must(err)
		defer env.Close()
		api := env.Client.WorkflowService()
		poller := worker.New(env.Client, name, worker.Options{})
		poller.RegisterWorkflow(queryLedgerWait)
		must(poller.Start())
		defer poller.Stop()
		type target struct{ Wid, Rid string }
		request := func(x target) string {
			return uuid.NewSHA1(uuid.Nil, []byte("job:cancel:"+x.Wid+":"+x.Rid)).String()
		}
		issue := func(x target, id string) {
			_, err := api.RequestCancelWorkflowExecution(ctx, &workflowservice.RequestCancelWorkflowExecutionRequest{
				Namespace: name, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: x.Wid, RunId: x.Rid},
				RequestId: id, Identity: "ledger", Reason: "batch",
			})
			must(err)
			err = env.Client.GetWorkflow(ctx, x.Wid, x.Rid).Get(ctx, nil)
			if !temporal.IsCanceledError(err) {
				t.Fatalf("%s expected canceled, got %v", x.Wid, err)
			}
		}
		start := func(id string) target {
			run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: name}, queryLedgerWait)
			must(err)
			return target{id, run.GetRunID()}
		}
		var expected []target
		for i := range 11 {
			expected = append(expected, start(fmt.Sprintf("w%02d", i)))
		}
		control := start("other")
		list := func(want []target) []target {
			deadline := time.Now().Add(time.Minute)
			for {
				req := &workflowservice.ListWorkflowExecutionsRequest{Namespace: name, PageSize: 2,
					Query: `WorkflowId IN ('w00','w01','w02','w03','w04','w05','w06','w07','w08','w09','w10') AND ExecutionStatus = 'Running'`}
				var found []target
				for {
					page, err := api.ListWorkflowExecutions(ctx, req)
					must(err)
					for _, row := range page.Executions {
						found = append(found, target{row.Execution.WorkflowId, row.Execution.RunId})
					}
					if len(page.NextPageToken) == 0 {
						break
					}
					req.NextPageToken = page.NextPageToken
				}
				slices.SortFunc(found, func(a, b target) int { return cmp.Compare(a.Wid, b.Wid) })
				if slices.Equal(found, want) {
					return found
				}
				if time.Now().After(deadline) {
					t.Fatalf("visibility got %v want %v", found, want)
				}
				time.Sleep(300 * time.Millisecond)
			}
		}
		// An unpolled workflow persists the frozen input and acknowledged pairs.
		items := list(expected)
		job, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "job", TaskQueue: "unpolled"}, "Ledger", items)
		must(err)
		record := func(x target) { must(env.Client.SignalWorkflow(ctx, "job", job.GetRunID(), "credit", x)) }
		read := func() ([]target, map[target]bool) {
			var manifest []target
			saved := make(map[target]bool)
			it := env.Client.GetWorkflowHistory(ctx, "job", job.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for it.HasNext() {
				e, err := it.Next()
				must(err)
				if a := e.GetWorkflowExecutionStartedEventAttributes(); a != nil {
					must(converter.GetDefaultDataConverter().FromPayloads(a.Input, &manifest))
				}
				if a := e.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
					var x target
					must(converter.GetDefaultDataConverter().FromPayloads(a.Input, &x))
					if a.SignalName != "credit" || !slices.Contains(manifest, x) || saved[x] {
						t.Fatalf("invalid credit %v", x)
					}
					saved[x] = true
				}
			}
			return manifest, saved
		}
		for i, x := range items[:3] {
			issue(x, request(x))
			if i < 2 {
				record(x)
			}
		}
		other := uuid.NewString()
		issue(control, other)
		items = nil
		must(servers.SwapHistory(ctx, next))
		verify(next)
		items, saved := read()
		if !slices.Equal(items, expected) || len(saved) != 2 || !saved[items[0]] || !saved[items[1]] {
			t.Fatal("lost durable membership or checkpoint")
		}
		remaining := list(items[3:])
		t.Logf("%s frozen=%d saved=%d fresh=%d", name, len(items), len(saved), len(remaining))
		conn, err := grpc.NewClient("passthrough:///"+cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
		must(err)
		defer conn.Close()
		admin := adminservice.NewAdminServiceClient(conn)
		inspect := func(x target, want string) *historypb.WorkflowExecutionCancelRequestedEventAttributes {
			it := env.Client.GetWorkflowHistory(ctx, x.Wid, x.Rid, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var attrs *historypb.WorkflowExecutionCancelRequestedEventAttributes
			closed := 0
			for it.HasNext() {
				e, err := it.Next()
				must(err)
				if a := e.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
					if attrs != nil || len(e.Links) != 0 {
						t.Fatal("duplicate or linked cancellation")
					}
					attrs = a
				}
				if e.GetWorkflowExecutionCanceledEventAttributes() != nil {
					closed++
				}
			}
			if attrs == nil || closed != 1 {
				t.Fatalf("missing cancellation for %v", x)
			}
			state, err := admin.DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{Namespace: name,
				Execution: &commonpb.WorkflowExecution{WorkflowId: x.Wid, RunId: x.Rid}, Archetype: "workflow.workflow"})
			must(err)
			info := state.GetDatabaseMutableState().GetExecutionInfo()
			if !info.GetCancelRequested() || info.GetCancelRequestId() != want {
				t.Fatalf("%v winner=%q expected %q", x, info.GetCancelRequestId(), want)
			}
			return attrs
		}
		issue(control, request(control))
		if other == request(control) || !proto.Equal(inspect(items[2], request(items[2])), inspect(control, other)) {
			t.Fatal("expected indistinguishable public cancellation attributes")
		}
		for _, x := range items {
			if slices.Contains(remaining, x) {
				issue(x, request(x))
			}
			inspect(x, request(x))
			if !saved[x] {
				record(x)
			}
		}
		_, final := read()
		if len(final) != 11 || final[control] {
			t.Fatalf("wrong credits %v", final)
		}
		t.Logf("%s public attributes equal, admin winners distinct, credited=%d control=0", name, len(final))
	}
}
