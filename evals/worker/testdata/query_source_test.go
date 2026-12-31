package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

type sourcePair struct{ ID, Run string }

func querySource(ctx workflow.Context, members []sourcePair) error {
	for i, x := range members {
		if i == 3 {
			var resume bool
			workflow.GetSignalChannel(ctx, "resume").Receive(ctx, &resume)
		}
		if err := workflow.RequestCancelExternalWorkflow(ctx, x.ID, x.Run).Get(ctx, nil); err != nil {
			return err
		}
	}
	return nil
}

func TestQuerySource(t *testing.T) {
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
	if ns := os.Getenv("SOURCE_NS"); ns != "" {
		c, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
		must(err)
		defer c.Close()
		worker.SetStickyWorkflowCacheSize(0)
		w := worker.New(c, "source", worker.Options{Identity: fmt.Sprintf("source-%d", os.Getpid())})
		w.RegisterWorkflow(querySource)
		must(w.Start())
		defer w.Stop()
		<-ctx.Done()
		return
	}
	env, err := serverEnvironment()
	must(err)
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	bins := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: bins, Impl: impl, Env: env, LogDir: t.TempDir()})
	must(err)
	defer servers.Kill()
	verify := func(side string) {
		got, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", servers.PIDs()["history"]))
		must(err)
		want, err := filepath.EvalSymlinks(bins[side])
		must(err)
		if got != want {
			t.Fatalf("unexpected History binary %s", got)
		}
	}
	verify(cluster.Go)
	for i, next := range []string{cluster.Rust, cluster.Go, cluster.Rust, cluster.Go} {
		compete := i >= 2
		ns := fmt.Sprintf("query-source-%d", i)
		setup, err := scenarios.SetupNamespace(ctx, servers, ns)
		must(err)
		defer setup.Close()
		c := setup.Client
		p := worker.New(c, "targets", worker.Options{})
		p.RegisterWorkflow(receiptWait)
		must(p.Start())
		defer p.Stop()
		rust := os.Getenv("RUST_SOURCE")
		launch := func(useRust bool) (*exec.Cmd, string) {
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestQuerySource$")
			prefix := "source-"
			if useRust {
				cmd = exec.CommandContext(ctx, rust)
				prefix = "rust-source-"
			}
			cmd.Env = append(os.Environ(), "SOURCE_NS="+ns)
			cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
			must(cmd.Start())
			actual, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", cmd.Process.Pid))
			must(err)
			want, err := filepath.Abs(cmd.Path)
			must(err)
			want, err = filepath.EvalSymlinks(want)
			must(err)
			if actual != want {
				t.Fatalf("source binary %s expected %s", actual, want)
			}
			return cmd, fmt.Sprintf("%s%d", prefix, cmd.Process.Pid)
		}
		kill := func(cmd *exec.Cmd) {
			must(cmd.Process.Kill())
			if cmd.Wait() == nil || cmd.ProcessState.ExitCode() != -1 {
				t.Fatal("source process survived")
			}
		}
		start := func(id string) sourcePair {
			r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "targets"}, receiptWait)
			must(err)
			return sourcePair{id, r.GetRunID()}
		}
		expected := make(map[sourcePair]bool)
		for n := range 11 {
			expected[start(fmt.Sprintf("w%02d", n))] = true
		}
		control := start("excluded")
		list := func() []sourcePair {
			req := &workflowservice.ListWorkflowExecutionsRequest{Namespace: ns, PageSize: 2,
				Query: "WorkflowId IN ('w00','w01','w02','w03','w04','w05','w06','w07','w08','w09','w10') AND ExecutionStatus = 'Running'"}
			var rows []sourcePair
			for {
				page, err := c.WorkflowService().ListWorkflowExecutions(ctx, req)
				must(err)
				for _, row := range page.Executions {
					rows = append(rows, sourcePair{row.Execution.WorkflowId, row.Execution.RunId})
				}
				if len(page.NextPageToken) == 0 {
					return rows
				}
				req.NextPageToken = page.NextPageToken
			}
		}
		wait := func(label string, ok func() bool) {
			end := time.Now().Add(90 * time.Second)
			for !ok() {
				if time.Now().After(end) {
					t.Fatalf("waiting for %s", label)
				}
				time.Sleep(500 * time.Millisecond)
			}
		}
		var members []sourcePair
		wait("membership", func() bool { members = list(); return len(members) == 11 })
		for _, x := range members {
			if !expected[x] {
				t.Fatalf("unexpected or duplicate member %v", x)
			}
			delete(expected, x)
		}
		old, oldID := launch(rust != "" && next == cluster.Go)
		r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "batch-source", TaskQueue: "source"}, querySource, members)
		must(err)
		src := sourcePair{r.GetID(), r.GetRunID()}
		history := func(x sourcePair) []*historypb.HistoryEvent {
			it := c.GetWorkflowHistory(ctx, x.ID, x.Run, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var events []*historypb.HistoryEvent
			for it.HasNext() {
				e, err := it.Next()
				must(err)
				events = append(events, e)
			}
			return events
		}
		wait("three acknowledgments", func() bool {
			h := history(src)
			n := 0
			for _, e := range h {
				if e.GetExternalWorkflowExecutionCancelRequestedEventAttributes() != nil {
					n++
				}
			}
			return n == 3 && h[len(h)-1].GetWorkflowTaskCompletedEventAttributes() != nil
		})
		kill(old)
		must(servers.SwapHistory(ctx, next))
		verify(next)
		var restored []sourcePair
		must(converter.GetDefaultDataConverter().FromPayloads(history(src)[0].GetWorkflowExecutionStartedEventAttributes().Input, &restored))
		if !slices.Equal(restored, members) {
			t.Fatal("source input changed")
		}
		wait("eight remaining", func() bool { return len(list()) == 8 })
		closed := func(x sourcePair) {
			if err := c.GetWorkflow(ctx, x.ID, x.Run).Get(ctx, nil); !temporal.IsCanceledError(err) {
				t.Fatalf("expected canceled %v: %v", x, err)
			}
		}
		if compete {
			x := restored[10]
			_, err := c.WorkflowService().RequestCancelWorkflowExecution(ctx, &workflowservice.RequestCancelWorkflowExecutionRequest{
				Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: x.ID, RunId: x.Run}, Identity: "competitor", RequestId: "independent",
			})
			must(err)
			closed(x)
		}
		fresh, freshID := launch(rust != "" && next == cluster.Rust)
		if old.Process.Pid == fresh.Process.Pid {
			t.Fatal("Worker PID reused")
		}
		must(c.SignalWorkflow(ctx, src.ID, src.Run, "resume", true))
		must(r.Get(ctx, nil))
		kill(fresh)
		commands := map[sourcePair]int64{}
		replies := map[int64]bool{}
		workers := map[string]bool{}
		completedBy := map[int64]string{}
		for _, e := range history(src) {
			if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
				workers[a.Identity] = true
				completedBy[e.EventId] = a.Identity
			}
			if a := e.GetRequestCancelExternalWorkflowExecutionInitiatedEventAttributes(); a != nil {
				x := sourcePair{a.WorkflowExecution.WorkflowId, a.WorkflowExecution.RunId}
				if commands[x] != 0 || !slices.Contains(restored, x) {
					t.Fatalf("duplicate or unexpected target %v", x)
				}
				issuer := freshID
				if len(commands) < 3 {
					issuer = oldID
				}
				if x != restored[len(commands)] || completedBy[a.WorkflowTaskCompletedEventId] != issuer {
					t.Fatalf("unexpected command order or issuing Worker for %v, expected %s", x, issuer)
				}
				commands[x] = e.EventId
			}
			if a := e.GetExternalWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
				if replies[a.InitiatedEventId] {
					t.Fatal("duplicate acknowledgment")
				}
				replies[a.InitiatedEventId] = true
			}
		}
		if len(commands) != 11 || len(replies) != 11 || len(workers) != 2 || !workers[oldID] || !workers[freshID] {
			t.Fatalf("commands=%d replies=%d workers=%v", len(commands), len(replies), workers)
		}
		credits := 0
		for j, x := range restored {
			closed(x)
			requests, closes := 0, 0
			for _, e := range history(x) {
				if a := e.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
					requests++
					if compete && j == 10 {
						if a.Identity != "competitor" || a.ExternalWorkflowExecution != nil || a.ExternalInitiatedEventId != 0 {
							t.Fatal("competing winner changed")
						}
					} else {
						if a.ExternalWorkflowExecution.GetWorkflowId() != src.ID || a.ExternalWorkflowExecution.GetRunId() != src.Run || a.ExternalInitiatedEventId != commands[x] {
							t.Fatalf("wrong source %v", a)
						}
						credits++
					}
				}
				if e.GetWorkflowExecutionCanceledEventAttributes() != nil {
					closes++
				}
			}
			if requests != 1 || closes != 1 || !replies[commands[x]] {
				t.Fatalf("invalid target %v", x)
			}
		}
		for _, e := range history(control) {
			if e.GetWorkflowExecutionCancelRequestedEventAttributes() != nil {
				t.Fatal("excluded target canceled")
			}
		}
		want := 11
		if compete {
			want--
		}
		if credits != want {
			t.Fatalf("credits=%d want=%d", credits, want)
		}
		t.Logf("prototype to=%s source=%s workers=%s->%s persisted=11 commands=11 replies=11 credits=%d competing=%t excluded=0", next, src.Run, oldID, freshID, credits, compete)
	}
}
